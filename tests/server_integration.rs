use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;

use serde_json::json;
use tokio::sync::Notify;
use tower::layer::Layer;
use tower_dap::capabilities::CapabilitiesBuilder;
use tower_dap::client::Client;
use tower_dap::dispatch::DispatchResult;
use tower_dap::envelope::{Message, RequestMessage, ResponseMessage};
use tower_dap::transport;
use tower_dap::types as t;
use tower_dap::{cancel_token, DapError, DebugAdapter, Server};

#[path = "support/mod.rs"]
mod support;

#[tokio::test]
async fn initialize_triggers_on_initialized_event() {
    let on_init = Arc::new(AtomicBool::new(false));
    let adapter = InitAdapter {
        on_initialized: on_init.clone(),
    };
    let (client_end, server_end) = tokio::io::duplex(1 << 14);
    let conn_server = transport::from_bidi(server_end);
    let conn_client = transport::from_bidi(client_end);
    let server = Server::builder().build();

    let server_task = tokio::spawn(async move {
        server
            .serve_with_connection(conn_server, adapter)
            .await
            .unwrap();
    });

    let (mut reader, mut writer) = conn_client.split();

    support::send_request(
        &mut writer,
        support::request(1, "initialize", json!({"adapterID": "demo"})),
    )
    .await
    .unwrap();

    let resp = expect_response(&mut reader).await;
    assert!(resp.success);
    assert_eq!(resp.request_seq, 1);
    assert!(resp.body.is_some());

    let event = expect_event(&mut reader).await;
    assert_eq!(event.event, "initialized");

    let output = expect_event(&mut reader).await;
    assert_eq!(output.event, "output");

    tokio::time::timeout(Duration::from_secs(1), async {
        while !on_init.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("on_initialized called");

    drop(writer);
    drop(reader);
    let _ = server_task.await;
}

#[tokio::test]
async fn cancel_progress_invokes_adapter_hook() {
    let progress_called = Arc::new(AtomicBool::new(false));
    let adapter = ProgressAdapter {
        cancelled: progress_called.clone(),
    };
    let (client_end, server_end) = tokio::io::duplex(1 << 14);
    let conn_server = transport::from_bidi(server_end);
    let conn_client = transport::from_bidi(client_end);
    let server = Server::builder().build();

    let server_task = tokio::spawn(async move {
        server
            .serve_with_connection(conn_server, adapter)
            .await
            .unwrap();
    });

    let (mut reader, mut writer) = conn_client.split();

    support::send_request(
        &mut writer,
        support::request(1, "cancel", json!({"progressId": "step-1"})),
    )
    .await
    .unwrap();

    let resp = expect_response(&mut reader).await;
    assert!(resp.success);
    assert_eq!(resp.command, "cancel");

    tokio::time::timeout(Duration::from_secs(1), async {
        while !progress_called.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancel_progress called");

    drop(writer);
    drop(reader);
    let _ = server_task.await;
}

#[tokio::test]
async fn disconnect_cancels_inflight_request() {
    let cancelled = Arc::new(AtomicBool::new(false));
    let started = Arc::new(Notify::new());
    let adapter = DisconnectAdapter {
        cancelled: cancelled.clone(),
        started: started.clone(),
    };
    let (client_end, server_end) = tokio::io::duplex(1 << 14);
    let conn_server = transport::from_bidi(server_end);
    let conn_client = transport::from_bidi(client_end);
    let server = Server::builder().build();

    let server_task = tokio::spawn(async move {
        let _ = server.serve_with_connection(conn_server, adapter).await;
    });

    let (mut reader, mut writer) = conn_client.split();

    support::send_request(
        &mut writer,
        support::request(1, "evaluate", json!({"expression": "1"})),
    )
    .await
    .unwrap();

    started.notified().await;

    support::send_request(&mut writer, support::request(2, "disconnect", json!({})))
        .await
        .unwrap();

    let first = expect_response(&mut reader).await;
    assert_eq!(first.request_seq, 1);
    assert!(!first.success);
    assert_eq!(first.message.as_deref(), Some("cancelled"));
    assert!(first.body.as_ref().and_then(|b| b.get("code")).is_some());

    let second = expect_response(&mut reader).await;
    assert_eq!(second.request_seq, 2);
    assert!(second.success);

    tokio::time::timeout(Duration::from_secs(1), async {
        while !cancelled.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("request cancelled");

    drop(writer);
    drop(reader);
    let _ = server_task.await;
}

#[tokio::test]
async fn router_derive_dispatches() {
    let adapter = DerivedAdapter;
    let (client_end, server_end) = tokio::io::duplex(1 << 14);
    let conn_server = transport::from_bidi(server_end);
    let conn_client = transport::from_bidi(client_end);
    let server = Server::builder().build();

    let server_task = tokio::spawn(async move {
        server
            .serve_with_connection_routed(conn_server, adapter)
            .await
            .unwrap();
    });

    let (mut reader, mut writer) = conn_client.split();

    support::send_request(&mut writer, support::request(1, "threads", json!({})))
        .await
        .unwrap();

    let resp = expect_response(&mut reader).await;
    assert!(resp.success);
    assert!(resp.body.as_ref().and_then(|b| b.get("threads")).is_some());

    drop(writer);
    drop(reader);
    let _ = server_task.await;
}

#[tokio::test]
async fn builder_layers_are_invoked() {
    let counter = Arc::new(AtomicUsize::new(0));
    let layer = ProbeLayer(counter.clone());
    let server = Server::builder().layer(layer).build();
    let adapter = ThreadsAdapter;

    let (client_end, server_end) = tokio::io::duplex(1 << 14);
    let conn_server = transport::from_bidi(server_end);
    let conn_client = transport::from_bidi(client_end);

    let server_task = tokio::spawn(async move {
        server
            .serve_with_connection(conn_server, adapter)
            .await
            .unwrap();
    });

    let (mut reader, mut writer) = conn_client.split();
    support::send_request(&mut writer, support::request(1, "threads", json!({})))
        .await
        .unwrap();

    let resp = expect_response(&mut reader).await;
    assert!(resp.success);

    assert_eq!(counter.load(Ordering::SeqCst), 1);

    drop(writer);
    drop(reader);
    let _ = server_task.await;
}

struct InitAdapter {
    on_initialized: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl DebugAdapter for InitAdapter {
    async fn initialize(
        &self,
        _client: &Client,
        _params: t::InitializeRequestArguments,
    ) -> Result<t::Capabilities, DapError> {
        Ok(CapabilitiesBuilder::new()
            .supports_cancel_request(true)
            .build())
    }

    async fn on_initialized(&self, client: &Client) -> Result<(), DapError> {
        self.on_initialized.store(true, Ordering::SeqCst);
        client.output(Some("console"), "ready\n").await.unwrap();
        Ok(())
    }
}

struct ProgressAdapter {
    cancelled: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl DebugAdapter for ProgressAdapter {
    async fn cancel_progress(
        &self,
        _client: &Client,
        _progress_id: String,
    ) -> Result<(), DapError> {
        self.cancelled.store(true, Ordering::SeqCst);
        Ok(())
    }
}

struct DisconnectAdapter {
    cancelled: Arc<AtomicBool>,
    started: Arc<Notify>,
}

#[async_trait::async_trait]
impl DebugAdapter for DisconnectAdapter {
    async fn evaluate(
        &self,
        _client: &Client,
        _params: t::EvaluateArguments,
    ) -> Result<t::EvaluateResponse, DapError> {
        self.started.notify_waiters();
        if let Some(token) = cancel_token() {
            token.cancelled().await;
            self.cancelled.store(true, Ordering::SeqCst);
        }
        Ok(t::EvaluateResponse {
            result: "cancelled".into(),
            variables_reference: 0,
            ..Default::default()
        })
    }
}

#[derive(Clone)]
struct ProbeLayer(Arc<AtomicUsize>);

impl<S> Layer<S> for ProbeLayer
where
    S: tower::Service<RequestMessage, Response = DispatchResult, Error = DapError> + Clone,
{
    type Service = ProbeService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ProbeService {
            inner,
            counter: self.0.clone(),
        }
    }
}

#[derive(Clone)]
struct ProbeService<S> {
    inner: S,
    counter: Arc<AtomicUsize>,
}

impl<S> tower::Service<RequestMessage> for ProbeService<S>
where
    S: tower::Service<RequestMessage, Response = DispatchResult, Error = DapError> + Clone,
{
    type Response = DispatchResult;
    type Error = DapError;
    type Future = S::Future;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: RequestMessage) -> Self::Future {
        self.counter.fetch_add(1, Ordering::SeqCst);
        self.inner.call(req)
    }
}

struct ThreadsAdapter;

#[async_trait::async_trait]
impl DebugAdapter for ThreadsAdapter {
    async fn threads(&self, _client: &Client) -> Result<t::ThreadsResponse, DapError> {
        Ok(t::ThreadsResponse {
            threads: vec![t::Thread {
                id: 1,
                name: "main".into(),
            }],
        })
    }
}

#[derive(tower_dap::DapRouter)]
struct DerivedAdapter;

#[async_trait::async_trait]
impl DebugAdapter for DerivedAdapter {
    async fn threads(&self, _client: &Client) -> Result<t::ThreadsResponse, DapError> {
        Ok(t::ThreadsResponse {
            threads: vec![t::Thread {
                id: 1,
                name: "main".into(),
            }],
        })
    }
}

async fn expect_response<R>(reader: &mut transport::Reader<R>) -> ResponseMessage
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    loop {
        match support::read_message(reader).await.unwrap() {
            Some(Message::Response(resp)) => return resp,
            Some(Message::Event(_)) => continue,
            Some(Message::Request(_)) => continue,
            None => panic!("unexpected eof"),
        }
    }
}

async fn expect_event<R>(reader: &mut transport::Reader<R>) -> tower_dap::envelope::EventMessage
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    loop {
        match support::read_message(reader).await.unwrap() {
            Some(Message::Event(ev)) => return ev,
            Some(_) => continue,
            None => panic!("unexpected eof"),
        }
    }
}
