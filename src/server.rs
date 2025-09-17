use crate::adapter::DebugAdapter;
use crate::client::Client;
use crate::dispatch::{DispatchResult, PostAction};
use crate::envelope::{Message, ResponseMessage};
use crate::error::DapError;
use crate::service::{DefaultService, RouterService};
use crate::transport::{self, stdio_connection, Connection};
#[cfg(feature = "ws")]
use crate::transport_ws::ws;
use crate::types as t;
use crate::RequestMessage;
use async_trait::async_trait;
use std::collections::HashMap;
use std::io;
use std::sync::{
    atomic::{AtomicBool, AtomicI64, Ordering},
    Arc,
};
#[cfg(feature = "metrics")]
use std::time::Instant;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tower::builder::ServiceBuilder;
use tower::layer::util::Identity;
use tower::layer::Layer;
use tower::util::BoxCloneService;
use tower::{Service, ServiceExt};
use tracing::{debug, instrument, warn};

type HandlerService = BoxCloneService<RequestMessage, DispatchResult, DapError>;

const REQUEST_CANCELLED_CODE: i32 = -32800;

pub struct Server<L = Identity>
where
    L: Clone,
{
    cfg: ServerConfig,
    service_builder: ServiceBuilder<L>,
}

#[derive(Clone, Copy)]
pub struct ServerConfig {
    pub outbound_capacity: usize,
    pub max_header_bytes: usize,
    pub max_body_bytes: usize,
    pub request_timeout_ms: Option<u64>,
    pub max_in_flight: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            outbound_capacity: 256,
            max_header_bytes: 32 * 1024,
            max_body_bytes: 16 * 1024 * 1024,
            request_timeout_ms: None,
            max_in_flight: 64,
        }
    }
}

impl Server {
    pub fn new() -> Self {
        Self {
            cfg: ServerConfig::default(),
            service_builder: ServiceBuilder::new(),
        }
    }

    pub fn builder() -> ServerBuilder {
        ServerBuilder::new()
    }
}

impl<L> Server<L>
where
    L: Clone + Send + Sync + 'static,
{
    fn new_with_builder(cfg: ServerConfig, builder: ServiceBuilder<L>) -> Self {
        Self {
            cfg,
            service_builder: builder,
        }
    }

    /// Serve a single stdio session. Blocks until EOF or fatal error.
    #[instrument(name = "dap_server_stdio", skip_all)]
    pub async fn serve<A>(self, adapter: A) -> io::Result<()>
    where
        A: DebugAdapter,
        L: Layer<DefaultService<A>>,
        <L as Layer<DefaultService<A>>>::Service: Service<RequestMessage, Response = DispatchResult, Error = DapError>
            + Clone
            + Send
            + 'static,
        <<L as Layer<DefaultService<A>>>::Service as Service<RequestMessage>>::Future:
            Send + 'static,
    {
        let conn = stdio_connection().await;
        self.serve_with_connection(conn, adapter).await
    }

    /// Serve a stdio session using a `Router` implementation for dispatch.
    #[instrument(name = "dap_server_stdio", skip_all)]
    pub async fn serve_routed<A>(self, adapter: A) -> io::Result<()>
    where
        A: DebugAdapter + crate::router::Router,
        L: Layer<RouterService<A>>,
        <L as Layer<RouterService<A>>>::Service: Service<RequestMessage, Response = DispatchResult, Error = DapError>
            + Clone
            + Send
            + 'static,
        <<L as Layer<RouterService<A>>>::Service as Service<RequestMessage>>::Future:
            Send + 'static,
    {
        let conn = stdio_connection().await;
        self.serve_with_connection_routed(conn, adapter).await
    }

    fn build_service<S>(&self, service: S) -> HandlerService
    where
        L: Layer<S>,
        <L as Layer<S>>::Service: Service<RequestMessage, Response = DispatchResult, Error = DapError>
            + Clone
            + Send
            + 'static,
        <<L as Layer<S>>::Service as Service<RequestMessage>>::Future: Send + 'static,
        S: Service<RequestMessage, Response = DispatchResult, Error = DapError>
            + Clone
            + Send
            + 'static,
        S::Future: Send + 'static,
    {
        let layered = self.service_builder.clone().service(service);
        HandlerService::new(layered)
    }

    fn make_default_handler<A>(&self, adapter: Arc<A>, client: Client) -> HandlerService
    where
        A: DebugAdapter,
        L: Layer<DefaultService<A>>,
        <L as Layer<DefaultService<A>>>::Service: Service<RequestMessage, Response = DispatchResult, Error = DapError>
            + Clone
            + Send
            + 'static,
        <<L as Layer<DefaultService<A>>>::Service as Service<RequestMessage>>::Future:
            Send + 'static,
    {
        let base = DefaultService::new(adapter, client);
        self.build_service(base)
    }

    fn make_router_handler<A>(&self, adapter: Arc<A>, client: Client) -> HandlerService
    where
        A: DebugAdapter + crate::router::Router,
        L: Layer<RouterService<A>>,
        <L as Layer<RouterService<A>>>::Service: Service<RequestMessage, Response = DispatchResult, Error = DapError>
            + Clone
            + Send
            + 'static,
        <<L as Layer<RouterService<A>>>::Service as Service<RequestMessage>>::Future:
            Send + 'static,
    {
        let base = RouterService::new(adapter, client);
        self.build_service(base)
    }

    /// Serve a single TCP session by binding and accepting one connection.
    #[instrument(name = "dap_server_tcp_once", skip_all, fields(addr = %addr))]
    pub async fn serve_tcp_once<A>(self, addr: std::net::SocketAddr, adapter: A) -> io::Result<()>
    where
        A: DebugAdapter,
        L: Layer<DefaultService<A>>,
        <L as Layer<DefaultService<A>>>::Service: Service<RequestMessage, Response = DispatchResult, Error = DapError>
            + Clone
            + Send
            + 'static,
        <<L as Layer<DefaultService<A>>>::Service as Service<RequestMessage>>::Future:
            Send + 'static,
    {
        let listener = tokio::net::TcpListener::bind(addr).await?;
        let (stream, peer) = listener.accept().await?;
        debug!(?peer, "accepted tcp client");
        let conn = crate::transport::tcp_connection(stream);
        self.serve_with_connection(conn, adapter).await
    }

    /// Accept loop for multiple TCP clients. Each client gets its own session.
    /// The `factory` creates a fresh adapter instance per connection.
    #[instrument(name = "dap_server_tcp", skip_all, fields(addr = %addr))]
    pub async fn serve_tcp<F, A>(self, addr: std::net::SocketAddr, factory: F) -> io::Result<()>
    where
        F: Fn() -> A + Send + Sync + 'static,
        A: DebugAdapter,
        L: Layer<DefaultService<A>>,
        <L as Layer<DefaultService<A>>>::Service: Service<RequestMessage, Response = DispatchResult, Error = DapError>
            + Clone
            + Send
            + 'static,
        <<L as Layer<DefaultService<A>>>::Service as Service<RequestMessage>>::Future:
            Send + 'static,
    {
        let listener = tokio::net::TcpListener::bind(addr).await?;
        let server = Arc::new(self);
        loop {
            let (stream, peer) = listener.accept().await?;
            let conn = crate::transport::tcp_connection(stream);
            let server = server.clone();
            let adapter = factory();
            tracing::info!(?peer, "accepted tcp client");
            tokio::spawn(async move {
                let _ = server.serve_with_connection(conn, adapter).await;
            });
        }
    }

    #[instrument(name = "dap_server", skip_all, fields(max_in_flight = self.cfg.max_in_flight))]
    pub async fn serve_with_connection<A, R, W>(
        &self,
        conn: Connection<R, W>,
        adapter: A,
    ) -> io::Result<()>
    where
        A: DebugAdapter,
        R: tokio::io::AsyncRead + Unpin + Send + 'static,
        W: tokio::io::AsyncWrite + Unpin + Send + 'static,
        L: Layer<DefaultService<A>>,
        <L as Layer<DefaultService<A>>>::Service: Service<RequestMessage, Response = DispatchResult, Error = DapError>
            + Clone
            + Send
            + 'static,
        <<L as Layer<DefaultService<A>>>::Service as Service<RequestMessage>>::Future:
            Send + 'static,
    {
        let (reader, writer) = {
            let (r, w) = conn.into_boxed().split_boxed();
            let r = r.with_limits(self.cfg.max_header_bytes, self.cfg.max_body_bytes);
            (r, w)
        };
        let adapter = Arc::new(adapter);
        let (tx, rx) = mpsc::channel::<Message>(self.cfg.outbound_capacity);
        let seq = Arc::new(AtomicI64::new(1));
        let pending: Arc<
            tokio::sync::Mutex<HashMap<i64, tokio::sync::oneshot::Sender<ResponseMessage>>>,
        > = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let client = Client::new_with_pending(tx.clone(), seq.clone(), pending.clone());
        let handler = self.make_default_handler(adapter.clone(), client.clone());

        run_session(
            &self.cfg, adapter, reader, writer, tx, rx, seq, pending, client, handler,
        )
        .await
    }

    #[instrument(name = "dap_server", skip_all, fields(max_in_flight = self.cfg.max_in_flight))]
    pub async fn serve_with_connection_routed<A, R, W>(
        &self,
        conn: Connection<R, W>,
        adapter: A,
    ) -> io::Result<()>
    where
        A: DebugAdapter + crate::router::Router,
        R: tokio::io::AsyncRead + Unpin + Send + 'static,
        W: tokio::io::AsyncWrite + Unpin + Send + 'static,
        L: Layer<RouterService<A>>,
        <L as Layer<RouterService<A>>>::Service: Service<RequestMessage, Response = DispatchResult, Error = DapError>
            + Clone
            + Send
            + 'static,
        <<L as Layer<RouterService<A>>>::Service as Service<RequestMessage>>::Future:
            Send + 'static,
    {
        let (reader, writer) = {
            let (r, w) = conn.into_boxed().split_boxed();
            let r = r.with_limits(self.cfg.max_header_bytes, self.cfg.max_body_bytes);
            (r, w)
        };
        let adapter = Arc::new(adapter);
        let (tx, rx) = mpsc::channel::<Message>(self.cfg.outbound_capacity);
        let seq = Arc::new(AtomicI64::new(1));
        let pending: Arc<
            tokio::sync::Mutex<HashMap<i64, tokio::sync::oneshot::Sender<ResponseMessage>>>,
        > = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let client = Client::new_with_pending(tx.clone(), seq.clone(), pending.clone());
        let handler = self.make_router_handler(adapter.clone(), client.clone());

        run_session(
            &self.cfg, adapter, reader, writer, tx, rx, seq, pending, client, handler,
        )
        .await
    }

    /// Serve over a WebSocket reader/writer pair that uses JSON-per-frame (no Content-Length).
    #[cfg(feature = "ws")]
    pub async fn serve_with_websocket_routed<A, S>(
        &self,
        ws_stream: tokio_tungstenite::WebSocketStream<S>,
        adapter: A,
    ) -> io::Result<()>
    where
        A: DebugAdapter + crate::router::Router,
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
        L: Layer<RouterService<A>>,
        <L as Layer<RouterService<A>>>::Service: Service<RequestMessage, Response = DispatchResult, Error = DapError>
            + Clone
            + Send
            + 'static,
        <<L as Layer<RouterService<A>>>::Service as Service<RequestMessage>>::Future:
            Send + 'static,
    {
        let (mut writer_ws, mut reader_ws) = ws::split(ws_stream);
        let adapter = Arc::new(adapter);
        let (tx, mut rx) = mpsc::channel::<Message>(self.cfg.outbound_capacity);
        let seq = Arc::new(AtomicI64::new(1));
        let pending: Arc<
            tokio::sync::Mutex<HashMap<i64, tokio::sync::oneshot::Sender<ResponseMessage>>>,
        > = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let client = Client::new_with_pending(tx.clone(), seq.clone(), pending.clone());
        let handler = self.make_router_handler(adapter.clone(), client.clone());

        let cfg = self.cfg;

        let writer_task = tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                let _ = writer_ws.write(&msg).await;
            }
        });

        let result = run_session_loop(
            &cfg,
            adapter,
            &mut reader_ws,
            tx.clone(),
            seq.clone(),
            pending.clone(),
            client,
            handler,
        )
        .await;

        drop(tx);
        let _ = writer_task.await;
        result
    }
}

pub struct ServerBuilder<L = Identity>
where
    L: Clone + Send + Sync + 'static,
{
    cfg: ServerConfig,
    service_builder: ServiceBuilder<L>,
}

impl ServerBuilder {
    fn new() -> Self {
        Self {
            cfg: ServerConfig::default(),
            service_builder: ServiceBuilder::new(),
        }
    }
}

impl<L> ServerBuilder<L>
where
    L: Clone + Send + Sync + 'static,
{
    pub fn outbound_capacity(mut self, n: usize) -> Self {
        self.cfg.outbound_capacity = n;
        self
    }

    pub fn max_header_bytes(mut self, n: usize) -> Self {
        self.cfg.max_header_bytes = n;
        self
    }

    pub fn max_body_bytes(mut self, n: usize) -> Self {
        self.cfg.max_body_bytes = n;
        self
    }

    pub fn request_timeout_ms(mut self, ms: Option<u64>) -> Self {
        self.cfg.request_timeout_ms = ms;
        self
    }

    pub fn max_in_flight(mut self, n: usize) -> Self {
        self.cfg.max_in_flight = n;
        self
    }

    pub fn layer<T>(self, layer: T) -> ServerBuilder<tower::layer::util::Stack<T, L>>
    where
        T: Clone + Send + Sync + 'static,
    {
        ServerBuilder {
            cfg: self.cfg,
            service_builder: self.service_builder.layer(layer),
        }
    }

    pub fn build(self) -> Server<L> {
        Server::new_with_builder(self.cfg, self.service_builder)
    }
}

#[async_trait]
trait SessionReader: Send {
    async fn read_message(&mut self) -> io::Result<Option<Message>>;
}

#[async_trait]
trait SessionWriter: Send {
    async fn write_message(&mut self, msg: &Message) -> io::Result<()>;
}

#[async_trait]
impl<R> SessionReader for transport::Reader<R>
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    async fn read_message(&mut self) -> io::Result<Option<Message>> {
        self.read().await
    }
}

#[async_trait]
impl<W> SessionWriter for transport::Writer<W>
where
    W: tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    async fn write_message(&mut self, msg: &Message) -> io::Result<()> {
        self.write(msg).await
    }
}

#[cfg(feature = "ws")]
#[async_trait]
impl<S> SessionReader for ws::WsReader<S>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    async fn read_message(&mut self) -> io::Result<Option<Message>> {
        self.read().await
    }
}

#[cfg(feature = "ws")]
#[async_trait]
impl<S> SessionWriter for ws::WsWriter<S>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    async fn write_message(&mut self, msg: &Message) -> io::Result<()> {
        self.write(msg).await
    }
}

async fn run_session<A, Rd, Wr>(
    cfg: &ServerConfig,
    adapter: Arc<A>,
    mut reader: Rd,
    mut writer: Wr,
    tx: mpsc::Sender<Message>,
    mut rx: mpsc::Receiver<Message>,
    seq: Arc<AtomicI64>,
    pending: Arc<tokio::sync::Mutex<HashMap<i64, tokio::sync::oneshot::Sender<ResponseMessage>>>>,
    client: Client,
    handler: HandlerService,
) -> io::Result<()>
where
    A: DebugAdapter,
    Rd: SessionReader + 'static,
    Wr: SessionWriter + 'static,
{
    let writer_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            let _ = writer.write_message(&msg).await;
        }
    });

    let result = run_session_loop(
        cfg,
        adapter,
        &mut reader,
        tx.clone(),
        seq.clone(),
        pending.clone(),
        client,
        handler,
    )
    .await;

    drop(tx);
    let _ = writer_task.await;
    result
}

#[allow(clippy::too_many_arguments)]
async fn run_session_loop<A, Rd>(
    cfg: &ServerConfig,
    adapter: Arc<A>,
    reader: &mut Rd,
    tx: mpsc::Sender<Message>,
    seq: Arc<AtomicI64>,
    pending: Arc<tokio::sync::Mutex<HashMap<i64, tokio::sync::oneshot::Sender<ResponseMessage>>>>,
    client: Client,
    handler: HandlerService,
) -> io::Result<()>
where
    A: DebugAdapter,
    Rd: SessionReader + Send,
{
    let sem = Arc::new(tokio::sync::Semaphore::new(cfg.max_in_flight));
    let inflight: Arc<
        tokio::sync::Mutex<
            HashMap<
                i64,
                (
                    tokio::task::JoinHandle<()>,
                    Arc<AtomicBool>,
                    String,
                    CancellationToken,
                ),
            >,
        >,
    > = Arc::new(tokio::sync::Mutex::new(HashMap::new()));

    while let Some(msg) = reader.read_message().await? {
        match msg {
            Message::Request(req) => {
                let span = tracing::info_span!(
                    "dap.request",
                    command = %req.command,
                    seq = req.seq,
                    status = tracing::field::Empty
                );
                let span_for_task = span.clone();
                let _enter = span.enter();
                debug!(command = %req.command, seq = req.seq, "request received");
                #[cfg(feature = "metrics")]
                {
                    metrics::counter!(
                        "tower_dap_incoming_requests_total",
                        1,
                        "command" => req.command.clone()
                    );
                }
                #[cfg(feature = "metrics")]
                let started = Instant::now();
                let cmd = req.command.as_str();
                if cmd == "cancel" {
                    handle_cancel(
                        &adapter,
                        &tx,
                        &seq,
                        &inflight,
                        &client,
                        &span,
                        #[cfg(feature = "metrics")]
                        started,
                        req,
                    )
                    .await?;
                    continue;
                }
                if cmd == "disconnect" {
                    if handle_disconnect(&adapter, &tx, &seq, &inflight, &client, &span, req)
                        .await?
                    {
                        break;
                    }
                    continue;
                }

                spawn_request_handler(
                    cfg,
                    &adapter,
                    &client,
                    &tx,
                    &seq,
                    &sem,
                    &inflight,
                    handler.clone(),
                    req,
                    span_for_task,
                    #[cfg(feature = "metrics")]
                    started,
                )
                .await;
            }
            Message::Response(resp) => {
                #[cfg(feature = "metrics")]
                {
                    metrics::counter!(
                        "tower_dap_incoming_messages_total",
                        1u64,
                        "kind" => "response"
                    );
                }
                if let Some(tx_resp) = pending.lock().await.remove(&resp.request_seq) {
                    let _ = tx_resp.send(resp);
                } else {
                    let _ = client
                        .output(Some("console"), "ignored unexpected response from client\n")
                        .await;
                }
            }
            Message::Event(ev) => {
                #[cfg(feature = "metrics")]
                {
                    metrics::counter!(
                        "tower_dap_incoming_messages_total",
                        1u64,
                        "kind" => "event",
                        "event" => ev.event.clone()
                    );
                }
                let _ = client
                    .output(
                        Some("console"),
                        format!("ignored unexpected client event: {}\n", ev.event),
                    )
                    .await;
            }
        }
    }

    Ok(())
}

async fn spawn_request_handler<A>(
    cfg: &ServerConfig,
    adapter: &Arc<A>,
    client: &Client,
    tx: &mpsc::Sender<Message>,
    seq: &Arc<AtomicI64>,
    sem: &Arc<tokio::sync::Semaphore>,
    inflight: &Arc<
        tokio::sync::Mutex<
            HashMap<
                i64,
                (
                    tokio::task::JoinHandle<()>,
                    Arc<AtomicBool>,
                    String,
                    CancellationToken,
                ),
            >,
        >,
    >,
    handler: HandlerService,
    req: RequestMessage,
    span: tracing::Span,
    #[cfg(feature = "metrics")] started: Instant,
) where
    A: DebugAdapter,
{
    let adapter_task = adapter.clone();
    let client_task = client.clone();
    let tx_task = tx.clone();
    let seq_task = seq.clone();
    let sem_task = sem.clone();
    let inflight_task = inflight.clone();
    let req_task = req.clone();
    let responded_flag = Arc::new(AtomicBool::new(false));
    let responded_task = responded_flag.clone();
    let handler_task = handler.clone();
    let token = CancellationToken::new();
    let ctx = crate::ctx::RequestCtx {
        token: token.clone(),
        seq: req.seq,
        command: req.command.clone(),
        started: std::time::Instant::now(),
    };
    let timeout_ms = cfg.request_timeout_ms;

    let handle = tokio::spawn(async move {
        let _enter = span.enter();
        let _permit = sem_task.acquire_owned().await.unwrap();
        let svc = handler_task.clone();
        let fut = svc.oneshot(req_task.clone());
        let fut = crate::ctx::scope(ctx, fut);
        let result = if let Some(ms) = timeout_ms {
            match tokio::time::timeout(std::time::Duration::from_millis(ms), fut).await {
                Ok(r) => r,
                Err(_) => Err(DapError::Internal("request timed out".into())),
            }
        } else {
            fut.await
        };
        match result {
            Ok(dispatch) => {
                if !responded_task.swap(true, Ordering::SeqCst) {
                    let seqn = seq_task.fetch_add(1, Ordering::SeqCst);
                    let resp = ResponseMessage::ok(
                        seqn,
                        req_task.seq,
                        req_task.command.clone(),
                        dispatch.body,
                    );
                    let _ = tx_task.send(Message::Response(resp)).await;
                    if matches!(dispatch.post_action, PostAction::Initialized) {
                        if let Err(err) = client_task.initialized().await {
                            warn!(error = %err, "failed to emit initialized event");
                        }
                        if let Err(err) = adapter_task.on_initialized(&client_task).await {
                            let _ = client_task
                                .output(Some("stderr"), format!("on_initialized error: {}", err))
                                .await;
                        }
                    }
                    span.record("status", tracing::field::display("ok"));
                }
            }
            Err(err) => {
                if !responded_task.swap(true, Ordering::SeqCst) {
                    warn!(
                        command = %req_task.command,
                        seq = req_task.seq,
                        error = %err,
                        "request failed"
                    );
                    let seqn = seq_task.fetch_add(1, Ordering::SeqCst);
                    let resp = if let Some(body) = err.code_body() {
                        ResponseMessage::err_with_body(
                            seqn,
                            req_task.seq,
                            req_task.command.clone(),
                            err.message(),
                            Some(body),
                        )
                    } else {
                        ResponseMessage::err(
                            seqn,
                            req_task.seq,
                            req_task.command.clone(),
                            err.message(),
                        )
                    };
                    let _ = tx_task.send(Message::Response(resp)).await;
                    span.record("status", tracing::field::display("error"));
                }
            }
        }
        inflight_task.lock().await.remove(&req_task.seq);
        #[cfg(feature = "metrics")]
        {
            let dur = started.elapsed().as_secs_f64();
            metrics::histogram!(
                "tower_dap_request_duration_seconds",
                dur,
                "command" => req_task.command.clone()
            );
        }
    });

    inflight.lock().await.insert(
        req.seq,
        (handle, responded_flag, req.command.clone(), token),
    );
}

async fn handle_cancel<A>(
    adapter: &Arc<A>,
    tx: &mpsc::Sender<Message>,
    seq: &Arc<AtomicI64>,
    inflight: &Arc<
        tokio::sync::Mutex<
            HashMap<
                i64,
                (
                    tokio::task::JoinHandle<()>,
                    Arc<AtomicBool>,
                    String,
                    CancellationToken,
                ),
            >,
        >,
    >,
    client: &Client,
    span: &tracing::Span,
    #[cfg(feature = "metrics")] started: Instant,
    req: RequestMessage,
) -> io::Result<()>
where
    A: DebugAdapter,
{
    let args_v = req.arguments.clone().unwrap_or(serde_json::Value::Null);
    match serde_json::from_value::<t::CancelArguments>(args_v) {
        Ok(args) => {
            let mut cancel_error: Option<DapError> = None;
            if let Some(progress_id) = args.progress_id.clone() {
                if let Err(err) = adapter.cancel_progress(client, progress_id).await {
                    cancel_error = Some(err);
                }
            }
            if let Some(request_id) = args.request_id.map(|x| x as i64) {
                if let Some((handle, responded, orig_cmd, token)) =
                    inflight.lock().await.remove(&request_id)
                {
                    if !responded.swap(true, Ordering::SeqCst) {
                        let seqn = seq.fetch_add(1, Ordering::SeqCst);
                        let resp = cancellation_response(seqn, request_id, &orig_cmd);
                        tx.send(Message::Response(resp)).await.map_err(|_| {
                            io::Error::new(io::ErrorKind::BrokenPipe, "writer closed")
                        })?;
                    }
                    token.cancel();
                    drop(handle);
                }
            }

            if let Some(err) = cancel_error {
                let seqn = seq.fetch_add(1, Ordering::SeqCst);
                let resp = if let Some(body) = err.code_body() {
                    ResponseMessage::err_with_body(
                        seqn,
                        req.seq,
                        req.command.clone(),
                        err.message(),
                        Some(body),
                    )
                } else {
                    ResponseMessage::err(seqn, req.seq, req.command.clone(), err.message())
                };
                tx.send(Message::Response(resp))
                    .await
                    .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "writer closed"))?;
                span.record("status", tracing::field::display("error"));
            } else {
                let seqn = seq.fetch_add(1, Ordering::SeqCst);
                let resp = ResponseMessage::ok(seqn, req.seq, req.command.clone(), None);
                tx.send(Message::Response(resp))
                    .await
                    .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "writer closed"))?;
                span.record("status", tracing::field::display("cancel"));
                #[cfg(feature = "metrics")]
                {
                    let dur = started.elapsed().as_secs_f64();
                    metrics::histogram!(
                        "tower_dap_request_duration_seconds",
                        dur,
                        "command" => req.command.clone(),
                        "status" => "cancel"
                    );
                    metrics::counter!(
                        "tower_dap_requests_completed_total",
                        1u64,
                        "command" => req.command.clone(),
                        "status" => "cancel"
                    );
                }
            }
            Ok(())
        }
        Err(e) => {
            let seqn = seq.fetch_add(1, Ordering::SeqCst);
            let resp = ResponseMessage::err(
                seqn,
                req.seq,
                req.command.clone(),
                format!("invalid cancel args: {}", e),
            );
            tx.send(Message::Response(resp))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "writer closed"))?;
            span.record("status", tracing::field::display("invalid_cancel"));
            #[cfg(feature = "metrics")]
            {
                let dur = started.elapsed().as_secs_f64();
                metrics::histogram!(
                    "tower_dap_request_duration_seconds",
                    dur,
                    "command" => req.command.clone(),
                    "status" => "invalid_cancel"
                );
                metrics::counter!(
                    "tower_dap_requests_completed_total",
                    1u64,
                    "command" => req.command.clone(),
                    "status" => "invalid_cancel"
                );
            }
            Ok(())
        }
    }
}

async fn handle_disconnect<A>(
    adapter: &Arc<A>,
    tx: &mpsc::Sender<Message>,
    seq: &Arc<AtomicI64>,
    inflight: &Arc<
        tokio::sync::Mutex<
            HashMap<
                i64,
                (
                    tokio::task::JoinHandle<()>,
                    Arc<AtomicBool>,
                    String,
                    CancellationToken,
                ),
            >,
        >,
    >,
    client: &Client,
    span: &tracing::Span,
    req: RequestMessage,
) -> io::Result<bool>
where
    A: DebugAdapter,
{
    let args_v = req.arguments.clone().unwrap_or(serde_json::Value::Null);
    match serde_json::from_value::<t::DisconnectArguments>(args_v) {
        Ok(args) => {
            if let Err(err) = adapter.disconnect(client, args).await {
                let seqn = seq.fetch_add(1, Ordering::SeqCst);
                let resp = ResponseMessage::err(seqn, req.seq, req.command.clone(), err.message());
                tx.send(Message::Response(resp))
                    .await
                    .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "writer closed"))?;
                span.record("status", tracing::field::display("error"));
                return Ok(false);
            }

            let mut to_cancel = Vec::new();
            {
                let mut guard = inflight.lock().await;
                for (id, (_handle, responded, command, token)) in guard.drain() {
                    to_cancel.push((id, responded, command, token));
                }
            }

            for (request_id, responded, command, token) in to_cancel {
                if !responded.swap(true, Ordering::SeqCst) {
                    let seqn = seq.fetch_add(1, Ordering::SeqCst);
                    let resp = cancellation_response(seqn, request_id, &command);
                    let _ = tx
                        .send(Message::Response(resp))
                        .await
                        .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "writer closed"));
                }
                token.cancel();
            }

            let seqn = seq.fetch_add(1, Ordering::SeqCst);
            let resp = ResponseMessage::ok(seqn, req.seq, req.command.clone(), None);
            tx.send(Message::Response(resp))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "writer closed"))?;
            span.record("status", tracing::field::display("ok"));
            Ok(true)
        }
        Err(e) => {
            let seqn = seq.fetch_add(1, Ordering::SeqCst);
            let resp = ResponseMessage::err(
                seqn,
                req.seq,
                req.command.clone(),
                format!("invalid disconnect args: {}", e),
            );
            tx.send(Message::Response(resp))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "writer closed"))?;
            span.record("status", tracing::field::display("error"));
            Ok(false)
        }
    }
}

fn cancellation_response(seq: i64, request_seq: i64, command: &str) -> ResponseMessage {
    let err = DapError::WithCode {
        code: REQUEST_CANCELLED_CODE,
        message: "cancelled".into(),
        source: None,
        data: None,
    };
    let message = String::from("cancelled");
    if let Some(body) = err.code_body() {
        ResponseMessage::err_with_body(seq, request_seq, command.to_string(), message, Some(body))
    } else {
        ResponseMessage::err(seq, request_seq, command.to_string(), message)
    }
}
