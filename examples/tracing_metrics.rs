use tower_dap::{types as t, CapabilitiesBuilder, Client, DapError, DebugAdapter, Server};

struct Minimal;

#[async_trait::async_trait]
impl DebugAdapter for Minimal {
    async fn initialize(
        &self,
        _client: &Client,
        _params: t::InitializeRequestArguments,
    ) -> Result<t::Capabilities, DapError> {
        Ok(CapabilitiesBuilder::new()
            .supports_configuration_done_request(true)
            .build())
    }

    async fn on_initialized(&self, client: &Client) -> Result<(), DapError> {
        let _ = client
            .output(Some("console"), "Tracing/Metrics example initialized\n")
            .await;
        Ok(())
    }

    async fn configuration_done(
        &self,
        _client: &Client,
        _params: t::ConfigurationDoneArguments,
    ) -> Result<(), DapError> {
        Ok(())
    }

    async fn r#continue(
        &self,
        _client: &Client,
        _params: t::ContinueArguments,
    ) -> Result<t::ContinueResponse, DapError> {
        Ok(t::ContinueResponse {
            all_threads_continued: Some(true),
        })
    }

    async fn threads(&self, _client: &Client) -> Result<t::ThreadsResponse, DapError> {
        Ok(t::ThreadsResponse {
            threads: vec![t::Thread {
                id: 1,
                name: "main".into(),
            }],
        })
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    // Tracing with env filter, e.g., RUST_LOG=info,tower_dap=debug
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    // Optional: Prometheus metrics recorder
    #[cfg(feature = "metrics")]
    {
        use hyper::service::{make_service_fn, service_fn};
        use hyper::{Body, Request, Response, Server};
        use std::net::SocketAddr;

        let handle = metrics_exporter_prometheus::PrometheusBuilder::new()
            .install_recorder()
            .expect("install metrics recorder");

        let addr: SocketAddr = "127.0.0.1:9898".parse().unwrap();
        let make_svc = make_service_fn(move |_| {
            let handle = handle.clone();
            async move {
                Ok::<_, hyper::Error>(service_fn(move |req: Request<Body>| {
                    let handle = handle.clone();
                    async move {
                        if req.uri().path() == "/metrics" {
                            let body = handle.render();
                            Ok::<_, hyper::Error>(
                                Response::builder()
                                    .status(200)
                                    .header(
                                        hyper::header::CONTENT_TYPE,
                                        "text/plain; version=0.0.4",
                                    )
                                    .body(Body::from(body))
                                    .unwrap(),
                            )
                        } else {
                            Ok::<_, hyper::Error>(
                                Response::builder()
                                    .status(404)
                                    .body(Body::from("Not Found"))
                                    .unwrap(),
                            )
                        }
                    }
                }))
            }
        });

        tokio::spawn(async move {
            if let Err(e) = Server::bind(&addr).serve(make_svc).await {
                eprintln!("metrics server error: {e}");
            }
        });
        eprintln!("Prometheus metrics listening on http://{addr}/metrics");
    }

    let server = Server::builder()
        .request_timeout_ms(Some(10_000))
        .max_in_flight(128)
        .outbound_capacity(512)
        .build();

    server.serve(Minimal).await
}
