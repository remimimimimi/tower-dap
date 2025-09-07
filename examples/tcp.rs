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
            .supports_cancel_request(true)
            .build())
    }
    async fn on_initialized(&self, client: &Client) -> Result<(), DapError> {
        let _ = client
            .output(Some("console"), "Adapter initialized over TCP\n")
            .await;
        Ok(())
    }
    async fn launch(
        &self,
        _client: &Client,
        _params: t::LaunchRequestArguments,
    ) -> Result<(), DapError> {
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
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let addr: std::net::SocketAddr = "127.0.0.1:9000".parse().unwrap();
    let server = Server::builder().build();
    server.serve_tcp_once(addr, Minimal).await
}
