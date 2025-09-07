use tower_dap::{
    types as t, CapabilitiesBuilder, Client, DapError, DapRouter, DebugAdapter, Server,
};

#[derive(DapRouter)]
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
            .output(Some("console"), "Derived router initialized\n")
            .await;
        Ok(())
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
    let server = Server::builder().build();
    // Uses the derived Router dispatch instead of built-in match
    server.serve_routed(Minimal).await
}
