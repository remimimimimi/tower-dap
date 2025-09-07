// Demonstrates server-side hard cancellation via `cancel` request.
// Try: send an `evaluate` request and then a `cancel` targeting its seq.
// This example delays `evaluate` so a cancel can interrupt it.

use tower_dap::{types as t, CapabilitiesBuilder, Client, DapError, DebugAdapter, Server};

struct SlowEval;

#[async_trait::async_trait]
impl DebugAdapter for SlowEval {
    async fn initialize(
        &self,
        _client: &Client,
        _params: t::InitializeRequestArguments,
    ) -> Result<t::Capabilities, DapError> {
        Ok(CapabilitiesBuilder::new()
            .supports_cancel_request(true)
            .build())
    }

    async fn evaluate(
        &self,
        _client: &Client,
        _params: t::EvaluateArguments,
    ) -> Result<t::EvaluateResponse, DapError> {
        // Simulate slow work to allow a cancel to arrive.
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        Ok(t::EvaluateResponse {
            result: "done".into(),
            variables_reference: 0,
            ..Default::default()
        })
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    // Consider setting shorter timeouts for demos
    let server = Server::builder().request_timeout_ms(Some(30_000)).build();
    server.serve(SlowEval).await
}
