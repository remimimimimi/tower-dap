// Demonstrates transport and runtime configuration: header/body limits,
// outbound channel capacity, per-request timeout, and in-flight concurrency.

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
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let server = Server::builder()
        .max_header_bytes(8 * 1024)
        .max_body_bytes(4 * 1024 * 1024)
        .outbound_capacity(1024)
        .max_in_flight(32)
        .request_timeout_ms(Some(5_000))
        .build();
    server.serve(Minimal).await
}
