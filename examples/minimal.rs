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
            .output(Some("console"), "Adapter initialized\n")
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

    async fn set_breakpoints(
        &self,
        _client: &Client,
        params: t::SetBreakpointsArguments,
    ) -> Result<t::SetBreakpointsResponse, DapError> {
        let breakpoints = params
            .breakpoints
            .unwrap_or_default()
            .into_iter()
            .map(|sb| t::Breakpoint {
                verified: true,
                line: Some(sb.line as u32),
                ..Default::default()
            })
            .collect();
        Ok(t::SetBreakpointsResponse { breakpoints })
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    Server::new().serve(Minimal).await
}
