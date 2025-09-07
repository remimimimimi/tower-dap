use tower_dap::{types as t, Client, DapError, DebugAdapter, Server};

struct ReverseDemo;

#[async_trait::async_trait]
impl DebugAdapter for ReverseDemo {
    async fn initialize(
        &self,
        _client: &Client,
        _params: t::InitializeRequestArguments,
    ) -> Result<t::Capabilities, DapError> {
        Ok(t::Capabilities::default())
    }

    async fn on_initialized(&self, client: &Client) -> Result<(), DapError> {
        // Ask the client to run a terminal (reverse request)
        let _ = client
            .output(Some("console"), "Requesting runInTerminal...\n")
            .await;
        let args = t::RunInTerminalRequestArguments {
            args: vec!["echo".into(), "Hello from reverse request".into()],
            args_can_be_interpreted_by_shell: Some(true),
            cwd: ".".into(),
            env: None,
            kind: Some(t::RunInTerminalRequestArgumentsKind::Integrated),
            title: Some("tower-dap demo".into()),
        };
        let _ = client.run_in_terminal(args).await;

        // Optionally ask the client to start another debug session
        let _ = client
            .output(Some("console"), "Requesting startDebugging...\n")
            .await;
        let sd_args = t::StartDebuggingRequestArguments {
            configuration: serde_json::json!({"name": "demo-config"}),
            request: t::StartDebuggingRequestArgumentsRequest::Launch,
        };
        let _ = client.start_debugging(sd_args).await; // ignore errors if client doesn't support
        Ok(())
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    Server::new().serve(ReverseDemo).await
}
