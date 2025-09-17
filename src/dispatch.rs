use crate::{client::Client, error::DapError, types as t, DebugAdapter, RequestMessage};
use serde_json::json;

/// Result produced by routing a single DAP request.
#[derive(Debug, Clone)]
pub struct DispatchResult {
    pub body: Option<serde_json::Value>,
    pub post_action: PostAction,
}

impl DispatchResult {
    pub fn none() -> Self {
        Self {
            body: None,
            post_action: PostAction::None,
        }
    }

    pub fn with_body(body: serde_json::Value) -> Self {
        Self {
            body: Some(body),
            post_action: PostAction::None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PostAction {
    None,
    /// Send the `initialized` event and call `DebugAdapter::on_initialized`.
    Initialized,
}

/// Default routing logic that mirrors the strongly-typed `DebugAdapter` trait.
pub async fn dispatch_debug_adapter(
    adapter: &dyn DebugAdapter,
    client: &Client,
    req: &RequestMessage,
) -> Result<DispatchResult, DapError> {
    use crate::{parse_args, to_json};

    let result = match req.command.as_str() {
        // Lifecycle (disconnect handled by caller)
        "initialize" => {
            let args: t::InitializeRequestArguments =
                parse_args!(req, t::InitializeRequestArguments, "initialize")?;
            let caps = adapter.initialize(client, args).await?;
            let body = json!({ "capabilities": caps });
            DispatchResult {
                body: Some(body),
                post_action: PostAction::Initialized,
            }
        }
        "configurationDone" => {
            let args: t::ConfigurationDoneArguments =
                parse_args!(req, t::ConfigurationDoneArguments, "configurationDone")?;
            adapter.configuration_done(client, args).await?;
            DispatchResult::none()
        }
        // Launch/Attach
        "launch" => {
            let args: t::LaunchRequestArguments =
                parse_args!(req, t::LaunchRequestArguments, "launch")?;
            adapter.launch(client, args).await?;
            DispatchResult::none()
        }
        "attach" => {
            let args: t::AttachRequestArguments =
                parse_args!(req, t::AttachRequestArguments, "attach")?;
            adapter.attach(client, args).await?;
            DispatchResult::none()
        }
        // Execution control
        "continue" => {
            let args: t::ContinueArguments = parse_args!(req, t::ContinueArguments, "continue")?;
            let resp = adapter.r#continue(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "next" => {
            let args: t::NextArguments = parse_args!(req, t::NextArguments, "next")?;
            adapter.next(client, args).await?;
            DispatchResult::none()
        }
        "stepIn" => {
            let args: t::StepInArguments = parse_args!(req, t::StepInArguments, "stepIn")?;
            adapter.step_in(client, args).await?;
            DispatchResult::none()
        }
        "stepOut" => {
            let args: t::StepOutArguments = parse_args!(req, t::StepOutArguments, "stepOut")?;
            adapter.step_out(client, args).await?;
            DispatchResult::none()
        }
        // Threads/Stack/Scopes/Variables
        "threads" => {
            let resp = adapter.threads(client).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "stackTrace" => {
            let args: t::StackTraceArguments =
                parse_args!(req, t::StackTraceArguments, "stackTrace")?;
            let resp = adapter.stack_trace(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "scopes" => {
            let args: t::ScopesArguments = parse_args!(req, t::ScopesArguments, "scopes")?;
            let resp = adapter.scopes(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "variables" => {
            let args: t::VariablesArguments = parse_args!(req, t::VariablesArguments, "variables")?;
            let resp = adapter.variables(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        // Evaluate
        "evaluate" => {
            let args: t::EvaluateArguments = parse_args!(req, t::EvaluateArguments, "evaluate")?;
            let resp = adapter.evaluate(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        // Control / management commands
        "restart" => {
            let args: t::RestartArguments = parse_args!(req, t::RestartArguments, "restart")?;
            adapter.restart(client, args).await?;
            DispatchResult::none()
        }
        "restartFrame" => {
            let args: t::RestartFrameArguments =
                parse_args!(req, t::RestartFrameArguments, "restartFrame")?;
            adapter.restart_frame(client, args).await?;
            DispatchResult::none()
        }
        "reverseContinue" => {
            let args: t::ReverseContinueArguments =
                parse_args!(req, t::ReverseContinueArguments, "reverseContinue")?;
            adapter.reverse_continue(client, args).await?;
            DispatchResult::none()
        }
        "stepBack" => {
            let args: t::StepBackArguments = parse_args!(req, t::StepBackArguments, "stepBack")?;
            adapter.step_back(client, args).await?;
            DispatchResult::none()
        }
        "stepInTargets" => {
            let args: t::StepInTargetsArguments =
                parse_args!(req, t::StepInTargetsArguments, "stepInTargets")?;
            let resp = adapter.step_in_targets(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "setDataBreakpoints" => {
            let args: t::SetDataBreakpointsArguments =
                parse_args!(req, t::SetDataBreakpointsArguments, "setDataBreakpoints")?;
            let resp = adapter.set_data_breakpoints(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "terminate" => {
            let args: t::TerminateArguments = parse_args!(req, t::TerminateArguments, "terminate")?;
            adapter.terminate(client, args).await?;
            DispatchResult::none()
        }
        "terminateThreads" => {
            let args: t::TerminateThreadsArguments =
                parse_args!(req, t::TerminateThreadsArguments, "terminateThreads")?;
            adapter.terminate_threads(client, args).await?;
            DispatchResult::none()
        }
        // Symbols/introspection
        "completions" => {
            let args: t::CompletionsArguments =
                parse_args!(req, t::CompletionsArguments, "completions")?;
            let resp = adapter.completions(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "modules" => {
            let args: t::ModulesArguments = parse_args!(req, t::ModulesArguments, "modules")?;
            let resp = adapter.modules(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "loadedSources" => {
            let args: t::LoadedSourcesArguments =
                parse_args!(req, t::LoadedSourcesArguments, "loadedSources")?;
            let resp = adapter.loaded_sources(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "exceptionInfo" => {
            let args: t::ExceptionInfoArguments =
                parse_args!(req, t::ExceptionInfoArguments, "exceptionInfo")?;
            let resp = adapter.exception_info(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "dataBreakpointInfo" => {
            let args: t::DataBreakpointInfoArguments =
                parse_args!(req, t::DataBreakpointInfoArguments, "dataBreakpointInfo")?;
            let resp = adapter.data_breakpoint_info(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "locations" => {
            let args: t::LocationsArguments = parse_args!(req, t::LocationsArguments, "locations")?;
            let resp = adapter.locations(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        // Breakpoints
        "setBreakpoints" => {
            let args: t::SetBreakpointsArguments =
                parse_args!(req, t::SetBreakpointsArguments, "setBreakpoints")?;
            let resp = adapter.set_breakpoints(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "setFunctionBreakpoints" => {
            let args: t::SetFunctionBreakpointsArguments = parse_args!(
                req,
                t::SetFunctionBreakpointsArguments,
                "setFunctionBreakpoints"
            )?;
            let resp = adapter.set_function_breakpoints(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "setExceptionBreakpoints" => {
            let args: t::SetExceptionBreakpointsArguments = parse_args!(
                req,
                t::SetExceptionBreakpointsArguments,
                "setExceptionBreakpoints"
            )?;
            let resp = adapter.set_exception_breakpoints(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "setInstructionBreakpoints" => {
            let args: t::SetInstructionBreakpointsArguments = parse_args!(
                req,
                t::SetInstructionBreakpointsArguments,
                "setInstructionBreakpoints"
            )?;
            let resp = adapter.set_instruction_breakpoints(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "breakpointLocations" => {
            let args: t::BreakpointLocationsArguments =
                parse_args!(req, t::BreakpointLocationsArguments, "breakpointLocations")?;
            let resp = adapter.breakpoint_locations(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        // Variable and expression updates
        "setVariable" => {
            let args: t::SetVariableArguments =
                parse_args!(req, t::SetVariableArguments, "setVariable")?;
            let resp = adapter.set_variable(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "setExpression" => {
            let args: t::SetExpressionArguments =
                parse_args!(req, t::SetExpressionArguments, "setExpression")?;
            let resp = adapter.set_expression(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        // Pause and goto
        "pause" => {
            let args: t::PauseArguments = parse_args!(req, t::PauseArguments, "pause")?;
            adapter.pause(client, args).await?;
            DispatchResult::none()
        }
        "goto" => {
            let args: t::GotoArguments = parse_args!(req, t::GotoArguments, "goto")?;
            adapter.goto(client, args).await?;
            DispatchResult::none()
        }
        "gotoTargets" => {
            let args: t::GotoTargetsArguments =
                parse_args!(req, t::GotoTargetsArguments, "gotoTargets")?;
            let resp = adapter.goto_targets(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        // Source and memory
        "source" => {
            let args: t::SourceArguments = parse_args!(req, t::SourceArguments, "source")?;
            let resp = adapter.source(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "readMemory" => {
            let args: t::ReadMemoryArguments =
                parse_args!(req, t::ReadMemoryArguments, "readMemory")?;
            let resp = adapter.read_memory(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "writeMemory" => {
            let args: t::WriteMemoryArguments =
                parse_args!(req, t::WriteMemoryArguments, "writeMemory")?;
            let resp = adapter.write_memory(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        "disassemble" => {
            let args: t::DisassembleArguments =
                parse_args!(req, t::DisassembleArguments, "disassemble")?;
            let resp = adapter.disassemble(client, args).await?;
            DispatchResult::with_body(to_json!(resp))
        }
        other => return Err(DapError::Unsupported(other.to_string())),
    };

    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::Client;
    use crate::envelope::Message;
    use std::collections::HashMap;
    use std::sync::atomic::AtomicI64;
    use std::sync::{Arc, Mutex};
    use tokio::sync::mpsc;

    struct RecordingAdapter {
        hits: Arc<Mutex<Vec<&'static str>>>,
    }

    impl RecordingAdapter {
        fn new() -> Self {
            Self {
                hits: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn record(&self, name: &'static str) {
            self.hits.lock().unwrap().push(name);
        }
    }

    #[async_trait::async_trait]
    impl DebugAdapter for RecordingAdapter {
        async fn initialize(
            &self,
            _client: &Client,
            _params: t::InitializeRequestArguments,
        ) -> Result<t::Capabilities, DapError> {
            self.record("initialize");
            Ok(t::Capabilities::default())
        }

        async fn r#continue(
            &self,
            _client: &Client,
            _params: t::ContinueArguments,
        ) -> Result<t::ContinueResponse, DapError> {
            self.record("continue");
            Ok(t::ContinueResponse {
                all_threads_continued: Some(true),
            })
        }

        async fn stack_trace(
            &self,
            _client: &Client,
            _params: t::StackTraceArguments,
        ) -> Result<t::StackTraceResponse, DapError> {
            self.record("stackTrace");
            Ok(t::StackTraceResponse {
                stack_frames: vec![t::StackFrame {
                    can_restart: None,
                    column: 1,
                    end_column: None,
                    end_line: None,
                    id: 1,
                    instruction_pointer_reference: None,
                    line: 1,
                    module_id: None,
                    name: "main".into(),
                    presentation_hint: None,
                    source: None,
                }],
                total_frames: Some(1),
            })
        }

        async fn set_breakpoints(
            &self,
            _client: &Client,
            _params: t::SetBreakpointsArguments,
        ) -> Result<t::SetBreakpointsResponse, DapError> {
            self.record("setBreakpoints");
            Ok(t::SetBreakpointsResponse {
                breakpoints: vec![t::Breakpoint {
                    column: None,
                    end_column: None,
                    end_line: None,
                    id: None,
                    instruction_reference: None,
                    line: Some(10),
                    message: None,
                    offset: None,
                    reason: None,
                    source: None,
                    verified: true,
                }],
            })
        }

        async fn read_memory(
            &self,
            _client: &Client,
            _params: t::ReadMemoryArguments,
        ) -> Result<t::ReadMemoryResponse, DapError> {
            self.record("readMemory");
            Ok(t::ReadMemoryResponse {
                address: "0x0".into(),
                data: Some("AA==".into()),
                unreadable_bytes: None,
            })
        }
    }

    fn make_request(command: &str, args: serde_json::Value) -> RequestMessage {
        RequestMessage {
            seq: 1,
            command: command.to_string(),
            arguments: Some(args),
        }
    }

    #[tokio::test]
    async fn initialize_sets_post_action_and_body() {
        let adapter = RecordingAdapter::new();
        let client = dummy_client();
        let req = make_request("initialize", serde_json::json!({"adapterID": "test"}));

        let result = dispatch_debug_adapter(&adapter, &client, &req)
            .await
            .expect("dispatch ok");

        assert_eq!(result.post_action, PostAction::Initialized);
        assert!(matches!(result.body, Some(body) if body.get("capabilities").is_some()));
        assert_eq!(adapter.hits.lock().unwrap().as_slice(), &["initialize"]);
    }

    #[tokio::test]
    async fn continue_routes_and_returns_body() {
        let adapter = RecordingAdapter::new();
        let client = dummy_client();
        let req = make_request("continue", serde_json::json!({"threadId": 1}));

        let result = dispatch_debug_adapter(&adapter, &client, &req)
            .await
            .expect("dispatch ok");

        assert!(
            matches!(result.body, Some(body) if body.get("allThreadsContinued") == Some(&serde_json::json!(true)))
        );
        assert_eq!(adapter.hits.lock().unwrap().as_slice(), &["continue"]);
    }

    #[tokio::test]
    async fn set_breakpoints_returns_breakpoints() {
        let adapter = RecordingAdapter::new();
        let client = dummy_client();
        let req = make_request(
            "setBreakpoints",
            serde_json::json!({"source": {"path": "main.rs"}, "breakpoints": [{"line": 10}]}),
        );

        let result = dispatch_debug_adapter(&adapter, &client, &req)
            .await
            .expect("dispatch ok");

        assert!(matches!(result.body, Some(body) if body.get("breakpoints").is_some()));
        assert_eq!(adapter.hits.lock().unwrap().as_slice(), &["setBreakpoints"]);
    }

    #[tokio::test]
    async fn read_memory_marshals_response() {
        let adapter = RecordingAdapter::new();
        let client = dummy_client();
        let req = make_request(
            "readMemory",
            serde_json::json!({"memoryReference": "0x0", "count": 1}),
        );

        let result = dispatch_debug_adapter(&adapter, &client, &req)
            .await
            .expect("dispatch ok");

        assert!(
            matches!(result.body, Some(body) if body.get("data") == Some(&serde_json::json!("AA==")))
        );
        assert_eq!(adapter.hits.lock().unwrap().as_slice(), &["readMemory"]);
    }

    #[tokio::test]
    async fn unsupported_command_returns_error() {
        let adapter = RecordingAdapter::new();
        let client = dummy_client();
        let req = make_request("unknownCommand", serde_json::json!({}));

        let err = dispatch_debug_adapter(&adapter, &client, &req)
            .await
            .expect_err("should be unsupported");

        assert!(matches!(err, DapError::Unsupported(cmd) if cmd == "unknownCommand"));
    }

    fn dummy_client() -> Client {
        let (tx, _rx) = mpsc::channel::<Message>(1);
        let seq = Arc::new(AtomicI64::new(1));
        let pending = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        Client::new_with_pending(tx, seq, pending)
    }
}
