use crate::client::Client;
use crate::error::DapError;
use crate::types as t;
use async_trait::async_trait;

/// Strongly-typed adapter trait for DAP requests.
#[async_trait]
pub trait DebugAdapter: Send + Sync + 'static {
    // Lifecycle
    async fn initialize(
        &self,
        _client: &Client,
        _params: t::InitializeRequestArguments,
    ) -> Result<t::Capabilities, DapError> {
        Err(DapError::Unsupported("initialize".into()))
    }

    async fn on_initialized(&self, _client: &Client) -> Result<(), DapError> {
        Ok(())
    }

    // Launch/Attach
    async fn launch(
        &self,
        _client: &Client,
        _params: t::LaunchRequestArguments,
    ) -> Result<(), DapError> {
        Err(DapError::Unsupported("launch".into()))
    }
    async fn attach(
        &self,
        _client: &Client,
        _params: t::AttachRequestArguments,
    ) -> Result<(), DapError> {
        Err(DapError::Unsupported("attach".into()))
    }
    async fn configuration_done(
        &self,
        _client: &Client,
        _params: t::ConfigurationDoneArguments,
    ) -> Result<(), DapError> {
        Ok(())
    }
    async fn disconnect(
        &self,
        _client: &Client,
        _params: t::DisconnectArguments,
    ) -> Result<(), DapError> {
        Ok(())
    }

    /// Optional hook invoked when the client cancels a long running progress token via `cancel`.
    async fn cancel_progress(
        &self,
        _client: &Client,
        _progress_id: String,
    ) -> Result<(), DapError> {
        Ok(())
    }

    // Execution control
    async fn r#continue(
        &self,
        _client: &Client,
        _params: t::ContinueArguments,
    ) -> Result<t::ContinueResponse, DapError> {
        Err(DapError::Unsupported("continue".into()))
    }
    async fn next(&self, _client: &Client, _params: t::NextArguments) -> Result<(), DapError> {
        Err(DapError::Unsupported("next".into()))
    }
    async fn step_in(&self, _client: &Client, _params: t::StepInArguments) -> Result<(), DapError> {
        Err(DapError::Unsupported("stepIn".into()))
    }
    async fn step_out(
        &self,
        _client: &Client,
        _params: t::StepOutArguments,
    ) -> Result<(), DapError> {
        Err(DapError::Unsupported("stepOut".into()))
    }

    // Threads/Stack/Scopes/Variables
    async fn threads(&self, _client: &Client) -> Result<t::ThreadsResponse, DapError> {
        Err(DapError::Unsupported("threads".into()))
    }
    async fn stack_trace(
        &self,
        _client: &Client,
        _params: t::StackTraceArguments,
    ) -> Result<t::StackTraceResponse, DapError> {
        Err(DapError::Unsupported("stackTrace".into()))
    }
    async fn scopes(
        &self,
        _client: &Client,
        _params: t::ScopesArguments,
    ) -> Result<t::ScopesResponse, DapError> {
        Err(DapError::Unsupported("scopes".into()))
    }
    async fn variables(
        &self,
        _client: &Client,
        _params: t::VariablesArguments,
    ) -> Result<t::VariablesResponse, DapError> {
        Err(DapError::Unsupported("variables".into()))
    }

    // Evaluate
    async fn evaluate(
        &self,
        _client: &Client,
        _params: t::EvaluateArguments,
    ) -> Result<t::EvaluateResponse, DapError> {
        Err(DapError::Unsupported("evaluate".into()))
    }

    // Introspection & lists
    async fn completions(
        &self,
        _client: &Client,
        _params: t::CompletionsArguments,
    ) -> Result<t::CompletionsResponse, DapError> {
        Err(DapError::Unsupported("completions".into()))
    }
    async fn modules(
        &self,
        _client: &Client,
        _params: t::ModulesArguments,
    ) -> Result<t::ModulesResponse, DapError> {
        Err(DapError::Unsupported("modules".into()))
    }
    async fn loaded_sources(
        &self,
        _client: &Client,
        _params: t::LoadedSourcesArguments,
    ) -> Result<t::LoadedSourcesResponse, DapError> {
        Err(DapError::Unsupported("loadedSources".into()))
    }
    async fn exception_info(
        &self,
        _client: &Client,
        _params: t::ExceptionInfoArguments,
    ) -> Result<t::ExceptionInfoResponse, DapError> {
        Err(DapError::Unsupported("exceptionInfo".into()))
    }
    async fn data_breakpoint_info(
        &self,
        _client: &Client,
        _params: t::DataBreakpointInfoArguments,
    ) -> Result<t::DataBreakpointInfoResponse, DapError> {
        Err(DapError::Unsupported("dataBreakpointInfo".into()))
    }
    async fn locations(
        &self,
        _client: &Client,
        _params: t::LocationsArguments,
    ) -> Result<t::LocationsResponse, DapError> {
        Err(DapError::Unsupported("locations".into()))
    }

    // Remaining control/management commands
    async fn restart(
        &self,
        _client: &Client,
        _params: t::RestartArguments,
    ) -> Result<(), DapError> {
        Err(DapError::Unsupported("restart".into()))
    }
    async fn restart_frame(
        &self,
        _client: &Client,
        _params: t::RestartFrameArguments,
    ) -> Result<(), DapError> {
        Err(DapError::Unsupported("restartFrame".into()))
    }
    async fn reverse_continue(
        &self,
        _client: &Client,
        _params: t::ReverseContinueArguments,
    ) -> Result<(), DapError> {
        Err(DapError::Unsupported("reverseContinue".into()))
    }
    async fn step_back(
        &self,
        _client: &Client,
        _params: t::StepBackArguments,
    ) -> Result<(), DapError> {
        Err(DapError::Unsupported("stepBack".into()))
    }
    async fn step_in_targets(
        &self,
        _client: &Client,
        _params: t::StepInTargetsArguments,
    ) -> Result<t::StepInTargetsResponse, DapError> {
        Err(DapError::Unsupported("stepInTargets".into()))
    }
    async fn set_data_breakpoints(
        &self,
        _client: &Client,
        _params: t::SetDataBreakpointsArguments,
    ) -> Result<t::SetDataBreakpointsResponse, DapError> {
        Err(DapError::Unsupported("setDataBreakpoints".into()))
    }
    async fn terminate(
        &self,
        _client: &Client,
        _params: t::TerminateArguments,
    ) -> Result<(), DapError> {
        Err(DapError::Unsupported("terminate".into()))
    }
    async fn terminate_threads(
        &self,
        _client: &Client,
        _params: t::TerminateThreadsArguments,
    ) -> Result<(), DapError> {
        Err(DapError::Unsupported("terminateThreads".into()))
    }

    // Breakpoints
    async fn set_breakpoints(
        &self,
        _client: &Client,
        _params: t::SetBreakpointsArguments,
    ) -> Result<t::SetBreakpointsResponse, DapError> {
        Err(DapError::Unsupported("setBreakpoints".into()))
    }

    async fn set_function_breakpoints(
        &self,
        _client: &Client,
        _params: t::SetFunctionBreakpointsArguments,
    ) -> Result<t::SetFunctionBreakpointsResponse, DapError> {
        Err(DapError::Unsupported("setFunctionBreakpoints".into()))
    }

    async fn set_exception_breakpoints(
        &self,
        _client: &Client,
        _params: t::SetExceptionBreakpointsArguments,
    ) -> Result<t::SetExceptionBreakpointsResponse, DapError> {
        Err(DapError::Unsupported("setExceptionBreakpoints".into()))
    }

    async fn set_instruction_breakpoints(
        &self,
        _client: &Client,
        _params: t::SetInstructionBreakpointsArguments,
    ) -> Result<t::SetInstructionBreakpointsResponse, DapError> {
        Err(DapError::Unsupported("setInstructionBreakpoints".into()))
    }

    async fn breakpoint_locations(
        &self,
        _client: &Client,
        _params: t::BreakpointLocationsArguments,
    ) -> Result<t::BreakpointLocationsResponse, DapError> {
        Err(DapError::Unsupported("breakpointLocations".into()))
    }

    // Variable and expression updates
    async fn set_variable(
        &self,
        _client: &Client,
        _params: t::SetVariableArguments,
    ) -> Result<t::SetVariableResponse, DapError> {
        Err(DapError::Unsupported("setVariable".into()))
    }
    async fn set_expression(
        &self,
        _client: &Client,
        _params: t::SetExpressionArguments,
    ) -> Result<t::SetExpressionResponse, DapError> {
        Err(DapError::Unsupported("setExpression".into()))
    }

    // Pause and goto
    async fn pause(&self, _client: &Client, _params: t::PauseArguments) -> Result<(), DapError> {
        Err(DapError::Unsupported("pause".into()))
    }
    async fn goto(&self, _client: &Client, _params: t::GotoArguments) -> Result<(), DapError> {
        Err(DapError::Unsupported("goto".into()))
    }
    async fn goto_targets(
        &self,
        _client: &Client,
        _params: t::GotoTargetsArguments,
    ) -> Result<t::GotoTargetsResponse, DapError> {
        Err(DapError::Unsupported("gotoTargets".into()))
    }

    // Source and memory
    async fn source(
        &self,
        _client: &Client,
        _params: t::SourceArguments,
    ) -> Result<t::SourceResponse, DapError> {
        Err(DapError::Unsupported("source".into()))
    }
    async fn read_memory(
        &self,
        _client: &Client,
        _params: t::ReadMemoryArguments,
    ) -> Result<t::ReadMemoryResponse, DapError> {
        Err(DapError::Unsupported("readMemory".into()))
    }
    async fn write_memory(
        &self,
        _client: &Client,
        _params: t::WriteMemoryArguments,
    ) -> Result<t::WriteMemoryResponse, DapError> {
        Err(DapError::Unsupported("writeMemory".into()))
    }
    async fn disassemble(
        &self,
        _client: &Client,
        _params: t::DisassembleArguments,
    ) -> Result<t::DisassembleResponse, DapError> {
        Err(DapError::Unsupported("disassemble".into()))
    }
}
