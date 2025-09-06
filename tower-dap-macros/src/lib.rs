use proc_macro::TokenStream;
use quote::quote;
use syn::{parse_macro_input, DeriveInput};

#[proc_macro_derive(DapRouter)]
pub fn derive_dap_router(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let ident = input.ident;
    // Implement tower_dap::Router for the target type by mapping commands to DebugAdapter methods.
    // This mirrors the server's built-in routing using the helper macros for parsing/serialization.
    let expanded = quote! {
        #[async_trait::async_trait]
        impl tower_dap::Router for #ident {
            async fn route_request(
                &self,
                client: &tower_dap::Client,
                req: &tower_dap::RequestMessage,
            ) -> Result<Option<serde_json::Value>, tower_dap::DapError> {
                use tower_dap::{parse_args, to_json};
                use tower_dap::types as t;
                match req.command.as_str() {
                    // Lifecycle
                    "initialize" => {
                        let args: t::InitializeRequestArguments = parse_args!(req, t::InitializeRequestArguments, "initialize")?;
                        let caps = self.initialize(client, args).await?;
                        Ok(Some(serde_json::json!({ "capabilities": caps })))
                    }
                    "configurationDone" => {
                        let args: t::ConfigurationDoneArguments = parse_args!(req, t::ConfigurationDoneArguments, "configurationDone")?;
                        self.configuration_done(client, args).await?;
                        Ok(None)
                    }
                    // Launch/Attach
                    "launch" => { let args: t::LaunchRequestArguments = parse_args!(req, t::LaunchRequestArguments, "launch")?; self.launch(client, args).await?; Ok(None) }
                    "attach" => { let args: t::AttachRequestArguments = parse_args!(req, t::AttachRequestArguments, "attach")?; self.attach(client, args).await?; Ok(None) }

                    // Execution control
                    "continue" => { let args: t::ContinueArguments = parse_args!(req, t::ContinueArguments, "continue")?; let resp = self.r#continue(client, args).await?; Ok(Some(to_json!(resp))) }
                    "next" => { let args: t::NextArguments = parse_args!(req, t::NextArguments, "next")?; self.next(client, args).await?; Ok(None) }
                    "stepIn" => { let args: t::StepInArguments = parse_args!(req, t::StepInArguments, "stepIn")?; self.step_in(client, args).await?; Ok(None) }
                    "stepOut" => { let args: t::StepOutArguments = parse_args!(req, t::StepOutArguments, "stepOut")?; self.step_out(client, args).await?; Ok(None) }

                    // Threads/Stack/Scopes/Variables
                    "threads" => { let resp = self.threads(client).await?; Ok(Some(to_json!(resp))) }
                    "stackTrace" => { let args: t::StackTraceArguments = parse_args!(req, t::StackTraceArguments, "stackTrace")?; let resp = self.stack_trace(client, args).await?; Ok(Some(to_json!(resp))) }
                    "scopes" => { let args: t::ScopesArguments = parse_args!(req, t::ScopesArguments, "scopes")?; let resp = self.scopes(client, args).await?; Ok(Some(to_json!(resp))) }
                    "variables" => { let args: t::VariablesArguments = parse_args!(req, t::VariablesArguments, "variables")?; let resp = self.variables(client, args).await?; Ok(Some(to_json!(resp))) }

                    // Evaluate
                    "evaluate" => { let args: t::EvaluateArguments = parse_args!(req, t::EvaluateArguments, "evaluate")?; let resp = self.evaluate(client, args).await?; Ok(Some(to_json!(resp))) }

                    // Remaining control/management commands
                    "restart" => { let args: t::RestartArguments = parse_args!(req, t::RestartArguments, "restart")?; self.restart(client, args).await?; Ok(None) }
                    "restartFrame" => { let args: t::RestartFrameArguments = parse_args!(req, t::RestartFrameArguments, "restartFrame")?; self.restart_frame(client, args).await?; Ok(None) }
                    "reverseContinue" => { let args: t::ReverseContinueArguments = parse_args!(req, t::ReverseContinueArguments, "reverseContinue")?; self.reverse_continue(client, args).await?; Ok(None) }
                    "stepBack" => { let args: t::StepBackArguments = parse_args!(req, t::StepBackArguments, "stepBack")?; self.step_back(client, args).await?; Ok(None) }
                    "stepInTargets" => { let args: t::StepInTargetsArguments = parse_args!(req, t::StepInTargetsArguments, "stepInTargets")?; let resp = self.step_in_targets(client, args).await?; Ok(Some(to_json!(resp))) }
                    "setDataBreakpoints" => { let args: t::SetDataBreakpointsArguments = parse_args!(req, t::SetDataBreakpointsArguments, "setDataBreakpoints")?; let resp = self.set_data_breakpoints(client, args).await?; Ok(Some(to_json!(resp))) }
                    "terminate" => { let args: t::TerminateArguments = parse_args!(req, t::TerminateArguments, "terminate")?; self.terminate(client, args).await?; Ok(None) }
                    "terminateThreads" => { let args: t::TerminateThreadsArguments = parse_args!(req, t::TerminateThreadsArguments, "terminateThreads")?; self.terminate_threads(client, args).await?; Ok(None) }

                    // Symbols/introspection
                    "completions" => { let args: t::CompletionsArguments = parse_args!(req, t::CompletionsArguments, "completions")?; let resp = self.completions(client, args).await?; Ok(Some(to_json!(resp))) }
                    "modules" => { let args: t::ModulesArguments = parse_args!(req, t::ModulesArguments, "modules")?; let resp = self.modules(client, args).await?; Ok(Some(to_json!(resp))) }
                    "loadedSources" => { let args: t::LoadedSourcesArguments = parse_args!(req, t::LoadedSourcesArguments, "loadedSources")?; let resp = self.loaded_sources(client, args).await?; Ok(Some(to_json!(resp))) }
                    "exceptionInfo" => { let args: t::ExceptionInfoArguments = parse_args!(req, t::ExceptionInfoArguments, "exceptionInfo")?; let resp = self.exception_info(client, args).await?; Ok(Some(to_json!(resp))) }
                    "dataBreakpointInfo" => { let args: t::DataBreakpointInfoArguments = parse_args!(req, t::DataBreakpointInfoArguments, "dataBreakpointInfo")?; let resp = self.data_breakpoint_info(client, args).await?; Ok(Some(to_json!(resp))) }
                    "locations" => { let args: t::LocationsArguments = parse_args!(req, t::LocationsArguments, "locations")?; let resp = self.locations(client, args).await?; Ok(Some(to_json!(resp))) }

                    // Breakpoints
                    "setBreakpoints" => { let args: t::SetBreakpointsArguments = parse_args!(req, t::SetBreakpointsArguments, "setBreakpoints")?; let resp = self.set_breakpoints(client, args).await?; Ok(Some(to_json!(resp))) }
                    "setFunctionBreakpoints" => { let args: t::SetFunctionBreakpointsArguments = parse_args!(req, t::SetFunctionBreakpointsArguments, "setFunctionBreakpoints")?; let resp = self.set_function_breakpoints(client, args).await?; Ok(Some(to_json!(resp))) }
                    "setExceptionBreakpoints" => { let args: t::SetExceptionBreakpointsArguments = parse_args!(req, t::SetExceptionBreakpointsArguments, "setExceptionBreakpoints")?; let resp = self.set_exception_breakpoints(client, args).await?; Ok(Some(to_json!(resp))) }
                    "setInstructionBreakpoints" => { let args: t::SetInstructionBreakpointsArguments = parse_args!(req, t::SetInstructionBreakpointsArguments, "setInstructionBreakpoints")?; let resp = self.set_instruction_breakpoints(client, args).await?; Ok(Some(to_json!(resp))) }
                    "breakpointLocations" => { let args: t::BreakpointLocationsArguments = parse_args!(req, t::BreakpointLocationsArguments, "breakpointLocations")?; let resp = self.breakpoint_locations(client, args).await?; Ok(Some(to_json!(resp))) }

                    // Pause/Goto / Source & memory
                    "setVariable" => { let args: t::SetVariableArguments = parse_args!(req, t::SetVariableArguments, "setVariable")?; let resp = self.set_variable(client, args).await?; Ok(Some(to_json!(resp))) }
                    "setExpression" => { let args: t::SetExpressionArguments = parse_args!(req, t::SetExpressionArguments, "setExpression")?; let resp = self.set_expression(client, args).await?; Ok(Some(to_json!(resp))) }
                    "pause" => { let args: t::PauseArguments = parse_args!(req, t::PauseArguments, "pause")?; self.pause(client, args).await?; Ok(None) }
                    "goto" => { let args: t::GotoArguments = parse_args!(req, t::GotoArguments, "goto")?; self.goto(client, args).await?; Ok(None) }
                    "gotoTargets" => { let args: t::GotoTargetsArguments = parse_args!(req, t::GotoTargetsArguments, "gotoTargets")?; let resp = self.goto_targets(client, args).await?; Ok(Some(to_json!(resp))) }
                    "source" => { let args: t::SourceArguments = parse_args!(req, t::SourceArguments, "source")?; let resp = self.source(client, args).await?; Ok(Some(to_json!(resp))) }
                    "readMemory" => { let args: t::ReadMemoryArguments = parse_args!(req, t::ReadMemoryArguments, "readMemory")?; let resp = self.read_memory(client, args).await?; Ok(Some(to_json!(resp))) }
                    "writeMemory" => { let args: t::WriteMemoryArguments = parse_args!(req, t::WriteMemoryArguments, "writeMemory")?; let resp = self.write_memory(client, args).await?; Ok(Some(to_json!(resp))) }
                    "disassemble" => { let args: t::DisassembleArguments = parse_args!(req, t::DisassembleArguments, "disassemble")?; let resp = self.disassemble(client, args).await?; Ok(Some(to_json!(resp))) }

                    other => Err(tower_dap::DapError::Unsupported(other.to_string())),
                }
            }
        }
    };
    TokenStream::from(expanded)
}

