use crate::adapter::DebugAdapter;
use crate::client::Client;
use crate::envelope::{Message, ResponseMessage};
use crate::error::DapError;
use crate::transport::{stdio_connection, Connection};
#[cfg(feature = "ws")]
use crate::transport_ws::ws;
use crate::types as t;
use crate::RequestMessage;
use serde_json::json;
use std::io;
use std::sync::{
    atomic::{AtomicBool, AtomicI64, Ordering},
    Arc,
};
#[cfg(feature = "metrics")]
use std::time::Instant;
use tokio::sync::mpsc;
use tracing::{debug, instrument, warn};

pub struct Server {
    // For now we only support stdio; future: tcp/ws.
    cfg: ServerConfig,
}

#[derive(Clone, Copy)]
pub struct ServerConfig {
    pub outbound_capacity: usize,
    pub max_header_bytes: usize,
    pub max_body_bytes: usize,
    pub request_timeout_ms: Option<u64>,
    pub max_in_flight: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            outbound_capacity: 256,
            max_header_bytes: 32 * 1024,
            max_body_bytes: 16 * 1024 * 1024,
            request_timeout_ms: None,
            max_in_flight: 64,
        }
    }
}

impl Server {
    pub fn new() -> Self {
        Self {
            cfg: ServerConfig::default(),
        }
    }

    pub fn builder() -> ServerBuilder {
        ServerBuilder {
            cfg: ServerConfig::default(),
        }
    }

    /// Serve a single stdio session. Blocks until EOF or fatal error.
    #[instrument(name = "dap_server_stdio", skip_all)]
    pub async fn serve<A: DebugAdapter>(self, adapter: A) -> io::Result<()> {
        let conn = stdio_connection().await;
        self.serve_with_connection(conn, adapter).await
    }

    /// Serve a single TCP session by binding and accepting one connection.
    #[instrument(name = "dap_server_tcp_once", skip_all, fields(addr = %addr))]
    pub async fn serve_tcp_once<A: DebugAdapter>(
        self,
        addr: std::net::SocketAddr,
        adapter: A,
    ) -> io::Result<()> {
        let listener = tokio::net::TcpListener::bind(addr).await?;
        let (stream, peer) = listener.accept().await?;
        debug!(?peer, "accepted tcp client");
        let conn = crate::transport::tcp_connection(stream);
        self.serve_with_connection(conn, adapter).await
    }

    /// Accept loop for multiple TCP clients. Each client gets its own session.
    /// The `factory` creates a fresh adapter instance per connection.
    #[instrument(name = "dap_server_tcp", skip_all, fields(addr = %addr))]
    pub async fn serve_tcp<F, A>(self, addr: std::net::SocketAddr, factory: F) -> io::Result<()>
    where
        F: Fn() -> A + Send + Sync + 'static,
        A: DebugAdapter,
    {
        let listener = tokio::net::TcpListener::bind(addr).await?;
        let server = Arc::new(self);
        loop {
            let (stream, peer) = listener.accept().await?;
            let conn = crate::transport::tcp_connection(stream);
            let server = server.clone();
            let adapter = factory();
            tracing::info!(?peer, "accepted tcp client");
            tokio::spawn(async move {
                let _ = server.serve_with_connection(conn, adapter).await;
            });
        }
    }

    #[instrument(name = "dap_server", skip_all, fields(max_in_flight = self.cfg.max_in_flight))]
    pub async fn serve_with_connection<A, R, W>(
        &self,
        conn: Connection<R, W>,
        adapter: A,
    ) -> io::Result<()>
    where
        A: DebugAdapter,
        R: tokio::io::AsyncRead + Unpin + Send + 'static,
        W: tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        // Helper: route a single request to the appropriate typed handler
        async fn route_request(
            adapter: &dyn DebugAdapter,
            client: &Client,
            req: &RequestMessage,
        ) -> Result<Option<serde_json::Value>, DapError> {
            use crate::{parse_args, to_json};
            match req.command.as_str() {
                // Lifecycle (disconnect handled inline by caller)
                "initialize" => {
                    let args: t::InitializeRequestArguments =
                        parse_args!(req, t::InitializeRequestArguments, "initialize")?;
                    let caps = adapter.initialize(client, args).await?;
                    Ok(Some(json!({ "capabilities": caps })))
                }
                "configurationDone" => {
                    let args: t::ConfigurationDoneArguments =
                        parse_args!(req, t::ConfigurationDoneArguments, "configurationDone")?;
                    adapter.configuration_done(client, args).await?;
                    Ok(None)
                }
                // Launch/Attach
                "launch" => {
                    let args: t::LaunchRequestArguments =
                        parse_args!(req, t::LaunchRequestArguments, "launch")?;
                    adapter.launch(client, args).await?;
                    Ok(None)
                }
                "attach" => {
                    let args: t::AttachRequestArguments =
                        parse_args!(req, t::AttachRequestArguments, "attach")?;
                    adapter.attach(client, args).await?;
                    Ok(None)
                }
                // Execution control
                "continue" => {
                    let args: t::ContinueArguments =
                        parse_args!(req, t::ContinueArguments, "continue")?;
                    let resp = adapter.r#continue(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                "next" => {
                    let args: t::NextArguments = parse_args!(req, t::NextArguments, "next")?;
                    adapter.next(client, args).await?;
                    Ok(None)
                }
                "stepIn" => {
                    let args: t::StepInArguments = parse_args!(req, t::StepInArguments, "stepIn")?;
                    adapter.step_in(client, args).await?;
                    Ok(None)
                }
                "stepOut" => {
                    let args: t::StepOutArguments =
                        parse_args!(req, t::StepOutArguments, "stepOut")?;
                    adapter.step_out(client, args).await?;
                    Ok(None)
                }
                // Threads/Stack/Scopes/Variables
                "threads" => {
                    let resp = adapter.threads(client).await?;
                    Ok(Some(serde_json::to_value(resp).unwrap()))
                }
                "stackTrace" => {
                    let args: t::StackTraceArguments =
                        parse_args!(req, t::StackTraceArguments, "stackTrace")?;
                    let resp = adapter.stack_trace(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                "scopes" => {
                    let args: t::ScopesArguments = parse_args!(req, t::ScopesArguments, "scopes")?;
                    let resp = adapter.scopes(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                "variables" => {
                    let args: t::VariablesArguments =
                        parse_args!(req, t::VariablesArguments, "variables")?;
                    let resp = adapter.variables(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                // Evaluate
                "evaluate" => {
                    let args: t::EvaluateArguments =
                        parse_args!(req, t::EvaluateArguments, "evaluate")?;
                    let resp = adapter.evaluate(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                // Control
                "restart" => {
                    let args: t::RestartArguments =
                        parse_args!(req, t::RestartArguments, "restart")?;
                    adapter.restart(client, args).await?;
                    Ok(None)
                }
                "restartFrame" => {
                    let args: t::RestartFrameArguments =
                        parse_args!(req, t::RestartFrameArguments, "restartFrame")?;
                    adapter.restart_frame(client, args).await?;
                    Ok(None)
                }
                "reverseContinue" => {
                    let args: t::ReverseContinueArguments =
                        parse_args!(req, t::ReverseContinueArguments, "reverseContinue")?;
                    adapter.reverse_continue(client, args).await?;
                    Ok(None)
                }
                "stepBack" => {
                    let args: t::StepBackArguments =
                        parse_args!(req, t::StepBackArguments, "stepBack")?;
                    adapter.step_back(client, args).await?;
                    Ok(None)
                }
                "stepInTargets" => {
                    let args: t::StepInTargetsArguments =
                        parse_args!(req, t::StepInTargetsArguments, "stepInTargets")?;
                    let resp = adapter.step_in_targets(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                "setDataBreakpoints" => {
                    let args: t::SetDataBreakpointsArguments =
                        parse_args!(req, t::SetDataBreakpointsArguments, "setDataBreakpoints")?;
                    let resp = adapter.set_data_breakpoints(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                "terminate" => {
                    let args: t::TerminateArguments =
                        parse_args!(req, t::TerminateArguments, "terminate")?;
                    adapter.terminate(client, args).await?;
                    Ok(None)
                }
                "terminateThreads" => {
                    let args: t::TerminateThreadsArguments =
                        parse_args!(req, t::TerminateThreadsArguments, "terminateThreads")?;
                    adapter.terminate_threads(client, args).await?;
                    Ok(None)
                }
                // Symbols/introspection
                "completions" => {
                    let args: t::CompletionsArguments =
                        parse_args!(req, t::CompletionsArguments, "completions")?;
                    let resp = adapter.completions(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                "modules" => {
                    let args: t::ModulesArguments =
                        parse_args!(req, t::ModulesArguments, "modules")?;
                    let resp = adapter.modules(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                "loadedSources" => {
                    let args: t::LoadedSourcesArguments =
                        parse_args!(req, t::LoadedSourcesArguments, "loadedSources")?;
                    let resp = adapter.loaded_sources(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                "exceptionInfo" => {
                    let args: t::ExceptionInfoArguments =
                        parse_args!(req, t::ExceptionInfoArguments, "exceptionInfo")?;
                    let resp = adapter.exception_info(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                "dataBreakpointInfo" => {
                    let args: t::DataBreakpointInfoArguments =
                        parse_args!(req, t::DataBreakpointInfoArguments, "dataBreakpointInfo")?;
                    let resp = adapter.data_breakpoint_info(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                "locations" => {
                    let args: t::LocationsArguments =
                        parse_args!(req, t::LocationsArguments, "locations")?;
                    let resp = adapter.locations(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                // Breakpoints
                "setBreakpoints" => {
                    let args: t::SetBreakpointsArguments =
                        parse_args!(req, t::SetBreakpointsArguments, "setBreakpoints")?;
                    let resp = adapter.set_breakpoints(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                "setFunctionBreakpoints" => {
                    let args: t::SetFunctionBreakpointsArguments = parse_args!(
                        req,
                        t::SetFunctionBreakpointsArguments,
                        "setFunctionBreakpoints"
                    )?;
                    let resp = adapter.set_function_breakpoints(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                "setExceptionBreakpoints" => {
                    let args: t::SetExceptionBreakpointsArguments = parse_args!(
                        req,
                        t::SetExceptionBreakpointsArguments,
                        "setExceptionBreakpoints"
                    )?;
                    let resp = adapter.set_exception_breakpoints(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                "setInstructionBreakpoints" => {
                    let args: t::SetInstructionBreakpointsArguments = parse_args!(
                        req,
                        t::SetInstructionBreakpointsArguments,
                        "setInstructionBreakpoints"
                    )?;
                    let resp = adapter.set_instruction_breakpoints(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                "breakpointLocations" => {
                    let args: t::BreakpointLocationsArguments =
                        parse_args!(req, t::BreakpointLocationsArguments, "breakpointLocations")?;
                    let resp = adapter.breakpoint_locations(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                // Variable/expression updates
                "setVariable" => {
                    let args: t::SetVariableArguments =
                        parse_args!(req, t::SetVariableArguments, "setVariable")?;
                    let resp = adapter.set_variable(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                "setExpression" => {
                    let args: t::SetExpressionArguments =
                        parse_args!(req, t::SetExpressionArguments, "setExpression")?;
                    let resp = adapter.set_expression(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                // Pause/Goto
                "pause" => {
                    let args: t::PauseArguments = parse_args!(req, t::PauseArguments, "pause")?;
                    adapter.pause(client, args).await?;
                    Ok(None)
                }
                "goto" => {
                    let args: t::GotoArguments = parse_args!(req, t::GotoArguments, "goto")?;
                    adapter.goto(client, args).await?;
                    Ok(None)
                }
                "gotoTargets" => {
                    let args: t::GotoTargetsArguments =
                        parse_args!(req, t::GotoTargetsArguments, "gotoTargets")?;
                    let resp = adapter.goto_targets(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                // Source and memory
                "source" => {
                    let args: t::SourceArguments = parse_args!(req, t::SourceArguments, "source")?;
                    let resp = adapter.source(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                "readMemory" => {
                    let args: t::ReadMemoryArguments =
                        parse_args!(req, t::ReadMemoryArguments, "readMemory")?;
                    let resp = adapter.read_memory(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                "writeMemory" => {
                    let args: t::WriteMemoryArguments =
                        parse_args!(req, t::WriteMemoryArguments, "writeMemory")?;
                    let resp = adapter.write_memory(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                "disassemble" => {
                    let args: t::DisassembleArguments =
                        parse_args!(req, t::DisassembleArguments, "disassemble")?;
                    let resp = adapter.disassemble(client, args).await?;
                    Ok(Some(to_json!(resp)))
                }
                other => Err(DapError::Unsupported(other.to_string())),
            }
        }

        let (mut reader, mut writer) = {
            let (r, w) = conn.into_boxed().split_boxed();
            let r = r.with_limits(self.cfg.max_header_bytes, self.cfg.max_body_bytes);
            (r, w)
        };
        let adapter = Arc::new(adapter);
        let (tx, mut rx) = mpsc::channel::<Message>(self.cfg.outbound_capacity);
        let seq = Arc::new(AtomicI64::new(1));
        let pending: Arc<
            tokio::sync::Mutex<
                std::collections::HashMap<i64, tokio::sync::oneshot::Sender<ResponseMessage>>,
            >,
        > = Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new()));
        let client = Client::new_with_pending(tx.clone(), seq.clone(), pending.clone());

        // Writer task
        tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                let _ = writer.write(&msg).await; // ignore write errors; reader loop will exit on EOF
            }
        });

        // In-flight concurrency limiter and tracking (for cancellation)
        let sem = Arc::new(tokio::sync::Semaphore::new(self.cfg.max_in_flight));
        let inflight: Arc<
            tokio::sync::Mutex<
                std::collections::HashMap<
                    i64,
                    (
                        tokio::task::JoinHandle<()>,
                        Arc<AtomicBool>,
                        String,
                        tokio_util::sync::CancellationToken,
                    ),
                >,
            >,
        > = Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new()));

        loop {
            let msg_opt = reader.read().await?;
            let Some(msg) = msg_opt else { break };
            match msg {
                Message::Request(req) => {
                    let span = tracing::info_span!(
                        "dap.request",
                        command = %req.command,
                        seq = req.seq,
                        status = tracing::field::Empty
                    );
                    let _enter = span.enter();
                    debug!(command = %req.command, seq = req.seq, "request received");
                    #[cfg(feature = "metrics")]
                    {
                        metrics::counter!("tower_dap_incoming_requests_total", 1, "command" => req.command.clone());
                    }
                    #[cfg(feature = "metrics")]
                    let started = Instant::now();
                    let cmd = req.command.as_str();
                    if cmd == "cancel" {
                        let parse = |v: Option<serde_json::Value>| -> serde_json::Value {
                            v.unwrap_or(serde_json::Value::Null)
                        };
                        let args_v = parse(req.arguments.clone());
                        match serde_json::from_value::<t::CancelArguments>(args_v) {
                            Ok(args) => {
                                if let Some(request_id) = args.request_id.map(|x| x as i64) {
                                    if let Some((handle, responded, orig_cmd, token)) =
                                        inflight.lock().await.remove(&request_id)
                                    {
                                        if !responded.swap(true, Ordering::SeqCst) {
                                            let seqn = seq.fetch_add(1, Ordering::SeqCst);
                                            let resp = ResponseMessage::err(
                                                seqn,
                                                request_id,
                                                orig_cmd,
                                                "cancelled",
                                            );
                                            tx.send(Message::Response(resp)).await.map_err(
                                                |_| {
                                                    io::Error::new(
                                                        io::ErrorKind::BrokenPipe,
                                                        "writer closed",
                                                    )
                                                },
                                            )?;
                                        }
                                        token.cancel();
                                        handle.abort();
                                    }
                                }
                                let seqn = seq.fetch_add(1, Ordering::SeqCst);
                                let resp =
                                    ResponseMessage::ok(seqn, req.seq, req.command.clone(), None);
                                tx.send(Message::Response(resp)).await.map_err(|_| {
                                    io::Error::new(io::ErrorKind::BrokenPipe, "writer closed")
                                })?;
                                #[cfg(feature = "metrics")]
                                {
                                    let dur = started.elapsed().as_secs_f64();
                                    metrics::histogram!("tower_dap_request_duration_seconds", dur, "command" => req.command.clone(), "status" => "cancel");
                                    metrics::counter!("tower_dap_requests_completed_total", 1u64, "command" => req.command.clone(), "status" => "cancel");
                                }
                                span.record("status", tracing::field::display("cancel"));
                                continue;
                            }
                            Err(e) => {
                                let seqn = seq.fetch_add(1, Ordering::SeqCst);
                                let resp = ResponseMessage::err(
                                    seqn,
                                    req.seq,
                                    req.command.clone(),
                                    format!("invalid cancel args: {}", e),
                                );
                                tx.send(Message::Response(resp)).await.map_err(|_| {
                                    io::Error::new(io::ErrorKind::BrokenPipe, "writer closed")
                                })?;
                                #[cfg(feature = "metrics")]
                                {
                                    let dur = started.elapsed().as_secs_f64();
                                    metrics::histogram!("tower_dap_request_duration_seconds", dur, "command" => req.command.clone(), "status" => "invalid_cancel");
                                    metrics::counter!("tower_dap_requests_completed_total", 1u64, "command" => req.command.clone(), "status" => "invalid_cancel");
                                }
                                span.record("status", tracing::field::display("invalid_cancel"));
                                continue;
                            }
                        }
                    }
                    if cmd == "disconnect" {
                        let parse = |v: Option<serde_json::Value>| -> serde_json::Value {
                            v.unwrap_or(serde_json::Value::Null)
                        };
                        let args_v = parse(req.arguments.clone());
                        match serde_json::from_value::<t::DisconnectArguments>(args_v) {
                            Ok(args) => {
                                // Call adapter.disconnect before acknowledging, so adapter can cleanup.
                                if let Err(err) = adapter.disconnect(&client, args).await {
                                    let seqn = seq.fetch_add(1, Ordering::SeqCst);
                                    let resp = ResponseMessage::err(
                                        seqn,
                                        req.seq,
                                        req.command.clone(),
                                        err.message(),
                                    );
                                    tx.send(Message::Response(resp)).await.map_err(|_| {
                                        io::Error::new(io::ErrorKind::BrokenPipe, "writer closed")
                                    })?;
                                    span.record("status", tracing::field::display("error"));
                                    continue;
                                }
                                // Acknowledge disconnect and break the loop.
                                let seqn = seq.fetch_add(1, Ordering::SeqCst);
                                let resp =
                                    ResponseMessage::ok(seqn, req.seq, req.command.clone(), None);
                                tx.send(Message::Response(resp)).await.map_err(|_| {
                                    io::Error::new(io::ErrorKind::BrokenPipe, "writer closed")
                                })?;
                                span.record("status", tracing::field::display("ok"));
                                break;
                            }
                            Err(e) => {
                                let seqn = seq.fetch_add(1, Ordering::SeqCst);
                                let resp = ResponseMessage::err(
                                    seqn,
                                    req.seq,
                                    req.command.clone(),
                                    format!("invalid disconnect args: {}", e),
                                );
                                tx.send(Message::Response(resp)).await.map_err(|_| {
                                    io::Error::new(io::ErrorKind::BrokenPipe, "writer closed")
                                })?;
                                span.record("status", tracing::field::display("error"));
                                continue;
                            }
                        }
                    }
                    // Spawn per-request task
                    let span_clone = span.clone();
                    let adapter_task = adapter.clone();
                    let client_task = client.clone();
                    let tx_task = tx.clone();
                    let seq_task = seq.clone();
                    let sem_task = sem.clone();
                    let inflight_task = inflight.clone();
                    let req_task = req.clone();
                    let token = tokio_util::sync::CancellationToken::new();
                    let ctx = crate::ctx::RequestCtx {
                        token: token.clone(),
                        seq: req.seq,
                        command: req.command.clone(),
                        started: std::time::Instant::now(),
                    };
                    let responded_flag = Arc::new(AtomicBool::new(false));
                    let responded_task = responded_flag.clone();
                    #[cfg(feature = "metrics")]
                    let started = Instant::now();
                    let timeout_ms = self.cfg.request_timeout_ms;
                    let handle = tokio::spawn(async move {
                        let _enter = span_clone.enter();
                        let _permit = sem_task.acquire_owned().await.unwrap();
                        let fut = route_request(adapter_task.as_ref(), &client_task, &req_task);
                        let fut = crate::ctx::scope(ctx, fut);
                        let result = if let Some(ms) = timeout_ms {
                            match tokio::time::timeout(std::time::Duration::from_millis(ms), fut)
                                .await
                            {
                                Ok(r) => r,
                                Err(_) => Err(DapError::Internal("request timed out".into())),
                            }
                        } else {
                            fut.await
                        };
                        match result {
                            Ok(body) => {
                                // Mark responded to avoid late-cancel races
                                responded_task.store(true, Ordering::SeqCst);
                                let seqn = seq_task.fetch_add(1, Ordering::SeqCst);
                                let resp = ResponseMessage::ok(
                                    seqn,
                                    req_task.seq,
                                    req_task.command.clone(),
                                    body,
                                );
                                let _ = tx_task.send(Message::Response(resp)).await;
                                if req_task.command == "initialize" {
                                    let _ = client_task.initialized().await;
                                    if let Err(err) =
                                        adapter_task.as_ref().on_initialized(&client_task).await
                                    {
                                        let _ = client_task
                                            .output(
                                                Some("stderr"),
                                                format!("on_initialized error: {}", err),
                                            )
                                            .await;
                                    }
                                }
                                span_clone.record("status", tracing::field::display("ok"));
                            }
                            Err(err) => {
                                responded_task.store(true, Ordering::SeqCst);
                                warn!(command = %req_task.command, seq = req_task.seq, error = %err, "request failed");
                                let seqn = seq_task.fetch_add(1, Ordering::SeqCst);
                                let resp = if let Some(body) = err.code_body() {
                                    ResponseMessage::err_with_body(
                                        seqn,
                                        req_task.seq,
                                        req_task.command.clone(),
                                        err.message(),
                                        Some(body),
                                    )
                                } else {
                                    ResponseMessage::err(
                                        seqn,
                                        req_task.seq,
                                        req_task.command.clone(),
                                        err.message(),
                                    )
                                };
                                let _ = tx_task.send(Message::Response(resp)).await;
                                span_clone.record("status", tracing::field::display("error"));
                            }
                        }
                        inflight_task.lock().await.remove(&req_task.seq);
                        #[cfg(feature = "metrics")]
                        {
                            let dur = started.elapsed().as_secs_f64();
                            metrics::histogram!("tower_dap_request_duration_seconds", dur, "command" => req_task.command.clone());
                        }
                    });
                    inflight.lock().await.insert(
                        req.seq,
                        (handle, responded_flag, req.command.clone(), token),
                    );
                    continue;
                }
                Message::Response(resp) => {
                    #[cfg(feature = "metrics")]
                    {
                        metrics::counter!("tower_dap_incoming_messages_total", 1u64, "kind" => "response");
                    }
                    if let Some(tx_resp) = pending.lock().await.remove(&resp.request_seq) {
                        let _ = tx_resp.send(resp);
                    } else {
                        let _ = client
                            .output(Some("console"), "ignored unexpected response from client\n")
                            .await;
                    }
                }
                Message::Event(ev) => {
                    #[cfg(feature = "metrics")]
                    {
                        metrics::counter!("tower_dap_incoming_messages_total", 1u64, "kind" => "event", "event" => ev.event.clone());
                    }
                    // Clients can send `cancel` as a request, not as an event. Ignore others.
                    let _ = client
                        .output(
                            Some("console"),
                            format!("ignored unexpected client event: {}\n", ev.event),
                        )
                        .await;
                }
            }
        }

        Ok(())
    }
}

impl Server {
    /// Serve a stdio session using a derived router implementation.
    #[instrument(name = "dap_server_stdio", skip_all)]
    pub async fn serve_routed<A: DebugAdapter + crate::router::Router>(
        self,
        adapter: A,
    ) -> io::Result<()> {
        let conn = stdio_connection().await;
        self.serve_with_connection_routed(conn, adapter).await
    }

    /// Serve with a provided connection, using the `Router` trait for dispatch.
    #[instrument(name = "dap_server", skip_all, fields(max_in_flight = self.cfg.max_in_flight))]
    pub async fn serve_with_connection_routed<A, R, W>(
        &self,
        conn: Connection<R, W>,
        adapter: A,
    ) -> io::Result<()>
    where
        A: DebugAdapter + crate::router::Router,
        R: tokio::io::AsyncRead + Unpin + Send + 'static,
        W: tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let (mut reader, mut writer) = {
            let (r, w) = conn.into_boxed().split_boxed();
            let r = r.with_limits(self.cfg.max_header_bytes, self.cfg.max_body_bytes);
            (r, w)
        };
        let adapter = Arc::new(adapter);
        let (tx, mut rx) = mpsc::channel::<Message>(self.cfg.outbound_capacity);
        let seq = Arc::new(AtomicI64::new(1));
        let pending: Arc<
            tokio::sync::Mutex<
                std::collections::HashMap<i64, tokio::sync::oneshot::Sender<ResponseMessage>>,
            >,
        > = Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new()));
        let client = Client::new_with_pending(tx.clone(), seq.clone(), pending.clone());

        // Writer task
        tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                let _ = writer.write(&msg).await;
            }
        });

        // In-flight
        let sem = Arc::new(tokio::sync::Semaphore::new(self.cfg.max_in_flight));
        let inflight: Arc<
            tokio::sync::Mutex<
                std::collections::HashMap<
                    i64,
                    (
                        tokio::task::JoinHandle<()>,
                        Arc<AtomicBool>,
                        String,
                        tokio_util::sync::CancellationToken,
                    ),
                >,
            >,
        > = Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new()));

        loop {
            let msg_opt = reader.read().await?;
            let Some(msg) = msg_opt else { break };
            match msg {
                Message::Request(req) => {
                    let span = tracing::info_span!(
                        "dap.request",
                        command = %req.command,
                        seq = req.seq,
                        status = tracing::field::Empty
                    );
                    let _enter = span.enter();
                    debug!(command = %req.command, seq = req.seq, "request received");
                    #[cfg(feature = "metrics")]
                    {
                        metrics::counter!("tower_dap_incoming_requests_total", 1, "command" => req.command.clone());
                    }
                    #[cfg(feature = "metrics")]
                    let started = Instant::now();
                    let cmd = req.command.as_str();
                    if cmd == "cancel" {
                        let parse = |v: Option<serde_json::Value>| -> serde_json::Value {
                            v.unwrap_or(serde_json::Value::Null)
                        };
                        let args_v = parse(req.arguments.clone());
                        match serde_json::from_value::<t::CancelArguments>(args_v) {
                            Ok(args) => {
                                if let Some(request_id) = args.request_id.map(|x| x as i64) {
                                    if let Some((handle, responded, orig_cmd, token)) =
                                        inflight.lock().await.remove(&request_id)
                                    {
                                        if !responded.swap(true, Ordering::SeqCst) {
                                            let seqn = seq.fetch_add(1, Ordering::SeqCst);
                                            let resp = ResponseMessage::err(
                                                seqn,
                                                request_id,
                                                orig_cmd,
                                                "cancelled",
                                            );
                                            tx.send(Message::Response(resp)).await.map_err(
                                                |_| {
                                                    io::Error::new(
                                                        io::ErrorKind::BrokenPipe,
                                                        "writer closed",
                                                    )
                                                },
                                            )?;
                                        }
                                        token.cancel();
                                        handle.abort();
                                    }
                                }
                                let seqn = seq.fetch_add(1, Ordering::SeqCst);
                                let resp =
                                    ResponseMessage::ok(seqn, req.seq, req.command.clone(), None);
                                tx.send(Message::Response(resp)).await.map_err(|_| {
                                    io::Error::new(io::ErrorKind::BrokenPipe, "writer closed")
                                })?;
                                #[cfg(feature = "metrics")]
                                {
                                    let dur = started.elapsed().as_secs_f64();
                                    metrics::histogram!("tower_dap_request_duration_seconds", dur, "command" => req.command.clone(), "status" => "cancel");
                                    metrics::counter!("tower_dap_requests_completed_total", 1u64, "command" => req.command.clone(), "status" => "cancel");
                                }
                                span.record("status", tracing::field::display("cancel"));
                                continue;
                            }
                            Err(e) => {
                                let seqn = seq.fetch_add(1, Ordering::SeqCst);
                                let resp = ResponseMessage::err(
                                    seqn,
                                    req.seq,
                                    req.command.clone(),
                                    format!("invalid cancel args: {}", e),
                                );
                                tx.send(Message::Response(resp)).await.map_err(|_| {
                                    io::Error::new(io::ErrorKind::BrokenPipe, "writer closed")
                                })?;
                                #[cfg(feature = "metrics")]
                                {
                                    let dur = started.elapsed().as_secs_f64();
                                    metrics::histogram!("tower_dap_request_duration_seconds", dur, "command" => req.command.clone(), "status" => "invalid_cancel");
                                    metrics::counter!("tower_dap_requests_completed_total", 1u64, "command" => req.command.clone(), "status" => "invalid_cancel");
                                }
                                span.record("status", tracing::field::display("invalid_cancel"));
                                continue;
                            }
                        }
                    }
                    if cmd == "disconnect" {
                        let parse = |v: Option<serde_json::Value>| -> serde_json::Value {
                            v.unwrap_or(serde_json::Value::Null)
                        };
                        let args_v = parse(req.arguments.clone());
                        match serde_json::from_value::<t::DisconnectArguments>(args_v) {
                            Ok(args) => {
                                if let Err(err) = adapter.disconnect(&client, args).await {
                                    let seqn = seq.fetch_add(1, Ordering::SeqCst);
                                    let resp = ResponseMessage::err(
                                        seqn,
                                        req.seq,
                                        req.command.clone(),
                                        err.message(),
                                    );
                                    tx.send(Message::Response(resp)).await.map_err(|_| {
                                        io::Error::new(io::ErrorKind::BrokenPipe, "writer closed")
                                    })?;
                                    span.record("status", tracing::field::display("error"));
                                    continue;
                                }
                                let seqn = seq.fetch_add(1, Ordering::SeqCst);
                                let resp =
                                    ResponseMessage::ok(seqn, req.seq, req.command.clone(), None);
                                tx.send(Message::Response(resp)).await.map_err(|_| {
                                    io::Error::new(io::ErrorKind::BrokenPipe, "writer closed")
                                })?;
                                span.record("status", tracing::field::display("ok"));
                                break;
                            }
                            Err(e) => {
                                let seqn = seq.fetch_add(1, Ordering::SeqCst);
                                let resp = ResponseMessage::err(
                                    seqn,
                                    req.seq,
                                    req.command.clone(),
                                    format!("invalid disconnect args: {}", e),
                                );
                                tx.send(Message::Response(resp)).await.map_err(|_| {
                                    io::Error::new(io::ErrorKind::BrokenPipe, "writer closed")
                                })?;
                                span.record("status", tracing::field::display("error"));
                                continue;
                            }
                        }
                    }
                    // Spawn per-request task (using Router)
                    let span_clone = span.clone();
                    let adapter_task = adapter.clone();
                    let client_task = client.clone();
                    let tx_task = tx.clone();
                    let seq_task = seq.clone();
                    let sem_task = sem.clone();
                    let inflight_task = inflight.clone();
                    let req_task = req.clone();
                    let token = tokio_util::sync::CancellationToken::new();
                    let ctx = crate::ctx::RequestCtx {
                        token: token.clone(),
                        seq: req.seq,
                        command: req.command.clone(),
                        started: std::time::Instant::now(),
                    };
                    let responded_flag = Arc::new(AtomicBool::new(false));
                    let responded_task = responded_flag.clone();
                    let timeout_ms = self.cfg.request_timeout_ms;
                    #[cfg(feature = "metrics")]
                    let started = Instant::now();
                    let handle = tokio::spawn(async move {
                        let _enter = span_clone.enter();
                        let _permit = sem_task.acquire_owned().await.unwrap();
                        let fut = adapter_task.route_request(&client_task, &req_task);
                        let fut = crate::ctx::scope(ctx, fut);
                        let result = if let Some(ms) = timeout_ms {
                            match tokio::time::timeout(std::time::Duration::from_millis(ms), fut)
                                .await
                            {
                                Ok(r) => r,
                                Err(_) => Err(DapError::Internal("request timed out".into())),
                            }
                        } else {
                            fut.await
                        };
                        match result {
                            Ok(body) => {
                                responded_task.store(true, Ordering::SeqCst);
                                let seqn = seq_task.fetch_add(1, Ordering::SeqCst);
                                let resp = ResponseMessage::ok(
                                    seqn,
                                    req_task.seq,
                                    req_task.command.clone(),
                                    body,
                                );
                                let _ = tx_task.send(Message::Response(resp)).await;
                                if req_task.command == "initialize" {
                                    let _ = client_task.initialized().await;
                                    if let Err(err) =
                                        adapter_task.on_initialized(&client_task).await
                                    {
                                        let _ = client_task
                                            .output(
                                                Some("stderr"),
                                                format!("on_initialized error: {}", err),
                                            )
                                            .await;
                                    }
                                }
                                span_clone.record("status", tracing::field::display("ok"));
                            }
                            Err(err) => {
                                responded_task.store(true, Ordering::SeqCst);
                                warn!(command = %req_task.command, seq = req_task.seq, error = %err, "request failed");
                                let seqn = seq_task.fetch_add(1, Ordering::SeqCst);
                                let resp = if let Some(body) = err.code_body() {
                                    ResponseMessage::err_with_body(
                                        seqn,
                                        req_task.seq,
                                        req_task.command.clone(),
                                        err.message(),
                                        Some(body),
                                    )
                                } else {
                                    ResponseMessage::err(
                                        seqn,
                                        req_task.seq,
                                        req_task.command.clone(),
                                        err.message(),
                                    )
                                };
                                let _ = tx_task.send(Message::Response(resp)).await;
                                span_clone.record("status", tracing::field::display("error"));
                            }
                        }
                        inflight_task.lock().await.remove(&req_task.seq);
                        #[cfg(feature = "metrics")]
                        {
                            let dur = started.elapsed().as_secs_f64();
                            metrics::histogram!("tower_dap_request_duration_seconds", dur, "command" => req_task.command.clone());
                        }
                    });
                    inflight.lock().await.insert(
                        req.seq,
                        (handle, responded_flag, req.command.clone(), token),
                    );
                    continue;
                }
                Message::Response(resp) => {
                    #[cfg(feature = "metrics")]
                    {
                        metrics::counter!("tower_dap_incoming_messages_total", 1u64, "kind" => "response");
                    }
                    if let Some(tx_resp) = pending.lock().await.remove(&resp.request_seq) {
                        let _ = tx_resp.send(resp);
                    } else {
                        let _ = client
                            .output(Some("console"), "ignored unexpected response from client\n")
                            .await;
                    }
                }
                Message::Event(ev) => {
                    #[cfg(feature = "metrics")]
                    {
                        metrics::counter!("tower_dap_incoming_messages_total", 1u64, "kind" => "event", "event" => ev.event.clone());
                    }
                    let _ = client
                        .output(
                            Some("console"),
                            format!("ignored unexpected client event: {}\n", ev.event),
                        )
                        .await;
                }
            }
        }
        Ok(())
    }
}

#[cfg(feature = "ws")]
impl Server {
    /// Serve over a WebSocket reader/writer pair that uses JSON-per-frame (no Content-Length).
    pub async fn serve_with_websocket_routed<A, S>(
        &self,
        ws: tokio_tungstenite::WebSocketStream<S>,
        adapter: A,
    ) -> io::Result<()>
    where
        A: DebugAdapter + crate::router::Router,
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let (mut writer_ws, mut reader_ws) = ws::split(ws);
        let adapter = Arc::new(adapter);
        let (tx, mut rx) = mpsc::channel::<Message>(self.cfg.outbound_capacity);
        let seq = Arc::new(AtomicI64::new(1));
        let pending: Arc<
            tokio::sync::Mutex<
                std::collections::HashMap<i64, tokio::sync::oneshot::Sender<ResponseMessage>>,
            >,
        > = Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new()));
        let client = Client::new_with_pending(tx.clone(), seq.clone(), pending.clone());

        // Writer task
        tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                let _ = writer_ws.write(&msg).await;
            }
        });

        // In-flight
        let sem = Arc::new(tokio::sync::Semaphore::new(self.cfg.max_in_flight));
        let inflight: Arc<
            tokio::sync::Mutex<
                std::collections::HashMap<
                    i64,
                    (
                        tokio::task::JoinHandle<()>,
                        Arc<AtomicBool>,
                        String,
                        tokio_util::sync::CancellationToken,
                    ),
                >,
            >,
        > = Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new()));

        loop {
            let msg_opt = reader_ws.read().await?;
            let Some(msg) = msg_opt else { break };
            match msg {
                Message::Request(req) => {
                    let span = tracing::info_span!(
                        "dap.request",
                        command = %req.command,
                        seq = req.seq,
                        status = tracing::field::Empty
                    );
                    let _enter = span.enter();
                    debug!(command = %req.command, seq = req.seq, "request received");
                    #[cfg(feature = "metrics")]
                    {
                        metrics::counter!("tower_dap_incoming_requests_total", 1, "command" => req.command.clone());
                    }
                    #[cfg(feature = "metrics")]
                    let started = Instant::now();
                    let cmd = req.command.as_str();
                    if cmd == "cancel" {
                        let parse = |v: Option<serde_json::Value>| -> serde_json::Value {
                            v.unwrap_or(serde_json::Value::Null)
                        };
                        let args_v = parse(req.arguments.clone());
                        match serde_json::from_value::<t::CancelArguments>(args_v) {
                            Ok(args) => {
                                if let Some(request_id) = args.request_id.map(|x| x as i64) {
                                    if let Some((handle, responded, orig_cmd, token)) =
                                        inflight.lock().await.remove(&request_id)
                                    {
                                        if !responded.swap(true, Ordering::SeqCst) {
                                            let seqn = seq.fetch_add(1, Ordering::SeqCst);
                                            let resp = ResponseMessage::err(
                                                seqn,
                                                request_id,
                                                orig_cmd,
                                                "cancelled",
                                            );
                                            tx.send(Message::Response(resp)).await.map_err(
                                                |_| {
                                                    io::Error::new(
                                                        io::ErrorKind::BrokenPipe,
                                                        "writer closed",
                                                    )
                                                },
                                            )?;
                                        }
                                        token.cancel();
                                        handle.abort();
                                    }
                                }
                                let seqn = seq.fetch_add(1, Ordering::SeqCst);
                                let resp =
                                    ResponseMessage::ok(seqn, req.seq, req.command.clone(), None);
                                tx.send(Message::Response(resp)).await.map_err(|_| {
                                    io::Error::new(io::ErrorKind::BrokenPipe, "writer closed")
                                })?;
                                #[cfg(feature = "metrics")]
                                {
                                    let dur = started.elapsed().as_secs_f64();
                                    metrics::histogram!("tower_dap_request_duration_seconds", dur, "command" => req.command.clone(), "status" => "cancel");
                                    metrics::counter!("tower_dap_requests_completed_total", 1u64, "command" => req.command.clone(), "status" => "cancel");
                                }
                                span.record("status", tracing::field::display("cancel"));
                                continue;
                            }
                            Err(e) => {
                                let seqn = seq.fetch_add(1, Ordering::SeqCst);
                                let resp = ResponseMessage::err(
                                    seqn,
                                    req.seq,
                                    req.command.clone(),
                                    format!("invalid cancel args: {}", e),
                                );
                                tx.send(Message::Response(resp)).await.map_err(|_| {
                                    io::Error::new(io::ErrorKind::BrokenPipe, "writer closed")
                                })?;
                                #[cfg(feature = "metrics")]
                                {
                                    let dur = started.elapsed().as_secs_f64();
                                    metrics::histogram!("tower_dap_request_duration_seconds", dur, "command" => req.command.clone(), "status" => "invalid_cancel");
                                    metrics::counter!("tower_dap_requests_completed_total", 1u64, "command" => req.command.clone(), "status" => "invalid_cancel");
                                }
                                span.record("status", tracing::field::display("invalid_cancel"));
                                continue;
                            }
                        }
                    }
                    if cmd == "disconnect" {
                        let parse = |v: Option<serde_json::Value>| -> serde_json::Value {
                            v.unwrap_or(serde_json::Value::Null)
                        };
                        let args_v = parse(req.arguments.clone());
                        match serde_json::from_value::<t::DisconnectArguments>(args_v) {
                            Ok(args) => {
                                if let Err(err) = adapter.disconnect(&client, args).await {
                                    let seqn = seq.fetch_add(1, Ordering::SeqCst);
                                    let resp = ResponseMessage::err(
                                        seqn,
                                        req.seq,
                                        req.command.clone(),
                                        err.message(),
                                    );
                                    tx.send(Message::Response(resp)).await.map_err(|_| {
                                        io::Error::new(io::ErrorKind::BrokenPipe, "writer closed")
                                    })?;
                                    span.record("status", tracing::field::display("error"));
                                    continue;
                                }
                                let seqn = seq.fetch_add(1, Ordering::SeqCst);
                                let resp =
                                    ResponseMessage::ok(seqn, req.seq, req.command.clone(), None);
                                tx.send(Message::Response(resp)).await.map_err(|_| {
                                    io::Error::new(io::ErrorKind::BrokenPipe, "writer closed")
                                })?;
                                span.record("status", tracing::field::display("ok"));
                                break;
                            }
                            Err(e) => {
                                let seqn = seq.fetch_add(1, Ordering::SeqCst);
                                let resp = ResponseMessage::err(
                                    seqn,
                                    req.seq,
                                    req.command.clone(),
                                    format!("invalid disconnect args: {}", e),
                                );
                                tx.send(Message::Response(resp)).await.map_err(|_| {
                                    io::Error::new(io::ErrorKind::BrokenPipe, "writer closed")
                                })?;
                                span.record("status", tracing::field::display("error"));
                                continue;
                            }
                        }
                    }
                    // Spawn per-request task using Router
                    let span_clone = span.clone();
                    let adapter_task = adapter.clone();
                    let client_task = client.clone();
                    let tx_task = tx.clone();
                    let seq_task = seq.clone();
                    let sem_task = sem.clone();
                    let inflight_task = inflight.clone();
                    let req_task = req.clone();
                    let token = tokio_util::sync::CancellationToken::new();
                    let ctx = crate::ctx::RequestCtx {
                        token: token.clone(),
                        seq: req.seq,
                        command: req.command.clone(),
                        started: std::time::Instant::now(),
                    };
                    let responded_flag = Arc::new(AtomicBool::new(false));
                    let responded_task = responded_flag.clone();
                    let timeout_ms = self.cfg.request_timeout_ms;
                    #[cfg(feature = "metrics")]
                    let started = Instant::now();
                    let handle = tokio::spawn(async move {
                        let _enter = span_clone.enter();
                        let _permit = sem_task.acquire_owned().await.unwrap();
                        let fut = adapter_task.route_request(&client_task, &req_task);
                        let fut = crate::ctx::scope(ctx, fut);
                        let result = if let Some(ms) = timeout_ms {
                            match tokio::time::timeout(std::time::Duration::from_millis(ms), fut)
                                .await
                            {
                                Ok(r) => r,
                                Err(_) => Err(DapError::Internal("request timed out".into())),
                            }
                        } else {
                            fut.await
                        };
                        match result {
                            Ok(body) => {
                                responded_task.store(true, Ordering::SeqCst);
                                let seqn = seq_task.fetch_add(1, Ordering::SeqCst);
                                let resp = ResponseMessage::ok(
                                    seqn,
                                    req_task.seq,
                                    req_task.command.clone(),
                                    body,
                                );
                                let _ = tx_task.send(Message::Response(resp)).await;
                                if req_task.command == "initialize" {
                                    let _ = client_task.initialized().await;
                                    if let Err(err) =
                                        adapter_task.on_initialized(&client_task).await
                                    {
                                        let _ = client_task
                                            .output(
                                                Some("stderr"),
                                                format!("on_initialized error: {}", err),
                                            )
                                            .await;
                                    }
                                }
                                span_clone.record("status", tracing::field::display("ok"));
                            }
                            Err(err) => {
                                responded_task.store(true, Ordering::SeqCst);
                                warn!(command = %req_task.command, seq = req_task.seq, error = %err, "request failed");
                                let seqn = seq_task.fetch_add(1, Ordering::SeqCst);
                                let resp = if let Some(body) = err.code_body() {
                                    ResponseMessage::err_with_body(
                                        seqn,
                                        req_task.seq,
                                        req_task.command.clone(),
                                        err.message(),
                                        Some(body),
                                    )
                                } else {
                                    ResponseMessage::err(
                                        seqn,
                                        req_task.seq,
                                        req_task.command.clone(),
                                        err.message(),
                                    )
                                };
                                let _ = tx_task.send(Message::Response(resp)).await;
                                span_clone.record("status", tracing::field::display("error"));
                            }
                        }
                        inflight_task.lock().await.remove(&req_task.seq);
                        #[cfg(feature = "metrics")]
                        {
                            let dur = started.elapsed().as_secs_f64();
                            metrics::histogram!("tower_dap_request_duration_seconds", dur, "command" => req_task.command.clone());
                        }
                    });
                    inflight.lock().await.insert(
                        req.seq,
                        (handle, responded_flag, req.command.clone(), token),
                    );
                    continue;
                }
                Message::Response(resp) => {
                    #[cfg(feature = "metrics")]
                    {
                        metrics::counter!("tower_dap_incoming_messages_total", 1u64, "kind" => "response");
                    }
                    if let Some(tx_resp) = pending.lock().await.remove(&resp.request_seq) {
                        let _ = tx_resp.send(resp);
                    } else {
                        let _ = client
                            .output(Some("console"), "ignored unexpected response from client\n")
                            .await;
                    }
                }
                Message::Event(ev) => {
                    #[cfg(feature = "metrics")]
                    {
                        metrics::counter!("tower_dap_incoming_messages_total", 1u64, "kind" => "event", "event" => ev.event.clone());
                    }
                    let _ = client
                        .output(
                            Some("console"),
                            format!("ignored unexpected client event: {}\n", ev.event),
                        )
                        .await;
                }
            }
        }
        Ok(())
    }
}
impl Default for Server {
    fn default() -> Self {
        Self::new()
    }
}

pub struct ServerBuilder {
    cfg: ServerConfig,
}

impl ServerBuilder {
    pub fn outbound_capacity(mut self, n: usize) -> Self {
        self.cfg.outbound_capacity = n;
        self
    }
    pub fn max_header_bytes(mut self, n: usize) -> Self {
        self.cfg.max_header_bytes = n;
        self
    }
    pub fn max_body_bytes(mut self, n: usize) -> Self {
        self.cfg.max_body_bytes = n;
        self
    }
    pub fn request_timeout_ms(mut self, ms: Option<u64>) -> Self {
        self.cfg.request_timeout_ms = ms;
        self
    }
    pub fn max_in_flight(mut self, n: usize) -> Self {
        self.cfg.max_in_flight = n;
        self
    }
    pub fn build(self) -> Server {
        Server { cfg: self.cfg }
    }
}
