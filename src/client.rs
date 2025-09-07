use crate::envelope::RequestMessage;
use crate::envelope::{EventMessage, Message};
use crate::error::ClientRequestError;
use serde_json::Value;
use std::io;
use std::sync::{
    atomic::{AtomicI64, Ordering},
    Arc,
};
use tokio::sync::mpsc;
use tokio::sync::oneshot;

/// Handle for sending events and reverse-requests to the client.
#[derive(Clone)]
pub struct Client {
    pub(crate) tx: mpsc::Sender<Message>,
    pub(crate) seq: Arc<AtomicI64>,
    pub(crate) pending: Arc<
        tokio::sync::Mutex<
            std::collections::HashMap<i64, oneshot::Sender<crate::envelope::ResponseMessage>>,
        >,
    >,
}

impl Client {
    pub(crate) fn new_with_pending(
        tx: mpsc::Sender<Message>,
        seq: Arc<AtomicI64>,
        pending: Arc<
            tokio::sync::Mutex<
                std::collections::HashMap<i64, oneshot::Sender<crate::envelope::ResponseMessage>>,
            >,
        >,
    ) -> Self {
        Self { tx, seq, pending }
    }

    fn next_seq(&self) -> i64 {
        self.seq.fetch_add(1, Ordering::SeqCst)
    }

    pub async fn send_event(
        &self,
        event: impl Into<String>,
        body: Option<Value>,
    ) -> io::Result<()> {
        let seq = self.next_seq();
        let msg = Message::Event(EventMessage {
            seq,
            event: event.into(),
            body,
        });
        self.tx
            .send(msg)
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "writer task closed"))
    }

    pub async fn initialized(&self) -> io::Result<()> {
        self.send_event("initialized", None).await
    }

    pub async fn output(
        &self,
        category: Option<&str>,
        output: impl Into<String>,
    ) -> io::Result<()> {
        let mut body = serde_json::Map::new();
        if let Some(cat) = category {
            body.insert("category".into(), Value::String(cat.into()));
        }
        body.insert("output".into(), Value::String(output.into()));
        self.send_event("output", Some(Value::Object(body))).await
    }

    pub async fn stopped(&self, body: crate::types::StoppedEvent) -> io::Result<()> {
        self.send_event(
            "stopped",
            Some(
                serde_json::to_value(body)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            ),
        )
        .await
    }

    pub async fn continued(&self, body: crate::types::ContinuedEvent) -> io::Result<()> {
        self.send_event(
            "continued",
            Some(
                serde_json::to_value(body)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            ),
        )
        .await
    }

    pub async fn terminated(&self, body: crate::types::TerminatedEvent) -> io::Result<()> {
        self.send_event(
            "terminated",
            Some(
                serde_json::to_value(body)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            ),
        )
        .await
    }

    pub async fn exited(&self, body: crate::types::ExitedEvent) -> io::Result<()> {
        self.send_event(
            "exited",
            Some(
                serde_json::to_value(body)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            ),
        )
        .await
    }

    pub async fn breakpoint(&self, body: crate::types::BreakpointEvent) -> io::Result<()> {
        self.send_event(
            "breakpoint",
            Some(
                serde_json::to_value(body)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            ),
        )
        .await
    }

    pub async fn capabilities_event(
        &self,
        body: crate::types::CapabilitiesEvent,
    ) -> io::Result<()> {
        self.send_event(
            "capabilities",
            Some(
                serde_json::to_value(body)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            ),
        )
        .await
    }

    pub async fn progress_start(&self, body: crate::types::ProgressStartEvent) -> io::Result<()> {
        self.send_event(
            "progressStart",
            Some(
                serde_json::to_value(body)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            ),
        )
        .await
    }

    pub async fn progress_update(&self, body: crate::types::ProgressUpdateEvent) -> io::Result<()> {
        self.send_event(
            "progressUpdate",
            Some(
                serde_json::to_value(body)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            ),
        )
        .await
    }

    pub async fn progress_end(&self, body: crate::types::ProgressEndEvent) -> io::Result<()> {
        self.send_event(
            "progressEnd",
            Some(
                serde_json::to_value(body)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            ),
        )
        .await
    }

    pub async fn request_raw<T: serde::Serialize>(
        &self,
        command: &str,
        arguments: T,
    ) -> io::Result<crate::envelope::ResponseMessage> {
        let seq = self.next_seq();
        let (tx_resp, rx_resp) = oneshot::channel();
        self.pending.lock().await.insert(seq, tx_resp);
        let args = serde_json::to_value(arguments)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let req = RequestMessage {
            seq,
            command: command.to_string(),
            arguments: Some(args),
        };
        self.tx
            .send(Message::Request(req))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "writer task closed"))?;
        rx_resp
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "response channel closed"))
    }

    /// Send a typed reverse request to the client and parse the typed response body.
    pub async fn request_typed<Res, Args>(&self, command: &str, arguments: Args) -> io::Result<Res>
    where
        Res: serde::de::DeserializeOwned,
        Args: serde::Serialize,
    {
        let resp = self.request_raw(command, arguments).await?;
        if !resp.success {
            return Err(io::Error::other(
                resp.message
                    .unwrap_or_else(|| format!("{} failed", command)),
            ));
        }
        let body = resp.body.unwrap_or(serde_json::Value::Null);
        let parsed: Res = serde_json::from_value(body)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        Ok(parsed)
    }

    /// Detailed variant that returns a structured error on failure and decodes typed body on success.
    pub async fn request_typed_detailed<Res, Args>(
        &self,
        command: &str,
        arguments: Args,
    ) -> Result<Res, ClientRequestError>
    where
        Res: serde::de::DeserializeOwned,
        Args: serde::Serialize,
    {
        let resp = self.request_raw(command, arguments).await?;
        if !resp.success {
            return Err(ClientRequestError::Failed {
                command: resp.command,
                request_seq: resp.request_seq,
                message: resp.message,
                body: resp.body,
            });
        }
        let body = resp.body.unwrap_or(serde_json::Value::Null);
        let parsed: Res =
            serde_json::from_value(body).map_err(|e| ClientRequestError::Decode(e.to_string()))?;
        Ok(parsed)
    }

    pub async fn run_in_terminal(
        &self,
        args: crate::types::RunInTerminalRequestArguments,
    ) -> io::Result<crate::types::RunInTerminalResponse> {
        let resp = self.request_raw("runInTerminal", args).await?;
        if !resp.success {
            return Err(io::Error::other(
                resp.message
                    .unwrap_or_else(|| "runInTerminal failed".into()),
            ));
        }
        let body = resp.body.unwrap_or(serde_json::Value::Null);
        let parsed: crate::types::RunInTerminalResponse = serde_json::from_value(body)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        Ok(parsed)
    }

    pub async fn start_debugging(
        &self,
        args: crate::types::StartDebuggingRequestArguments,
    ) -> io::Result<()> {
        let resp = self.request_raw("startDebugging", args).await?;
        if !resp.success {
            return Err(io::Error::other(
                resp.message
                    .unwrap_or_else(|| "startDebugging failed".into()),
            ));
        }
        Ok(())
    }

    pub async fn run_in_terminal_detailed(
        &self,
        args: crate::types::RunInTerminalRequestArguments,
    ) -> Result<crate::types::RunInTerminalResponse, ClientRequestError> {
        self.request_typed_detailed("runInTerminal", args).await
    }

    pub async fn start_debugging_detailed(
        &self,
        args: crate::types::StartDebuggingRequestArguments,
    ) -> Result<(), ClientRequestError> {
        let _v: serde_json::Value = self.request_typed_detailed("startDebugging", args).await?;
        Ok(())
    }

    // Typed event helpers beyond the basics
    pub async fn process(&self, body: crate::types::ProcessEvent) -> io::Result<()> {
        self.send_event(
            "process",
            Some(
                serde_json::to_value(body)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            ),
        )
        .await
    }

    pub async fn thread(&self, body: crate::types::ThreadEvent) -> io::Result<()> {
        self.send_event(
            "thread",
            Some(
                serde_json::to_value(body)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            ),
        )
        .await
    }

    pub async fn module(&self, body: crate::types::ModuleEvent) -> io::Result<()> {
        self.send_event(
            "module",
            Some(
                serde_json::to_value(body)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            ),
        )
        .await
    }

    pub async fn loaded_source(&self, body: crate::types::LoadedSourceEvent) -> io::Result<()> {
        self.send_event(
            "loadedSource",
            Some(
                serde_json::to_value(body)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            ),
        )
        .await
    }

    pub async fn invalidated(&self, body: crate::types::InvalidatedEvent) -> io::Result<()> {
        self.send_event(
            "invalidated",
            Some(
                serde_json::to_value(body)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            ),
        )
        .await
    }

    pub async fn memory(&self, body: crate::types::MemoryEvent) -> io::Result<()> {
        self.send_event(
            "memory",
            Some(
                serde_json::to_value(body)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            ),
        )
        .await
    }

    // Convenience Output variants
    pub async fn output_console(&self, line: impl Into<String>) -> io::Result<()> {
        self.output(Some("console"), line).await
    }
    pub async fn output_stdout(&self, line: impl Into<String>) -> io::Result<()> {
        self.output(Some("stdout"), line).await
    }
    pub async fn output_stderr(&self, line: impl Into<String>) -> io::Result<()> {
        self.output(Some("stderr"), line).await
    }
    pub async fn output_telemetry(&self, line: impl Into<String>) -> io::Result<()> {
        self.output(Some("telemetry"), line).await
    }

    // JSON convenience event builders for common patterns (avoid depending on exact struct shapes)
    pub async fn thread_started(&self, thread_id: i64) -> io::Result<()> {
        let body = serde_json::json!({"reason":"started","threadId": thread_id});
        self.send_event("thread", Some(body)).await
    }

    pub async fn thread_exited(&self, thread_id: i64) -> io::Result<()> {
        let body = serde_json::json!({"reason":"exited","threadId": thread_id});
        self.send_event("thread", Some(body)).await
    }

    pub async fn module_new(&self, module: crate::types::Module) -> io::Result<()> {
        let body = serde_json::json!({"reason":"new","module": module});
        self.send_event("module", Some(body)).await
    }

    pub async fn module_changed(&self, module: crate::types::Module) -> io::Result<()> {
        let body = serde_json::json!({"reason":"changed","module": module});
        self.send_event("module", Some(body)).await
    }

    pub async fn module_removed(&self, module: crate::types::Module) -> io::Result<()> {
        let body = serde_json::json!({"reason":"removed","module": module});
        self.send_event("module", Some(body)).await
    }

    pub async fn loaded_source_new(&self, source: crate::types::Source) -> io::Result<()> {
        let body = serde_json::json!({"reason":"new","source": source});
        self.send_event("loadedSource", Some(body)).await
    }

    pub async fn loaded_source_removed(&self, source: crate::types::Source) -> io::Result<()> {
        let body = serde_json::json!({"reason":"removed","source": source});
        self.send_event("loadedSource", Some(body)).await
    }

    pub async fn process_started(
        &self,
        name: impl Into<String>,
        system_process_id: Option<i64>,
    ) -> io::Result<()> {
        let mut m = serde_json::Map::new();
        m.insert("name".into(), serde_json::Value::String(name.into()));
        if let Some(pid) = system_process_id {
            m.insert(
                "systemProcessId".into(),
                serde_json::Value::Number(pid.into()),
            );
        }
        self.send_event("process", Some(serde_json::Value::Object(m)))
            .await
    }

    pub async fn process_exited(&self, exit_code: i64) -> io::Result<()> {
        let body = serde_json::json!({"exitCode": exit_code});
        self.send_event("exited", Some(body)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn request_raw_success() {
        let (tx, mut rx) = mpsc::channel(8);
        let client = Client {
            tx: tx.clone(),
            seq: Arc::new(AtomicI64::new(42)),
            pending: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
        };
        // Spawn a responder that listens to the request and fulfills the oneshot
        let pending = client.pending.clone();
        tokio::spawn(async move {
            if let Some(Message::Request(req)) = rx.recv().await {
                // Look up pending sender and send a success response
                if let Some(tx_resp) = pending.lock().await.remove(&req.seq) {
                    let resp = crate::envelope::ResponseMessage {
                        seq: 0,
                        request_seq: req.seq,
                        success: true,
                        command: req.command,
                        message: None,
                        body: Some(serde_json::json!({"ok": true})),
                    };
                    let _ = tx_resp.send(resp);
                }
            }
        });

        let resp = client
            .request_raw("dummy", serde_json::json!({"a":1}))
            .await
            .unwrap();
        assert!(resp.success);
        assert_eq!(resp.request_seq, 42);
    }
}
