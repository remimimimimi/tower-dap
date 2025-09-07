use tower_dap::{types as t, Client, DapError, DebugAdapter, Server};

struct SlowEval;

#[async_trait::async_trait]
impl DebugAdapter for SlowEval {
    async fn evaluate(
        &self,
        _client: &Client,
        _params: t::EvaluateArguments,
    ) -> Result<t::EvaluateResponse, DapError> {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        Ok(t::EvaluateResponse {
            result: "ok".into(),
            variables_reference: 0,
            ..Default::default()
        })
    }
}

#[tokio::test]
async fn cancel_by_seq_aborts_request_in_memory() {
    let (a, b) = tokio::io::duplex(1 << 14);

    // Server task on one end of the pipe
    let server_task = tokio::spawn(async move {
        let conn = tower_dap::transport::from_bidi(b);
        let server = Server::builder().request_timeout_ms(None).build();
        let _ = server.serve_with_connection(conn, SlowEval).await;
    });

    // Client side
    let conn = tower_dap::transport::from_bidi(a);
    let (mut reader, mut writer) = conn.split();

    // Send evaluate request with seq 1
    let eval_req = tower_dap::envelope::RequestMessage {
        seq: 1,
        command: "evaluate".into(),
        arguments: Some(serde_json::json!({"expression": "1+1"})),
    };
    writer
        .write(&tower_dap::envelope::Message::Request(eval_req))
        .await
        .unwrap();

    // Shortly after, send cancel targeting seq 1 (seq 2)
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let cancel_req = tower_dap::envelope::RequestMessage {
        seq: 2,
        command: "cancel".into(),
        arguments: Some(serde_json::json!({"requestId": 1})),
    };
    writer
        .write(&tower_dap::envelope::Message::Request(cancel_req))
        .await
        .unwrap();

    let mut got_cancelled_err = false;
    let mut got_cancel_ack = false;
    for _ in 0..2 {
        let msg = reader.read().await.unwrap().unwrap();
        match msg {
            tower_dap::envelope::Message::Response(resp) => {
                if resp.request_seq == 1 && !resp.success {
                    got_cancelled_err = resp.message.as_deref() == Some("cancelled");
                } else if resp.request_seq == 2 && resp.success && resp.command == "cancel" {
                    got_cancel_ack = true;
                }
            }
            _ => {}
        }
    }

    assert!(got_cancelled_err);
    assert!(got_cancel_ack);

    // Cleanup
    drop(writer);
    drop(reader);
    let _ = server_task.abort();
}
