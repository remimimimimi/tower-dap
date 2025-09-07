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
#[ignore]
async fn cancel_by_seq_aborts_request_over_tcp() {
    // Bind ephemeral port
    let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();

    // Spawn server accept loop for a single connection
    let server_task = tokio::spawn(async move {
        if let Ok((stream, _peer)) = listener.accept().await {
            let conn = tower_dap::transport::tcp_connection(stream);
            let server = Server::builder().request_timeout_ms(None).build();
            let _ = server.serve_with_connection(conn, SlowEval).await;
        }
    });

    // Connect client and wrap in DAP transport
    let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let (r, w) = stream.into_split();
    let conn = tower_dap::transport::Connection::new(r, w);
    let (mut reader, mut writer) = conn.split();

    // Send evaluate request (seq 1)
    let eval_req = tower_dap::envelope::RequestMessage {
        seq: 1,
        command: "evaluate".into(),
        arguments: Some(serde_json::json!({"expression": "1+1"})),
    };
    writer
        .write(&tower_dap::envelope::Message::Request(eval_req))
        .await
        .unwrap();

    // Shortly after, send cancel request targeting seq 1 (seq 2)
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

    // Expect two responses: error for original request with message "cancelled", and success ack for cancel
    let mut got_cancelled_err = false;
    let mut got_cancel_ack = false;
    for _ in 0..2 {
        let msg = tokio::time::timeout(std::time::Duration::from_secs(2), reader.read())
            .await
            .expect("read timeout")
            .unwrap()
            .unwrap();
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

    assert!(
        got_cancelled_err,
        "expected error response for original request with 'cancelled'"
    );
    assert!(got_cancel_ack, "expected success ack for cancel request");

    // Cleanup server
    server_task.abort();
}
