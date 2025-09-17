use std::io;

use serde_json::Value;
use tower_dap::envelope::{Message, RequestMessage};
use tower_dap::transport::{Reader, Writer};

pub fn request(seq: i64, command: &str, args: Value) -> RequestMessage {
    RequestMessage {
        seq,
        command: command.to_string(),
        arguments: Some(args),
    }
}

pub async fn send_request<W>(writer: &mut Writer<W>, req: RequestMessage) -> io::Result<()>
where
    W: tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    writer.write(&Message::Request(req)).await
}

pub async fn read_message<R>(reader: &mut Reader<R>) -> io::Result<Option<Message>>
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    reader.read().await
}
