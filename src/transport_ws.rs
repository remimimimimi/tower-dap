#[cfg(feature = "ws")]
pub mod ws {
    use crate::envelope::Message;
    use futures::{SinkExt, StreamExt};
    use std::io;
    use tokio_tungstenite::{WebSocketStream, tungstenite::Message as WsMessage};
    pub type SplitStream<S> = futures::stream::SplitStream<WebSocketStream<S>>;
    pub type SplitSink<S> = futures::stream::SplitSink<WebSocketStream<S>, WsMessage>;

    pub struct WsReader<S>(pub SplitStream<S>);
    pub struct WsWriter<S>(pub SplitSink<S>);

    pub fn split<S>(ws: WebSocketStream<S>) -> (WsWriter<S>, WsReader<S>)
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        let (sink, stream) = ws.split();
        (WsWriter(sink), WsReader(stream))
    }

    impl<S> WsReader<S> {
        pub async fn read(&mut self) -> io::Result<Option<Message>> {
            match self.0.next().await {
                Some(Ok(WsMessage::Text(txt))) => {
                    let msg: Message = crate::json::parse(txt.as_bytes())
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
                    Ok(Some(msg))
                }
                Some(Ok(WsMessage::Binary(bin))) => {
                    let msg: Message = crate::json::parse(&bin)
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
                    Ok(Some(msg))
                }
                Some(Ok(_)) => Ok(None),
                Some(Err(e)) => Err(io::Error::new(io::ErrorKind::Other, e.to_string())),
                None => Ok(None),
            }
        }
    }

    impl<S> WsWriter<S> {
        pub async fn write(&mut self, msg: &Message) -> io::Result<()> {
            let body = crate::json::to_vec(msg)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
            self.0.send(WsMessage::Binary(body)).await.map_err(|e| io::Error::new(io::ErrorKind::BrokenPipe, e.to_string()))
        }
    }
}
