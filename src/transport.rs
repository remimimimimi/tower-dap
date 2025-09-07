use crate::envelope::Message;
use bytes::BytesMut;
use std::io;
use tokio::io::{
    self as tio, split, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt,
    BufReader, ReadHalf, WriteHalf,
};
use tokio::net::{
    tcp::{OwnedReadHalf, OwnedWriteHalf},
    TcpStream,
};

/// A Content-Length framed DAP connection.
pub struct Connection<R, W> {
    reader: BufReader<R>,
    writer: W,
    next_seq: i64,
}

impl<R, W> Connection<R, W>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    pub fn new(reader: R, writer: W) -> Self {
        Self {
            reader: BufReader::new(reader),
            writer,
            next_seq: 1,
        }
    }

    pub fn next_seq(&mut self) -> i64 {
        let s = self.next_seq;
        self.next_seq += 1;
        s
    }

    /// Split into reader and writer halves.
    pub fn split(self) -> (Reader<R>, Writer<W>) {
        (
            Reader {
                reader: self.reader,
                max_header_bytes: 32 * 1024,
                max_body_bytes: usize::MAX,
            },
            Writer {
                writer: self.writer,
            },
        )
    }
}

/// Convenience constructor for stdio connection.
pub async fn stdio_connection() -> Connection<tio::Stdin, tio::Stdout> {
    Connection::new(tio::stdin(), tio::stdout())
}

/// Convenience constructor for a TCP stream connection.
pub fn tcp_connection(stream: TcpStream) -> Connection<OwnedReadHalf, OwnedWriteHalf> {
    let (r, w) = stream.into_split();
    Connection::new(r, w)
}

/// Construct a Connection from a single bidirectional IO by splitting it.
pub fn from_bidi<T>(io: T) -> Connection<ReadHalf<T>, WriteHalf<T>>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (r, w) = split(io);
    Connection::new(r, w)
}

// Type-erased boxed connection for sharing in `Client` and `Server`.
pub type BoxedConnection = Connection<
    Box<dyn tokio::io::AsyncRead + Send + Unpin>,
    Box<dyn tokio::io::AsyncWrite + Send + Unpin>,
>;

impl<R, W> Connection<R, W>
where
    R: tokio::io::AsyncRead + Send + Unpin + 'static,
    W: tokio::io::AsyncWrite + Send + Unpin + 'static,
{
    pub fn into_boxed(self) -> BoxedConnection {
        let Connection {
            reader,
            writer,
            next_seq,
        } = self;
        let r = reader.into_inner();
        Connection {
            reader: BufReader::new(Box::new(r)),
            writer: Box::new(writer),
            next_seq,
        }
    }
}

pub struct Reader<R> {
    reader: BufReader<R>,
    max_header_bytes: usize,
    max_body_bytes: usize,
}

pub struct Writer<W> {
    writer: W,
}

impl<R> Reader<R>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    pub fn with_limits(mut self, max_header_bytes: usize, max_body_bytes: usize) -> Self {
        self.max_header_bytes = max_header_bytes;
        self.max_body_bytes = max_body_bytes;
        self
    }

    /// Reads a single framed JSON message.
    pub async fn read_message_raw(&mut self) -> io::Result<Option<Vec<u8>>> {
        let mut content_length: Option<usize> = None;
        let mut header_bytes = 0usize;

        loop {
            let mut line = String::new();
            let n = self.reader.read_line(&mut line).await?;
            if n == 0 {
                // EOF
                return Ok(None);
            }
            header_bytes += n;
            if header_bytes > self.max_header_bytes {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "header too large",
                ));
            }
            let line = line.trim_end_matches(['\r', '\n']);
            if line.is_empty() {
                break;
            }
            // Parse header name/value, case-insensitive, tolerant of whitespace.
            if let Some((name, value)) = line.split_once(':') {
                let name = name.trim().to_ascii_lowercase();
                let value = value.trim();
                if name == "content-length" {
                    let len = value
                        .parse::<usize>()
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                    if len > self.max_body_bytes {
                        return Err(io::Error::new(io::ErrorKind::InvalidData, "body too large"));
                    }
                    content_length = Some(len);
                }
            }
            // ignore other headers for now
        }

        let len = match content_length {
            Some(len) => len,
            None => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "missing Content-Length header",
                ))
            }
        };

        let mut buf = BytesMut::with_capacity(len);
        buf.resize(len, 0);
        self.reader.read_exact(&mut buf).await?;
        Ok(Some(buf.to_vec()))
    }

    pub async fn read(&mut self) -> io::Result<Option<Message>> {
        let Some(raw) = self.read_message_raw().await? else {
            return Ok(None);
        };
        let msg: Message = crate::json::parse(&raw)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        Ok(Some(msg))
    }
}

impl<W> Writer<W>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    pub async fn write(&mut self, msg: &Message) -> io::Result<()> {
        let body = crate::json::to_vec(msg)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        self.write_raw(&body).await
    }

    pub async fn write_raw(&mut self, body: &[u8]) -> io::Result<()> {
        self.writer
            .write_all(format!("Content-Length: {}\r\n\r\n", body.len()).as_bytes())
            .await?;
        self.writer.write_all(body).await?;
        self.writer.flush().await
    }
}

pub type BoxedReader = Reader<Box<dyn tokio::io::AsyncRead + Send + Unpin>>;
pub type BoxedWriter = Writer<Box<dyn tokio::io::AsyncWrite + Send + Unpin>>;

impl BoxedConnection {
    pub fn split_boxed(self) -> (BoxedReader, BoxedWriter) {
        let (r, w) = self.split();
        (
            Reader {
                reader: r.reader,
                max_header_bytes: 32 * 1024,
                max_body_bytes: usize::MAX,
            },
            Writer { writer: w.writer },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // no extra imports

    #[tokio::test]
    async fn framing_roundtrip() {
        let (client, server) = tokio::io::duplex(4096);
        let (mut r, mut w) = (
            Reader {
                reader: BufReader::new(server),
                max_header_bytes: 8192,
                max_body_bytes: 1024 * 1024,
            },
            Writer { writer: client },
        );

        let msg = Message::Request(crate::envelope::RequestMessage {
            seq: 1,
            command: "initialize".into(),
            arguments: Some(serde_json::json!({"adapterID": "demo"})),
        });
        w.write(&msg).await.unwrap();
        let read = r.read().await.unwrap().unwrap();
        if let Message::Request(req) = read {
            assert_eq!(req.seq, 1);
            assert_eq!(req.command, "initialize");
        } else {
            panic!("expected request");
        }
    }
}
