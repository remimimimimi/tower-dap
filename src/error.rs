use thiserror::Error;

#[derive(Debug, Error)]
pub enum DapError {
    #[error("unsupported request: {0}")]
    Unsupported(String),

    #[error("invalid request: {0}")]
    Invalid(String),

    #[error("internal error: {0}")]
    Internal(String),

    #[error("protocol error {code}: {message}")]
    WithCode {
        code: i32,
        message: String,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
        data: Option<serde_json::Value>,
    },
}

impl DapError {
    pub fn message(&self) -> String {
        self.to_string()
    }

    pub fn code_body(&self) -> Option<serde_json::Value> {
        match self {
            DapError::WithCode { code, data, .. } => {
                let mut m = serde_json::Map::new();
                m.insert("code".into(), serde_json::Value::Number((*code).into()));
                if let Some(d) = data.clone() {
                    m.insert("data".into(), d);
                }
                Some(serde_json::Value::Object(m))
            }
            _ => None,
        }
    }
}

#[derive(Debug, Error)]
pub enum ClientRequestError {
    #[error("transport error: {0}")]
    Transport(#[from] std::io::Error),

    #[error("client request failed: command={command} req={request_seq} message={message:?}")]
    Failed {
        command: String,
        request_seq: i64,
        message: Option<String>,
        body: Option<serde_json::Value>,
    },

    #[error("decode error: {0}")]
    Decode(String),
}
