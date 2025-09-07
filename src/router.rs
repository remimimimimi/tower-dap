use crate::{client::Client, envelope::RequestMessage, error::DapError};

#[async_trait::async_trait]
pub trait Router: Send + Sync + 'static {
    async fn route_request(
        &self,
        client: &Client,
        req: &RequestMessage,
    ) -> Result<Option<serde_json::Value>, DapError>;
}
