use crate::dispatch::{dispatch_debug_adapter, DispatchResult, PostAction};
use crate::{client::Client, error::DapError, router::Router, DebugAdapter, RequestMessage};
use futures::future::{BoxFuture, FutureExt};
use std::sync::Arc;
use tower::Service;

/// Service that routes requests using the default `DebugAdapter` trait methods.
pub struct DefaultService<A>
where
    A: DebugAdapter,
{
    adapter: Arc<A>,
    client: Client,
}

impl<A> DefaultService<A>
where
    A: DebugAdapter,
{
    pub fn new(adapter: Arc<A>, client: Client) -> Self {
        Self { adapter, client }
    }
}

impl<A> Clone for DefaultService<A>
where
    A: DebugAdapter,
{
    fn clone(&self) -> Self {
        Self {
            adapter: self.adapter.clone(),
            client: self.client.clone(),
        }
    }
}

impl<A> Service<RequestMessage> for DefaultService<A>
where
    A: DebugAdapter,
{
    type Response = DispatchResult;
    type Error = DapError;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: RequestMessage) -> Self::Future {
        let adapter = self.adapter.clone();
        let client = self.client.clone();
        async move { dispatch_debug_adapter(adapter.as_ref(), &client, &req).await }.boxed()
    }
}

/// Service that dispatches via a user-provided `Router` implementation.
pub struct RouterService<A>
where
    A: DebugAdapter + Router,
{
    adapter: Arc<A>,
    client: Client,
}

impl<A> RouterService<A>
where
    A: DebugAdapter + Router,
{
    pub fn new(adapter: Arc<A>, client: Client) -> Self {
        Self { adapter, client }
    }
}

impl<A> Clone for RouterService<A>
where
    A: DebugAdapter + Router,
{
    fn clone(&self) -> Self {
        Self {
            adapter: self.adapter.clone(),
            client: self.client.clone(),
        }
    }
}

impl<A> Service<RequestMessage> for RouterService<A>
where
    A: DebugAdapter + Router,
{
    type Response = DispatchResult;
    type Error = DapError;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: RequestMessage) -> Self::Future {
        let adapter = self.adapter.clone();
        let client = self.client.clone();
        let command = req.command.clone();
        async move {
            let body = adapter.route_request(&client, &req).await?;
            let post_action = if command.as_str() == "initialize" {
                PostAction::Initialized
            } else {
                PostAction::None
            };
            Ok(DispatchResult { body, post_action })
        }
        .boxed()
    }
}
