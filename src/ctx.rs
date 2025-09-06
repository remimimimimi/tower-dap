use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct RequestCtx {
    pub token: CancellationToken,
    pub seq: i64,
    pub command: String,
    pub started: std::time::Instant,
}

tokio::task_local! {
    static CURRENT_CTX: RequestCtx;
}

pub fn with_current_ctx<F, R>(f: F) -> Option<R>
where
    F: FnOnce(&RequestCtx) -> R,
{
    let mut out: Option<R> = None;
    let _ = CURRENT_CTX.try_with(|ctx| {
        out = Some(f(ctx));
    });
    out
}

pub fn is_cancelled() -> bool {
    with_current_ctx(|ctx| ctx.token.is_cancelled()).unwrap_or(false)
}

pub fn cancel_token() -> Option<CancellationToken> {
    with_current_ctx(|ctx| ctx.token.clone())
}

pub async fn scope<F, T>(ctx: RequestCtx, fut: F) -> T
where
    F: std::future::Future<Output = T>,
{
    CURRENT_CTX.scope(ctx, fut).await
}
