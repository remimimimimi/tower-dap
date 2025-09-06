# tower-dap

- Tower-friendly debug adapter protocol server scaffold, analogous to `tower-lsp`.
- Uses `dapts` for protocol types (re-exported as `tower_dap::types`).

Quick start example (stdio adapter):

```rust
use serde_json::Value;
use tower_dap::{Client, DebugAdapter, DapError, Server};

struct Minimal;

#[async_trait::async_trait]
impl DebugAdapter for Minimal {
    fn capabilities(&self) -> Value {
        serde_json::json!({
            "supportsConfigurationDoneRequest": true
        })
    }

    async fn on_initialized(&self, client: &Client) -> Result<(), DapError> {
        let _ = client.output(Some("console"), "Adapter initialized\n").await;
        Ok(())
    }

    async fn handle_request(&self, _client: &Client, req: &tower_dap::RequestMessage) -> Result<Option<Value>, DapError> {
        match req.command.as_str() {
            "threads" => Ok(Some(serde_json::json!({ "threads": [{"id": 1, "name": "main"}] }))),
            _ => Err(DapError::Unsupported(req.command.clone())),
        }
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    Server::new().serve(Minimal).await
}
```

Run the example:

```
cargo run --example minimal
```

## Observability

- Tracing: The server emits tracing spans for the stdio session and tags each request with fields `command` and `seq`. Hook up a subscriber to see logs:

```rust
tracing_subscriber::fmt().with_env_filter("info").init();
```

- Metrics (feature: `metrics`): When enabled, the server records counters and histograms via the `metrics` crate.
  - `tower_dap_incoming_requests_total{command}`
  - `tower_dap_requests_completed_total{command,status}` with status = ok|error|cancel|invalid_cancel
  - `tower_dap_request_duration_seconds{command,status}`
  - `tower_dap_incoming_messages_total{kind}` with kind = request|response|event

Enable metrics in Cargo features and provide a recorder (e.g., `metrics-exporter-prometheus`).

```toml
[features]
metrics = []
```

## JSON performance

By default, serde_json is used. For faster JSON decode/encode, enable the `simd-json` feature:

```toml
[features]
simd-json = []
```

This swaps the transport’s encode/decode to `simd-json` while keeping the same API.

Example with tracing + metrics

```
# Tracing only
RUST_LOG=info,tower_dap=debug cargo run --example tracing_metrics

# Tracing + metrics + simd-json
RUST_LOG=info cargo run --example tracing_metrics --features "metrics simd-json"

# In another shell, fetch Prometheus metrics (when metrics feature is enabled)
curl http://127.0.0.1:9898/metrics
```

## TCP Transport

Stdio is the default, but you can also serve a single TCP session for debugging or editor integrations that speak DAP over TCP:

```rust
use tower_dap::{Server, DebugAdapter, DapError, Client, types as t, CapabilitiesBuilder};

struct Minimal;

#[async_trait::async_trait]
impl DebugAdapter for Minimal {
    async fn initialize(&self, _client: &Client, _params: t::InitializeRequestArguments) -> Result<t::Capabilities, DapError> {
        Ok(CapabilitiesBuilder::new().supports_cancel_request(true).build())
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let server = Server::builder().build();
    let addr: std::net::SocketAddr = "127.0.0.1:9000".parse().unwrap();
    server.serve_tcp_once(addr, Minimal).await
}
```

Run the TCP example: `cargo run --example tcp`

## Examples Overview

- minimal: Smallest useful adapter with initialize, continue, threads, and breakpoint handling.
  - Run: `cargo run --example minimal`
- tracing_metrics: Shows tracing logs and optional Prometheus metrics exporter (feature: metrics).
  - Run: `RUST_LOG=info,tower_dap=debug cargo run --example tracing_metrics`
  - With metrics: `cargo run --example tracing_metrics --features "metrics"`
- reverse_requests: Demonstrates reverse requests to the client (`runInTerminal`, `startDebugging`).
  - Run: `cargo run --example reverse_requests`
- tcp: Serve DAP over TCP instead of stdio; useful for remote adapters or test clients.
  - Run: `cargo run --example tcp`
- derive_router: Uses `#[derive(DapRouter)]` to auto-wire request routing.
  - Run: `cargo run --example derive_router`
- cancel: Implements a slow `evaluate`; send a `cancel` request to interrupt it.
  - Run: `cargo run --example cancel`
- config: Demonstrates server configuration for limits, timeouts, and concurrency.
  - Run: `cargo run --example config`
