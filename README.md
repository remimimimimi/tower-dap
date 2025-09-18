# tower-dap – Design Document

## 1. Purpose & Scope

`tower-dap` provides a Tower-friendly runtime for building [Debug Adapter Protocol
(DAP)](https://microsoft.github.io/debug-adapter-protocol/) servers. The goal is to give
Rust authors the same ergonomics that `tower-lsp` offers for language servers:

- First-class integration with the Tower ecosystem (layers, middleware, services).
- A strongly-typed `DebugAdapter` trait representing DAP handlers.
- An async `Client` handle for emitting events or reverse requests back to the IDE.
- Transport implementations for stdio, TCP, and optionally WebSockets.
- Cooperative cancellation, back-pressure, and observability hooks suitable for production.

This document captures the high-level design and the module-by-module plan that the
implementation must follow.

## 2. Architecture Overview

`tower-dap` intentionally mirrors the layout of `tower-lsp` but focuses on the DAP envelope
and keeps the initial footprint small:

```
┌──────────────────────────── tower-dap ─────────────────────────────┐
│                                                                    │
│   framed stdio transport  →  tower Service runtime  →  DebugAdapter│
│               ↑                           ↓                        │
│          Client handle ← reverse requests / events                 │
└────────────────────────────────────────────────────────────────────┘
```

- Only stdio transport is implemented up front. The transport API is shaped so `tcp` or `ws`
  variants can be added later without disturbing the rest of the crate.
- All advanced behaviours (metrics, tracing, rate limits, retries) are delegated to Tower
  layers supplied by the user. The runtime is lean: it deals with framing, routing, and
  cooperative cancellation only.

## 3. Modules & Responsibilities

| Module      | Responsibility |
|-------------|----------------|
| `protocol`  | DAP envelope structs (`Message`, `RequestMessage`, `ResponseMessage`, `EventMessage`) and serde glue. |
| `transport` | Content-Length framed reader/writer plus `Connection`. Includes `stdio_connection()` only. |
| `error`     | `DapError` / `ClientRequestError` for protocol-friendly error reporting. |
| `ctx`       | Task-local request context with cancellation token and timing info. |
| `client`    | Async handle used by adapters to emit events or reverse requests (modeled after `tower-lsp`’s client). |
| `adapter`   | `DebugAdapter` trait with default “unsupported” implementations, plus `cancel_progress`. |
| `dispatch`  | Command matcher that invokes trait methods and wraps responses into JSON. Emits post-actions (e.g., queue `initialized`). |
| `service`   | Tower `Service` wrappers that expose the dispatcher to middleware. |
| `router`    | Optional router trait + derive macro for manual command routing. |
| `server`    | Builder and runtime loop (connection setup, cancellation, request tasks). |
| `macros`    | Helper macros used by dispatch and router derive. |
| `types`     | Re-export of `dapts`. |

No metrics/tracing/timeouts modules are included; users layer those in via Tower.

## 4. Server Runtime Flow

1. `Server::builder()` returns a `ServerBuilder` seeded with default `ServerConfig`.
2. Users may add Tower layers via `ServerBuilder::layer(...)` to wrap request handling.
3. `Server::serve` / `serve_tcp_once` / `serve_tcp` create a transport `Connection`, split
   it into reader/writer halves, and call `run_session`.
4. `run_session`:
   - Spawns a writer task that relays messages from an mpsc channel to the `Writer`.
   - Maintains a semaphore for max in-flight requests.
   - For each incoming message:
     - `Request`: if `cancel`/`disconnect`, handle inline. Otherwise clone the handler
       service, spawn a task that runs `Service::oneshot(req)` inside `ctx::scope`, apply
       per-request timeout, and send the response.
     - `Response`: satisfy reverse request promises.
     - `Event`: log and ignore (client should not send events).
5. If handler finishes successfully and the command was `initialize`, the main task (outside
   the request worker) sends the `initialized` event via `Client` and calls
   `DebugAdapter::on_initialized` exactly once.
6. Cancellation semantics:
   - `cancel` with `requestId`: send a DAP cancel error response (code `-32800`), signal the
     cancellation token, and abort the request task to avoid leaked work.
   - `cancel` with `progressId`: call `DebugAdapter::cancel_progress`.
   - `disconnect`: cancel every in-flight request using the same pattern before acknowledging.

## 5. Client API Surface

```rust
impl Client {
    async fn send_event(&self, event: impl Into<String>, body: Option<Value>) -> io::Result<()>;
    async fn request_raw<T: Serialize>(&self, command: &str, args: T) -> io::Result<ResponseMessage>;
    async fn request_typed<Res: DeserializeOwned, Args: Serialize>(&self, command: &str, args: Args)
        -> io::Result<Res>;

    // Convenience helpers for common events (stopped, continued, output, progress*, etc.)
    async fn stopped(&self, event: t::StoppedEvent) -> io::Result<()>;
    async fn run_in_terminal(&self, args: t::RunInTerminalRequestArguments) -> io::Result<t::RunInTerminalResponse>;
    // … and so on.
}
```

Implementation mirrors tower-lsp: an outbound mpsc channel supplies the writer task; pending
requests tracked in a mutex-protected hashmap of oneshot senders.

## 6. Adapter Trait

```rust
#[async_trait]
pub trait DebugAdapter: Send + Sync + 'static {
    async fn initialize(&self, client: &Client, params: t::InitializeRequestArguments)
        -> Result<t::Capabilities, DapError>;
    async fn on_initialized(&self, client: &Client) -> Result<(), DapError> { Ok(()) }
    async fn threads(&self, client: &Client) -> Result<t::ThreadsResponse, DapError> {
        Err(DapError::Unsupported("threads".into()))
    }
    // … one method per DAP request, with sensible defaults returning Unsupported.
    async fn cancel_progress(&self, client: &Client, progress_id: String) -> Result<(), DapError> {
        Ok(())
    }
}
```

Defaults throw `Unsupported` to reduce boilerplate. The `cancel_progress` hook is invoked
when the client cancels a progress token via the `cancel` request.

## 7. Error Handling

- `DapError` maps adapter failures to protocol responses. It includes variants for
  unsupported, invalid input, internal errors, and DAP errors with custom codes/data.
- When returning an error response, we propagate `err.code_body()` if present so IDEs see
  standardized error codes (e.g., request cancelled `-32800`).
- Transport-level I/O errors tear down the session cleanly.

## 8. Observability & Extensibility

The server exposes a Tower `Service`, so users compose any desired middleware (e.g.,
`tower-http` tracing, metrics collectors, rate limiters). The runtime itself stays free of
feature-specific code.

## 9. Testing Strategy

1. **Unit tests** in `dispatch` ensure routing calls the correct handler, serializes responses,
   and surfaces errors appropriately.
2. **Transport tests** verify framing round-trips and size limits.
3. **Integration tests** (Tokio) launch an in-memory connection with custom adapters to cover:
   - Initialization flow & `on_initialized`.
   - Cancellation via `cancel` and `disconnect`.
   - Reverse requests/events via the `Client` handle.
   - Router derive macro dispatch.
   - Tower middleware invocation.
4. **Documentation examples** compiled via doctests to ensure the public API usage stays valid.

## 10. Implementation Roadmap

1. **Protocol & Transport**: implement framing, envelope structs, and serde conversions.
2. **Error & Context Modules**: add `DapError`, `ClientRequestError`, and task-local ctx.
3. **Client Handle**: implement outbound channel, reverse requests, event helpers.
4. **Adapter Trait**: define `DebugAdapter` with defaults and `cancel_progress` hook.
5. **Dispatcher**: convert requests to typed handlers, return `DispatchResult` with optional
   post-actions.
6. **Service Layer**: wrap dispatcher into Tower services (`DefaultService`, `RouterService`).
7. **Server Runtime**: build `ServerBuilder`, connection handling, cancellation logic (no metrics baked in).
8. **Macros & Router**: port helper macros and derive macro to generate routing based on
   `DebugAdapter` impls.
9. **Tests**: implement the unit/integration test suites described above.
10. **Examples / Docs**: add minimal DAP adapter example demonstrating stdio server usage.

The implementation phase **must not deviate** from this architecture without updating the
design first.
