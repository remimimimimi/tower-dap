# tower-dap Agent Context

This file records the shared context for future development sessions. It captures the
agreed design goals, constraints, and current status so subsequent work can resume without
re-deriving prior decisions.

## Current Repository State (2025-…)

- Repository is intentionally empty aside from planning docs (`README.md`, `AGENTS.md`).
- No source code has been (re)implemented yet; `src/lib.rs` is empty.
- Prior implementation was discarded—this is a clean restart.

## Design Summary (See README.md for details)

- Provide a **Tower-friendly DAP server runtime**, mirroring key ergonomics from `tower-lsp`.
- Focus on **stdin/stdout transport first**; API should allow later addition of TCP/WS without
  rewriting core modules.
- Implement DAP-specific envelope parsing; **do not use `jsonrpsee`** because DAP diverges
  from JSON-RPC (different message kinds, cancellation, reverse requests).
- Keep the core crate **minimal**:
  - No baked-in metrics, tracing, or advanced features—users add those via Tower middleware.
  - Cancellation, concurrency limits, and routing remain in-core (following tower-lsp patterns).

### Planned Modules

- `protocol`: DAP envelope structs and serde conversions.
- `transport`: Content-Length framed reader/writer (`stdio_connection` only for now).
- `error`: `DapError`, `ClientRequestError`.
- `ctx`: task-local request context holding cancellation token, seq, command.
- `client`: async handle for events and reverse requests.
- `adapter`: `DebugAdapter` trait with defaults, including `cancel_progress`.
- `dispatch`: command router that calls trait methods, emits `DispatchResult` with optional
  post-actions (e.g., send `initialized`).
- `service`: Tower `Service` wrappers (`DefaultService`, `RouterService`).
- `router`: optional trait + derive macro for manual routing.
- `server`: builder + runtime loop (connection setup, request tasks, cancellation logic).
- `macros`: helper macros (`parse_args!`, `to_json!`).
- `types`: re-export of `dapts`.

### Runtime Flow Constraints

- Each request handled on its own task with cancellation token and semaphore guard.
- `cancel` with `requestId`: respond with DAP cancel error (`-32800`), signal token, **abort
  the spawned task** to avoid leaked work.
- `cancel` with `progressId`: call `DebugAdapter::cancel_progress`.
- `disconnect`: cancel and abort all outstanding tasks before acknowledging.
- `initialize`: response sent first, then `Client::initialized()` and
  `DebugAdapter::on_initialized()` executed once on the main loop.

## Testing Plan

- Unit tests for dispatcher routing and serialization.
- Transport tests for framing (stdin roundtrip).
- Integration tests using in-memory duplex streams to cover initialization, cancellation,
  reverse requests, router derive, and Tower middleware invocation.

## Implementation Roadmap (in order)

1. Protocol + transport primitives.
2. Error/ctx modules.
3. Client handle.
4. DebugAdapter trait definitions.
5. Dispatcher + macros.
6. Service wrappers + optional Router derive macro.
7. Server runtime (stdio serve only).
8. Test suite + example adapter.

## Guiding Principles

- Mirror `tower-lsp` where it makes sense; diverge only for DAP-specific requirements.
- Keep the public API ergonomic for adapter authors (strong typing, helper methods).
- Favor composition (Tower layers) over built-in bells and whistles.
- Every deviation from this plan must be reflected in both `README.md` (design document) and
  this file to maintain shared understanding.

## Next Actions for Future Sessions

- Begin with implementing the protocol and transport modules per roadmap (stdio only).
- Follow the README design strictly; update design docs if requirements change.

