# ws-proto

Rust runtime for the ws-proto WebSocket RPC transport (`wsrpc.v1`), wire-compatible with the Go `wsrpc` package and
every other ws-proto client.

The protocol is sans-IO: a `Session` (client) or `ServerSession` (server) takes received messages and the current
time, and hands back frames to send. The host owns the socket, the clock and the executor, so the same code runs on
tokio, in a browser (`wasm32-unknown-unknown`) and in deterministic tests.

## Layout

| Module | What |
|---|---|
| `Session`, `SessionHandle`, `Call` | client connection: calls over raw bytes, flow control, deadlines, pre-open buffer, `CONN_END` |
| `channel` | `Channel<H>`: calls as tasks on a `LocalSpawn`, a hook chain (`open`, `send`, `receive`, `attempt_failed`, `finish`), retries before commit, typed `Rpc<M>` |
| `server` | `ServerSession`, `ServerCall`, typed `Typed<M>`, `Spawn` for generated `register_<service>` |
| `Cancel`, `CancelSource` | cancellation tokens; a wait unregisters itself on drop |
| `Failure`, `decode_failure` | helper for the "detail is `Any<E>`" error convention |
| `testing` (feature `testing`) | `Loopback`: both sessions in one process, time and delivery driven by the test |
| `tokio` (feature `tokio`) | `run` (a session over `tokio-tungstenite`), `Clock`, `LocalSpawner` |

## Use

```rust
use std::rc::Rc;
use ws_proto::channel::{CallOptions, Channel};
use ws_proto::tokio::{Clock, LocalSpawner, run};
use ws_proto::{Limits, Session};

let clock = Clock::new();
let session = Rc::new(Session::new(Limits::default()));
let driver = { let session = Rc::clone(&session); tokio::task::spawn_local(async move { run(&session, url, clock).await }) };
let handle = session.handle();
let channel = Channel::new(move || Some(handle.clone()), Rc::new(clock), Rc::new(LocalSpawner), ());
let reply = channel.unary::<echo_service_ws::Unary>(UnaryRequest { name: "rust".into() }, CallOptions::default()).await?;
```

Method markers (`echo_service_ws::Unary`) come from `protoc-gen-ws-rs`; message types from `protoc-gen-prost`.

## Guarantees

- Cancelled work sends nothing: a call cancelled before its task's first poll never opens and runs no hooks; a write
  or half-close after the token fired returns `CANCELLED` and queues no frame.
- A task that started runs `finish` of its hooks exactly once; its status is what the caller and `status()` see,
  `DATA_LOSS` included for an undecodable typed response.
- An attempt is retried only before commit (a response HEADER or message); the replay resends the same bytes.
- Every queue is bounded: per-stream send buffer and queued messages, pre-open bytes, retry buffer, and
  `max_transmit_bytes` for frames the host has not taken yet.
- Dropping a pending read or write frees its direction; dropping a handle cancels the call.

## Telemetry

`Channel` creates one client span per logical call (including retries); the
server creates one span per admitted OPEN. Generated server handlers run in
the call's span. When registering a handwritten async server handler, wrap the
spawned future with `call.instrument(|call| async move { /* handle call */ })`.
The lower-level `Session` reports frame overflow, while `Channel` owns the
logical client RPC span. Using both does not duplicate call spans.

Install the application's global subscriber. With the `otel` feature, use
`tracing_opentelemetry::layer()` with the application's tracer. `Channel`
injects W3C context automatically unless OPEN already has a `traceparent`;
`ServerSession` continues the remote trace. `otel` works on browser wasm and
does not pull in Tokio or sockets. It does not install an SDK or exporter.

For metrics, add `tracing_opentelemetry::MetricsLayer` using the application
meter provider and keep INFO events at the `ws_proto::metrics` target enabled.
The instruments are `wsrpc.call.duration` (seconds), `wsrpc.calls` (by final
status), `wsrpc.open_streams` (gauge), and `wsrpc.frame_overflow` (counter).
Telemetry timing reads a monotonic clock; protocol timers still belong to the host.

## Test

```bash
cargo test --workspace --all-features                       # unit, loopback, generated echo
../../scripts/with-mobile-server.sh cargo test -p ws-proto-echo --features otel --test interop -- --include-ignored   # against Go
cargo build -p ws-proto-echo --lib --features otel --target wasm32-unknown-unknown
```
