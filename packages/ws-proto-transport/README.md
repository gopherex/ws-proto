# @gopherex/ws-proto-transport

WebSocket multiplexing transport for protobuf RPC services — the TypeScript
client runtime of [ws-proto](https://github.com/gopherex/ws-proto). Generated
clients (`protoc-gen-ws-es`) run unary and streaming RPCs over one multiplexed
WebSocket; see the [repo README](../../README.md) for the wire model, codegen,
usage, and interceptors.

Request half-close preserves flow-control ordering: `closeSend()` waits for
accepted messages to leave the send queue before emitting a single `HALF_CLOSE`.
Further sends are ignored. Cancellation or a terminal response discards messages
still waiting for send credit and the pending half-close.

## Liveness and redial

A browser page cannot see WebSocket ping frames, so a half-open socket (a device
that slept, a Wi-Fi handover, a frozen page) stays "connected" until TCP gives
up. Three transport controls cover it:

```ts
const transport = new WsTransport(url, {
  reconnect: true,
  // Probe the peer after 30s of silence; drop it when nothing answers within 10s.
  heartbeat: { idleMs: 30_000, timeoutMs: 10_000 },
});
// On device wake, pageshow from the back/forward cache, resume, or online:
transport.reconnectNow();
// When the server refused with a retry hint:
transport.retryAfter(retryAfterMs);
```

- **`heartbeat`** (off by default) sends a connection-level `PING` when no frame
  has arrived for `idleMs`. Any inbound frame counts as an answer. When nothing
  arrives within `timeoutMs`, in-flight streams fail with `CODE_UNAVAILABLE`
  ("heartbeat timeout") and, with `reconnect`, the transport redials per backoff.
  The server must answer the probe, as the Go server does since ws-proto 1.17.3;
  an older server ignores it, so the client would keep dropping the connection.
- **`reconnectNow()`** abandons the current socket even while it looks connected:
  its streams fail with `CODE_UNAVAILABLE` and a new socket is dialed at once,
  ignoring backoff and any requested retry delay. A paused transport drops its
  socket and stays paused until `resume()`. `retryNow()` only shortens a pending
  backoff; it does nothing while connected. No-op for `fromSocket` transports.
- **`retryAfter(ms)`** holds the next redial for at least `ms`, plus up to 20%
  jitter so clients do not return in step. It moves a pending redial, schedules
  one on a disconnected transport, and otherwise applies to the next drop. It is
  used once; `retryNow()` and `reconnectNow()` ignore it.

## Tracing

`tracingInterceptor` opens one CLIENT span per RPC, named by its route, with
`rpc.system` (`ws-proto`), `rpc.service`, `rpc.method` and, at the end,
`rpc.status_code`. It puts the span's W3C `traceparent`/`tracestate` on OPEN
with the globally registered propagator, so the server's span continues the
client's; a `traceparent` the caller supplied is left alone. A streaming span
ends when the response iteration completes, fails, or is left early. Every
status other than OK and CANCELLED marks the span as an error.

```ts
import { tracingInterceptor } from "@gopherex/ws-proto-transport";

new WsTransport(url, { interceptors: [tracingInterceptor()] });
```

The application supplies the tracer provider and the propagator through
`@opentelemetry/api`; without them no span is recorded and no header is added.
The transport also forwards the W3C context of the active span on every OPEN,
with or without this interceptor.

## Browser sockets

Pass a native `WebSocket` directly to `WsTransport.fromSocket()` or return it
from `WsTransportOptions.createSocket`; no cast or adapter is needed. The mux
writes binary frames backed by `ArrayBuffer`, as required by the DOM socket.

## Stream teardown contract

Guaranteed on **every** terminal stream event (clean END, error END, RST,
abort, deadline, connection loss, deliberate close) and pinned by the invariant
test suite:

1. **A terminal read-side event finishes the whole call.** Response iteration
   settles and `trailer` is populated; the write side is force-finished.
2. **The transport never waits on the caller's request source.** An infinite,
   mostly idle source (long-lived bidi sync) is a supported pattern. On a
   terminal event the transport finalizes the source via its iterator
   `return()` — queued per the async generator protocol, it runs as soon as the
   source's pending `await` settles — instead of waiting for it to yield.
3. **The read-side error wins.** If both sides fail, the root cause (e.g.
   `CODE_UNAVAILABLE` "connection lost") is surfaced; a request-source error
   surfaces only when the read side ended cleanly.
4. **A dead transport is observable.** "Not yet open" buffers frames and
   flushes on open; "gone for good" fails new streams immediately with the
   terminal error and releases all buffered frames and stream registrations.
   A send into the void can never look successful.
5. **No teardown path blocks unboundedly.** Trailers resolve on every terminal
   path.

## Testing

`FakeSocket` (exported) drives the transport without networking: it captures
outbound frames, injects inbound frames (`inject`), arbitrary bytes
(`injectRaw`), and simulates hard connection loss (`error()` / browser-style
`drop()`). The lifecycle suite in `test/` formulates invariants once and runs
them across all RPC shapes and socket states with explicit hang detection.
