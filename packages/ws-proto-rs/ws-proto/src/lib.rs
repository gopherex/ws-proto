//! WebSocket transport for protobuf RPC services: the Rust runtime of the `wsrpc.v1` wire protocol.
//!
//! The runtime is sans-IO. [`Session`] (client) and [`server::ServerSession`] are state machines: the host feeds
//! them the socket's events (`opened`, `receive`, `disconnected`), drains the frames they produce
//! ([`Session::poll_transmit`]) and drives deadlines with `expire(now)`. The protocol owns no socket, thread,
//! clock or runtime, so the same code runs on native targets and on `wasm32-unknown-unknown`.
//!
//! [`channel::Channel`] is the async client on top: one call machine for every method, interceptor hooks, retries
//! before commit and typed handles. `protoc-gen-ws-rs` emits typed clients and servers over it.

mod cancel;
pub mod channel;
mod failure;
pub mod server;
mod session;
mod status;
mod telemetry;
#[cfg(feature = "testing")]
pub mod testing;
mod time;
#[cfg(feature = "tokio")]
pub mod tokio;
mod wakers;

pub use ws_proto_frame as transport;

pub use cancel::{Cancel, CancelSource, Cancelled};
pub use failure::{Failure, decode_failure};
pub use session::{Call, Session, SessionEnd, SessionHandle, Transmit};
pub use status::{Code, Metadata, Status};
pub use time::Instant;

/// WebSocket subprotocol negotiated on upgrade (`Sec-WebSocket-Protocol`).
pub const SUBPROTOCOL: &str = "wsrpc.v1";

/// OPEN header carrying the caller's remaining deadline in whole milliseconds.
pub const TIMEOUT_HEADER: &str = "ws-timeout-ms";

/// Bounds of one session. Zero in `max_frame_bytes` and `max_queued_messages` means unbounded.
///
/// `max_transmit_bytes` bounds the frames ready for the socket that the host has not taken yet; past it the
/// session ends `UNAVAILABLE` (retryable), because a host that stopped draining its socket lost the connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub initial_window: u32,
    pub max_send_buffer: usize,
    pub max_frame_bytes: usize,
    pub max_queued_messages: usize,
    pub max_preopen_bytes: usize,
    pub max_retry_buffer: usize,
    pub max_transmit_bytes: usize,
    /// Server only: inbound calls of one connection whose stream is live or whose `ServerCall` is still held; an
    /// OPEN past it is reset `RESOURCE_EXHAUSTED`, so a client resetting streams at once cannot pile up handlers.
    /// Zero means unbounded.
    pub max_concurrent_streams: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            initial_window: 256 * 1024,
            max_send_buffer: 16 * 1024 * 1024,
            max_frame_bytes: 0,
            max_queued_messages: 0,
            max_preopen_bytes: 4 * 1024 * 1024,
            max_retry_buffer: 4 * 1024 * 1024,
            max_transmit_bytes: 16 * 1024 * 1024,
            max_concurrent_streams: 1000,
        }
    }
}

impl Limits {
    fn normalized(mut self) -> Self {
        if self.initial_window == 0 {
            self.initial_window = Self::default().initial_window;
        }
        self
    }
}

/// The shape of a method: how many requests and responses one call carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MethodKind {
    Unary,
    ServerStreaming,
    ClientStreaming,
    Bidi,
}

impl MethodKind {
    /// One request message, sent with the call.
    #[must_use]
    pub const fn single_request(self) -> bool {
        matches!(self, Self::Unary | Self::ServerStreaming)
    }

    /// One response message, published with the terminal status.
    #[must_use]
    pub const fn single_response(self) -> bool {
        matches!(self, Self::Unary | Self::ClientStreaming)
    }
}

/// A generated method: its path, its shape and its message types.
pub trait Method: 'static {
    type Request: prost::Message + Default + 'static;
    type Response: prost::Message + Default + 'static;
    type Kind: channel::Kind;
    const PATH: &'static str;
    const KIND: MethodKind;
}

fn lock<T>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn frame(stream_id: u32, kind: transport::Kind) -> transport::Frame {
    transport::Frame { stream_id, kind: kind as i32, ..transport::Frame::default() }
}

fn remaining_ms(deadline: Instant, now: Instant) -> u64 {
    let left = deadline.saturating_duration_since(now);
    let ms = left.as_millis();
    let ceil = if left.as_nanos().is_multiple_of(1_000_000) { ms } else { ms + 1 };
    u64::try_from(ceil).unwrap_or(u64::MAX)
}
