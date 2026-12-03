//! The server side of the protocol: [`ServerSession`] dispatches each OPEN to the handler registered for its method.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use prost::Message;
use tracing::Instrument;

use crate::session::Transmit;
use crate::telemetry::{Deferred, Observation, Observed, Side, lock};
use crate::transport::{Frame, Kind};
use crate::wakers::Wakers;
use crate::{Code, Instant, Limits, Metadata, MethodKind, SUBPROTOCOL, Status, TIMEOUT_HEADER, frame};

/// Receives every call of one method. It runs inside `receive`, so it only hands the call to a task.
pub type Handler = Arc<dyn Fn(ServerCall) + Send + Sync>;

#[derive(Debug)]
struct Inbound {
    observation: Option<Observation>,
    wire_id: u32,
    live: bool,
    kind: MethodKind,
    headers: Metadata,
    deadline: Option<Instant>,
    cancelled: bool,
    terminal: Option<Status>,
    ending: Option<Frame>,
    requests: VecDeque<Bytes>,
    responses: VecDeque<Bytes>,
    queued_in: usize,
    queued_out: usize,
    credit: i64,
    consumed: u32,
    received: bool,
    eof: bool,
    sent_header: bool,
    sent_message: bool,
    detached: bool,
    wakers: Wakers,
}

impl Inbound {
    fn readable(&self) -> bool {
        self.terminal.is_some() || self.ending.is_some() || self.eof || !self.requests.is_empty()
    }
}

struct ServerConn {
    telemetry: Deferred,
    methods: HashMap<String, (MethodKind, Handler)>,
    limits: Limits,
    open: bool,
    stopped: bool,
    out: VecDeque<Bytes>,
    out_bytes: usize,
    transmit_wakers: Wakers,
    next_call: u64,
    calls: HashMap<u64, Inbound>,
    wire: HashMap<u32, u64>,
}

impl std::fmt::Debug for ServerConn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerConn").field("open", &self.open).field("calls", &self.calls.len()).finish_non_exhaustive()
    }
}

fn end_frame(wire_id: u32, status: &Status, trailers: Metadata) -> Frame {
    Frame { status: Some(status.to_proto()), headers: trailers, ..frame(wire_id, Kind::End) }
}

fn parse_timeout(headers: &Metadata) -> Option<Duration> {
    let ms: u64 = headers.get(TIMEOUT_HEADER)?.parse().ok()?;
    (ms > 0).then(|| Duration::from_millis(ms))
}

struct Accepted {
    handler: Handler,
    id: u64,
    method: String,
    kind: MethodKind,
    headers: Metadata,
}

impl Observed for ServerConn {
    const SIDE: Side = Side::Server;

    fn deferred(&mut self) -> &mut Deferred {
        &mut self.telemetry
    }
}

impl ServerConn {
    fn transmit(&mut self, envelope: &Frame) -> bool {
        if !self.open {
            return false;
        }
        let bytes = Bytes::from(envelope.encode_to_vec());
        if bytes.len() > self.limits.max_transmit_bytes.saturating_sub(self.out_bytes) {
            self.telemetry.overflows += 1;
            self.stop(&Status::new(Code::Unavailable, "transmit backlog full"));
            return false;
        }
        self.out_bytes += bytes.len();
        self.out.push_back(bytes);
        self.transmit_wakers.wake();
        true
    }

    fn terminate(&mut self, call: u64, status: Status, mut cancelled: bool, last: Option<Frame>) {
        let Some(stream) = self.calls.get(&call) else { return };
        if stream.terminal.is_some() {
            return;
        }
        let wire_id = stream.wire_id;
        self.wire.remove(&wire_id);
        let mut status = status;
        if let Some(last) = last
            && !self.transmit(&last)
        {
            status = Status::new(Code::Unavailable, "connection closed");
            cancelled = true;
        }
        let Some(stream) = self.calls.get_mut(&call) else { return };
        stream.live = false;
        if let Some(observation) = stream.observation.take() {
            self.telemetry.completed.push((observation, status.code));
        }
        stream.terminal = Some(status);
        stream.ending = None;
        stream.responses.clear();
        stream.requests.clear();
        stream.queued_in = 0;
        stream.queued_out = 0;
        if cancelled {
            stream.cancelled = true;
        }
        stream.wakers.wake();
        if stream.detached {
            self.calls.remove(&call);
        }
    }

    fn stop(&mut self, status: &Status) {
        if self.stopped {
            return;
        }
        self.stopped = true;
        self.open = false;
        self.out.clear();
        self.out_bytes = 0;
        let live: Vec<u64> = self.wire.values().copied().collect();
        for call in live {
            self.terminate(call, status.clone(), true, None);
        }
        self.transmit_wakers.wake();
    }

    fn abort(&mut self, call: u64, status: Status) {
        let Some(stream) = self.calls.get(&call) else { return };
        let last = end_frame(stream.wire_id, &status, Metadata::new());
        self.terminate(call, status, true, Some(last));
    }

    fn pump(&mut self, call: u64) {
        loop {
            let Some(stream) = self.calls.get_mut(&call) else { return };
            if stream.terminal.is_some() || stream.credit <= 0 {
                break;
            }
            let Some(payload) = stream.responses.pop_front() else { break };
            stream.credit -= i64::try_from(payload.len()).unwrap_or(i64::MAX);
            stream.queued_out -= payload.len();
            let envelope = Frame { payload, ..frame(stream.wire_id, Kind::Msg) };
            if !self.transmit(&envelope) {
                break;
            }
        }
        let Some(stream) = self.calls.get_mut(&call) else { return };
        if stream.terminal.is_none()
            && stream.responses.is_empty()
            && let Some(ending) = stream.ending.take()
        {
            let status = Status::from_proto(ending.status.as_ref());
            self.terminate(call, status, false, Some(ending));
        }
    }

    fn accept(&mut self, envelope: Frame, now: Instant) -> Option<Accepted> {
        let wire_id = envelope.stream_id;
        if wire_id == 0 {
            return None;
        }
        if let Some(&duplicate) = self.wire.get(&wire_id) {
            self.abort(duplicate, Status::new(Code::InvalidArgument, "duplicate OPEN"));
            return None;
        }
        let Some((kind, handler)) = self.methods.get(&envelope.method).cloned() else {
            let status = Status::new(Code::Unimplemented, format!("unknown method {}", envelope.method));
            self.transmit(&end_frame(wire_id, &status, Metadata::new()));
            return None;
        };
        if self.limits.max_concurrent_streams != 0 && self.calls.len() >= self.limits.max_concurrent_streams {
            let status = Status::new(Code::ResourceExhausted, "max concurrent streams exceeded");
            let reset = Frame { status: Some(status.to_proto()), ..frame(wire_id, Kind::Rst) };
            self.transmit(&reset);
            return None;
        }
        let deadline = parse_timeout(&envelope.headers).map(|timeout| now.saturating_add(timeout));
        let call = self.next_call;
        self.next_call += 1;
        let accepted = Accepted { handler, id: call, method: envelope.method, kind, headers: envelope.headers.clone() };
        self.calls.insert(
            call,
            Inbound {
                observation: None,
                wire_id,
                live: true,
                kind,
                headers: envelope.headers,
                deadline,
                cancelled: false,
                terminal: None,
                ending: None,
                requests: VecDeque::new(),
                responses: VecDeque::new(),
                queued_in: 0,
                queued_out: 0,
                credit: i64::from(self.limits.initial_window),
                consumed: 0,
                received: false,
                eof: false,
                sent_header: false,
                sent_message: false,
                detached: false,
                wakers: Wakers::default(),
            },
        );
        self.wire.insert(wire_id, call);
        Some(accepted)
    }

    fn receive(&mut self, envelope: Frame, now: Instant) -> Option<Accepted> {
        if envelope.kind == Kind::Open as i32 {
            return self.accept(envelope, now);
        }
        let &call = self.wire.get(&envelope.stream_id)?;
        let initial_window = self.limits.initial_window as usize;
        let max_queued = self.limits.max_queued_messages;
        let stream = self.calls.get_mut(&call)?;
        match Kind::try_from(envelope.kind) {
            Ok(Kind::Msg) => {
                if stream.ending.is_some() {
                    return None;
                }
                if stream.eof || (stream.kind.single_request() && stream.received) {
                    self.abort(call, Status::new(Code::InvalidArgument, "unexpected request message"));
                    return None;
                }
                if stream.queued_in >= initial_window || (max_queued != 0 && stream.requests.len() >= max_queued) {
                    self.telemetry.overflows += 1;
                    self.abort(call, Status::new(Code::ResourceExhausted, "request backlog full"));
                    return None;
                }
                stream.received = true;
                stream.queued_in += envelope.payload.len();
                stream.requests.push_back(envelope.payload);
                stream.wakers.wake();
            }
            Ok(Kind::HalfClose) => {
                if stream.kind.single_request() && !stream.received {
                    self.abort(call, Status::new(Code::InvalidArgument, "missing request"));
                    return None;
                }
                stream.eof = true;
                stream.wakers.wake();
            }
            Ok(Kind::WindowUpdate) => {
                stream.credit = (stream.credit + i64::from(envelope.window)).min(i64::from(u32::MAX));
                self.pump(call);
            }
            Ok(Kind::Rst) => {
                let mut status = Status::from_proto(envelope.status.as_ref());
                if status.code == Code::Ok {
                    status.code = Code::Cancelled;
                }
                self.terminate(call, status, true, None);
            }
            _ => {}
        }
        None
    }
}

/// The server side of one WebSocket connection. Dropping it ends every call with `CANCELLED`.
#[derive(Debug)]
pub struct ServerSession {
    conn: Arc<Mutex<ServerConn>>,
}

impl ServerSession {
    #[must_use]
    pub fn new(limits: Limits) -> Self {
        Self {
            conn: Arc::new(Mutex::new(ServerConn {
                telemetry: Deferred::default(),
                methods: HashMap::new(),
                limits: limits.normalized(),
                open: false,
                stopped: false,
                out: VecDeque::new(),
                out_bytes: 0,
                transmit_wakers: Wakers::default(),
                next_call: 1,
                calls: HashMap::new(),
                wire: HashMap::new(),
            })),
        }
    }

    /// Returns `false` for an empty or duplicate path.
    pub fn register(&self, path: impl Into<String>, kind: MethodKind, handler: Handler) -> bool {
        let path = path.into();
        if path.is_empty() {
            return false;
        }
        let mut conn = lock(&self.conn);
        if conn.methods.contains_key(&path) {
            return false;
        }
        conn.methods.insert(path, (kind, handler));
        true
    }

    pub fn opened(&self, protocol: &str) {
        let mut conn = lock(&self.conn);
        if conn.stopped {
            return;
        }
        if protocol == SUBPROTOCOL {
            conn.open = true;
        } else {
            conn.stop(&Status::new(Code::Unavailable, "expected wsrpc.v1"));
        }
    }

    pub fn disconnected(&self) {
        lock(&self.conn).stop(&Status::new(Code::Unavailable, "connection lost"));
    }

    #[must_use]
    pub fn is_open(&self) -> bool {
        lock(&self.conn).open
    }

    /// Feeds one WebSocket message; a new call's handler runs before this returns.
    pub fn receive(&self, message: &[u8], now: Instant) {
        let accepted = {
            let mut conn = lock(&self.conn);
            if !conn.open {
                return;
            }
            if conn.limits.max_frame_bytes != 0 && message.len() > conn.limits.max_frame_bytes {
                conn.telemetry.overflows += 1;
                conn.stop(&Status::new(Code::ResourceExhausted, "incoming frame too large"));
                return;
            }
            let Ok(envelope) = Frame::decode(message) else { return };
            conn.receive(envelope, now)
        };
        let Some(accepted) = accepted else { return };
        let observation = Observation::start(Side::Server, &accepted.method, accepted.kind, &accepted.headers);
        let span = observation.span();
        let completed = match lock(&self.conn).calls.get_mut(&accepted.id) {
            Some(stream) if stream.terminal.is_none() => {
                stream.observation = Some(observation);
                None
            }
            Some(stream) => Some((observation, stream.terminal.as_ref().map_or(Code::Unknown, |s| s.code))),
            None => Some((observation, Code::Cancelled)),
        };
        if let Some((observation, code)) = completed {
            observation.finish(code);
        }
        span.in_scope(|| {
            (accepted.handler)(ServerCall { conn: Arc::clone(&self.conn), id: accepted.id, finished: false });
        });
    }

    pub fn expire(&self, now: Instant) {
        let mut conn = lock(&self.conn);
        let expired: Vec<u64> = conn
            .wire
            .values()
            .copied()
            .filter(|call| conn.calls.get(call).and_then(|s| s.deadline).is_some_and(|deadline| deadline <= now))
            .collect();
        for call in expired {
            conn.abort(call, Status::new(Code::DeadlineExceeded, "deadline exceeded"));
        }
    }

    #[must_use]
    pub fn next_deadline(&self) -> Option<Instant> {
        let conn = lock(&self.conn);
        conn.wire.values().filter_map(|call| conn.calls.get(call).and_then(|s| s.deadline)).min()
    }

    #[must_use]
    pub fn take_transmit(&self) -> Transmit {
        let mut conn = lock(&self.conn);
        if let Some(bytes) = conn.out.pop_front() {
            conn.out_bytes -= bytes.len();
            return Transmit::Frame(bytes);
        }
        if conn.stopped { Transmit::Closed } else { Transmit::Idle }
    }

    /// The next message for the socket; `None` once the session stopped and the socket should close.
    pub fn poll_transmit(&self, cx: &mut Context<'_>) -> Poll<Option<Bytes>> {
        let mut conn = lock(&self.conn);
        if let Some(bytes) = conn.out.pop_front() {
            conn.out_bytes -= bytes.len();
            return Poll::Ready(Some(bytes));
        }
        if conn.stopped {
            return Poll::Ready(None);
        }
        conn.transmit_wakers.register(cx.waker());
        Poll::Pending
    }
}

impl Drop for ServerSession {
    fn drop(&mut self) {
        lock(&self.conn).stop(&Status::new(Code::Cancelled, "session destroyed"));
    }
}

/// One inbound call. Dropping it before [`ServerCall::finish`] ends the call with `INTERNAL`.
#[derive(Debug)]
pub struct ServerCall {
    conn: Arc<Mutex<ServerConn>>,
    id: u64,
    finished: bool,
}

impl ServerCall {
    /// Runs an async handler inside this call's span on every poll.
    pub fn instrument<F, Fut>(self, handler: F) -> impl Future<Output = Fut::Output>
    where
        F: FnOnce(Self) -> Fut,
        Fut: Future,
    {
        let span = lock(&self.conn)
            .calls
            .get(&self.id)
            .and_then(|s| s.observation.as_ref())
            .map_or_else(tracing::Span::none, Observation::span);
        handler(self).instrument(span)
    }

    fn with<R>(&self, f: impl FnOnce(&Inbound) -> R) -> Option<R> {
        lock(&self.conn).calls.get(&self.id).map(f)
    }

    #[must_use]
    pub fn headers(&self) -> Metadata {
        self.with(|s| s.headers.clone()).unwrap_or_default()
    }

    #[must_use]
    pub fn deadline(&self) -> Option<Instant> {
        self.with(|s| s.deadline).flatten()
    }

    /// Completes when the client reset the call or the connection ended.
    pub fn cancelled(&self) -> impl Future<Output = ()> + Send + 'static {
        let conn = Arc::clone(&self.conn);
        let id = self.id;
        std::future::poll_fn(move |cx| {
            let mut conn = lock(&conn);
            let Some(stream) = conn.calls.get_mut(&id) else { return Poll::Ready(()) };
            if stream.cancelled {
                return Poll::Ready(());
            }
            stream.wakers.register(cx.waker());
            Poll::Pending
        })
    }

    /// The next request; `Ok(None)` after the client's half-close.
    pub fn read(&self) -> impl Future<Output = Result<Option<Bytes>, Status>> + Send + '_ {
        std::future::poll_fn(move |cx| {
            let mut conn = lock(&self.conn);
            let threshold = (conn.limits.initial_window / 2).max(1);
            let Some(stream) = conn.calls.get_mut(&self.id) else {
                return Poll::Ready(Err(Status::new(Code::Internal, "call state missing")));
            };
            if !stream.readable() {
                stream.wakers.register(cx.waker());
                return Poll::Pending;
            }
            if let Some(terminal) = &stream.terminal
                && terminal.code != Code::Ok
            {
                return Poll::Ready(Err(terminal.clone()));
            }
            if stream.requests.is_empty() || stream.ending.is_some() {
                return Poll::Ready(Ok(None));
            }
            let Some(bytes) = stream.requests.pop_front() else { return Poll::Ready(Ok(None)) };
            stream.queued_in -= bytes.len();
            stream.consumed = stream.consumed.saturating_add(u32::try_from(bytes.len()).unwrap_or(u32::MAX));
            if stream.consumed >= threshold {
                let window = std::mem::take(&mut stream.consumed);
                let update = Frame { window, ..frame(stream.wire_id, Kind::WindowUpdate) };
                conn.transmit(&update);
            }
            Poll::Ready(Ok(Some(bytes)))
        })
    }

    /// Sends the leading response headers, at most once and before the first message.
    ///
    /// # Errors
    /// `FAILED_PRECONDITION` once headers, a message or the end went out; the terminal status of a failed call.
    pub fn send_headers(&self, headers: Metadata) -> Result<(), Status> {
        let mut conn = lock(&self.conn);
        let stopped = conn.stopped;
        let Some(stream) = conn.calls.get_mut(&self.id) else {
            return Err(Status::new(Code::FailedPrecondition, "response headers already closed"));
        };
        if let Some(terminal) = &stream.terminal
            && terminal.code != Code::Ok
        {
            return Err(terminal.clone());
        }
        if stopped || stream.terminal.is_some() || stream.ending.is_some() || stream.sent_header || stream.sent_message
        {
            return Err(Status::new(Code::FailedPrecondition, "response headers already closed"));
        }
        stream.sent_header = true;
        let envelope = Frame { headers, ..frame(stream.wire_id, Kind::Header) };
        if conn.transmit(&envelope) { Ok(()) } else { Err(Status::new(Code::Unavailable, "connection closed")) }
    }

    /// Queues one response; it leaves as flow-control credit allows.
    ///
    /// # Errors
    /// `RESOURCE_EXHAUSTED` when the backlog is full (the call ends), `FAILED_PRECONDITION` after the end.
    pub fn write(&self, message: Bytes) -> Result<(), Status> {
        let mut conn = lock(&self.conn);
        let stopped = conn.stopped;
        let limits = conn.limits;
        let Some(stream) = conn.calls.get_mut(&self.id) else {
            return Err(Status::new(Code::FailedPrecondition, "response side closed"));
        };
        if let Some(terminal) = &stream.terminal
            && terminal.code != Code::Ok
        {
            return Err(terminal.clone());
        }
        if stopped
            || stream.terminal.is_some()
            || stream.ending.is_some()
            || (stream.sent_message && stream.kind.single_response())
        {
            return Err(Status::new(Code::FailedPrecondition, "response side closed"));
        }
        let backlog = stream.credit <= 0
            && message.len() > limits.max_send_buffer - stream.queued_out.min(limits.max_send_buffer);
        if backlog || (limits.max_queued_messages != 0 && stream.responses.len() >= limits.max_queued_messages) {
            conn.telemetry.overflows += 1;
            let status = Status::new(Code::ResourceExhausted, "response backlog full");
            conn.abort(self.id, status.clone());
            return Err(status);
        }
        stream.sent_message = true;
        stream.queued_out += message.len();
        stream.responses.push_back(message);
        conn.pump(self.id);
        match conn.calls.get(&self.id).and_then(|s| s.terminal.clone()) {
            Some(terminal) if terminal.code != Code::Ok => Err(terminal),
            _ => Ok(()),
        }
    }

    /// Ends the call once the queued responses went out. A single-response method without one ends `INTERNAL`.
    pub fn finish(mut self, status: Status, trailers: Metadata) {
        self.finished = true;
        let mut conn = lock(&self.conn);
        let Some(stream) = conn.calls.get_mut(&self.id) else { return };
        if stream.terminal.is_some() || stream.ending.is_some() {
            return;
        }
        let status = if stream.kind.single_response() && !stream.sent_message && status.code == Code::Ok {
            Status::new(Code::Internal, "missing response")
        } else {
            status
        };
        stream.ending = Some(end_frame(stream.wire_id, &status, trailers));
        stream.wakers.wake();
        conn.pump(self.id);
    }

    /// Ends the call at once with `status`, dropping queued responses.
    pub fn abort(mut self, status: Status) {
        self.finished = true;
        lock(&self.conn).abort(self.id, status);
    }
}

impl Drop for ServerCall {
    fn drop(&mut self) {
        let mut conn = lock(&self.conn);
        if !self.finished {
            conn.abort(self.id, Status::new(Code::Internal, "handler dropped the call"));
        }
        let Some(stream) = conn.calls.get_mut(&self.id) else { return };
        stream.detached = true;
        if stream.terminal.is_some() {
            conn.calls.remove(&self.id);
        }
    }
}

/// Runs a handler task; the host's executor behind it must accept `Send` futures.
pub type Spawn = Arc<dyn Fn(std::pin::Pin<Box<dyn Future<Output = ()> + Send>>) + Send + Sync>;

/// A [`ServerCall`] of method `M`: requests decode to `M::Request`, responses encode from `M::Response`.
#[derive(Debug)]
pub struct Typed<M> {
    call: ServerCall,
    method: std::marker::PhantomData<fn() -> M>,
}

impl<M: crate::Method> Typed<M> {
    #[must_use]
    pub fn new(call: ServerCall) -> Self {
        Self { call, method: std::marker::PhantomData }
    }

    #[must_use]
    pub fn headers(&self) -> Metadata {
        self.call.headers()
    }

    #[must_use]
    pub fn deadline(&self) -> Option<Instant> {
        self.call.deadline()
    }

    pub fn cancelled(&self) -> impl Future<Output = ()> + Send + 'static {
        self.call.cancelled()
    }

    /// The next request; `Ok(None)` after the client's half-close.
    ///
    /// # Errors
    /// The terminal status of a failed call; `INVALID_ARGUMENT` for bytes that do not decode.
    pub async fn read(&self) -> Result<Option<M::Request>, Status> {
        match self.call.read().await? {
            Some(bytes) => M::Request::decode(bytes)
                .map(Some)
                .map_err(|_| Status::new(Code::InvalidArgument, "invalid protobuf request")),
            None => Ok(None),
        }
    }

    /// # Errors
    /// As [`ServerCall::send_headers`].
    pub fn send_headers(&self, headers: Metadata) -> Result<(), Status> {
        self.call.send_headers(headers)
    }

    /// # Errors
    /// As [`ServerCall::write`].
    pub fn write(&self, response: &M::Response) -> Result<(), Status> {
        self.call.write(Bytes::from(response.encode_to_vec()))
    }

    pub fn finish(self, status: Status, trailers: Metadata) {
        self.call.finish(status, trailers);
    }

    pub fn abort(self, status: Status) {
        self.call.abort(status);
    }

    /// Ends the call with the handler's result: the response and `OK`, or the error status.
    pub fn respond(self, result: Result<M::Response, Status>) {
        match result.and_then(|response| self.write(&response)) {
            Ok(()) => self.finish(Status::ok(), Metadata::new()),
            Err(status) => self.abort(status),
        }
    }

    #[must_use]
    pub fn into_raw(self) -> ServerCall {
        self.call
    }
}
