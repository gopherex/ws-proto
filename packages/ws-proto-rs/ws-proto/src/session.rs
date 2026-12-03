use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};

use bytes::Bytes;
use prost::Message;

use crate::telemetry::{Deferred, Observed, Side, lock};
use crate::transport::{Frame, Kind};
use crate::wakers::Wakers;
use crate::{Code, Instant, Limits, Metadata, MethodKind, SUBPROTOCOL, Status, TIMEOUT_HEADER, frame, remaining_ms};

/// How a session ended. `retryable` is set when the transport went away, not when the peer refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionEnd {
    pub status: Status,
    pub retryable: bool,
}

/// What the host should do with its socket next.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Transmit {
    /// Send this binary message.
    Frame(Bytes),
    /// Nothing to send now.
    Idle,
    /// The session ended: close the socket.
    Closed,
}

#[derive(Debug)]
struct Stream {
    wire_id: u32,
    kind: MethodKind,
    live: bool,
    opened: bool,
    closing: bool,
    half_closed: bool,
    leading: bool,
    received_response: bool,
    terminal: Option<Status>,
    deadline: Option<Instant>,
    headers: Metadata,
    trailers: Metadata,
    incoming: VecDeque<Bytes>,
    incoming_bytes: usize,
    outgoing: VecDeque<Bytes>,
    outgoing_bytes: usize,
    credit: i64,
    consumed: u32,
    wakers: Wakers,
}

impl Stream {
    fn new(kind: MethodKind, deadline: Option<Instant>) -> Self {
        Self {
            wire_id: 0,
            kind,
            live: false,
            opened: false,
            closing: false,
            half_closed: false,
            leading: false,
            received_response: false,
            terminal: None,
            deadline,
            headers: Metadata::new(),
            trailers: Metadata::new(),
            incoming: VecDeque::new(),
            incoming_bytes: 0,
            outgoing: VecDeque::new(),
            outgoing_bytes: 0,
            credit: 0,
            consumed: 0,
            wakers: Wakers::default(),
        }
    }

    fn single(&self) -> bool {
        self.kind.single_response()
    }

    fn set_terminal(&mut self, status: Status, discard: bool) {
        let failed = status.code != Code::Ok;
        self.terminal = Some(status);
        self.outgoing.clear();
        self.outgoing_bytes = 0;
        if discard || (self.single() && failed) {
            self.incoming.clear();
            self.incoming_bytes = 0;
        }
    }

    fn notify_finished(&mut self) {
        self.leading = true;
        self.wakers.wake();
    }

    fn finish(&mut self, status: Status, discard: bool) {
        if self.terminal.is_some() {
            return;
        }
        self.set_terminal(status, discard);
        self.notify_finished();
    }
}

#[derive(Debug)]
struct Conn {
    telemetry: Deferred,
    limits: Limits,
    open: bool,
    end: Option<SessionEnd>,
    pending: VecDeque<Frame>,
    pending_bytes: usize,
    credit_blocked_before_open: usize,
    out: VecDeque<Bytes>,
    out_bytes: usize,
    transmit_wakers: Wakers,
    end_wakers: Wakers,
    deadline_generation: u64,
    deadline_wakers: Wakers,
    next_wire: u64,
    next_call: u64,
    calls: HashMap<u64, Stream>,
    wire: HashMap<u32, u64>,
}

fn msg_frame(wire_id: u32, payload: Bytes) -> Frame {
    Frame { payload, ..frame(wire_id, Kind::Msg) }
}

fn status_frame(wire_id: u32, kind: Kind, status: &Status) -> Frame {
    Frame { status: Some(status.to_proto()), ..frame(wire_id, kind) }
}

impl Observed for Conn {
    const SIDE: Side = Side::Client;

    fn deferred(&mut self) -> &mut Deferred {
        &mut self.telemetry
    }
}

impl Conn {
    fn new(limits: Limits) -> Self {
        Self {
            telemetry: Deferred::default(),
            limits: limits.normalized(),
            open: false,
            end: None,
            pending: VecDeque::new(),
            pending_bytes: 0,
            credit_blocked_before_open: 0,
            out: VecDeque::new(),
            out_bytes: 0,
            transmit_wakers: Wakers::default(),
            end_wakers: Wakers::default(),
            deadline_generation: 0,
            deadline_wakers: Wakers::default(),
            next_wire: 1,
            next_call: 1,
            calls: HashMap::new(),
            wire: HashMap::new(),
        }
    }

    fn stop(&mut self, status: &Status, retryable: bool) {
        if self.end.is_some() {
            return;
        }
        self.end = Some(SessionEnd { status: status.clone(), retryable });
        self.pending.clear();
        self.pending_bytes = 0;
        self.credit_blocked_before_open = 0;
        self.out.clear();
        self.out_bytes = 0;
        self.open = false;
        for (_, call) in self.wire.drain() {
            if let Some(stream) = self.calls.get_mut(&call) {
                stream.live = false;
                stream.finish(status.clone(), false);
            }
        }
        self.transmit_wakers.wake();
        self.end_wakers.wake();
        self.deadline_wakers.wake();
    }

    fn fits_before_open(&mut self, bytes: usize) -> bool {
        let used = self.pending_bytes + self.credit_blocked_before_open;
        if bytes <= self.limits.max_preopen_bytes.saturating_sub(used) {
            return true;
        }
        self.telemetry.overflows += 1;
        self.stop(&Status::new(Code::Unavailable, "send buffer overflow before connect"), false);
        false
    }

    fn transmit(&mut self, envelope: Frame) -> bool {
        if self.end.is_some() {
            return false;
        }
        if self.open {
            let bytes = Bytes::from(envelope.encode_to_vec());
            if bytes.len() > self.limits.max_transmit_bytes.saturating_sub(self.out_bytes) {
                self.telemetry.overflows += 1;
                self.stop(&Status::new(Code::Unavailable, "transmit backlog full"), true);
                return false;
            }
            self.out_bytes += bytes.len();
            self.out.push_back(bytes);
            self.transmit_wakers.wake();
            return true;
        }
        let size = envelope.encoded_len();
        if !self.fits_before_open(size) {
            return false;
        }
        self.pending_bytes += size;
        self.pending.push_back(envelope);
        true
    }

    fn flush(&mut self, now: Instant) {
        self.credit_blocked_before_open = 0;
        self.open = true;
        let pending = std::mem::take(&mut self.pending);
        self.pending_bytes = 0;
        for mut envelope in pending {
            let Some(&call) = self.wire.get(&envelope.stream_id) else {
                if envelope.kind == Kind::Rst as i32 {
                    self.transmit(envelope);
                }
                continue;
            };
            if envelope.kind == Kind::Open as i32 {
                let Some(stream) = self.calls.get_mut(&call) else { continue };
                if let Some(deadline) = stream.deadline {
                    let left = remaining_ms(deadline, now);
                    if left == 0 {
                        self.reset(call, Status::new(Code::DeadlineExceeded, "deadline exceeded"));
                        continue;
                    }
                    envelope.headers.insert(TIMEOUT_HEADER.to_owned(), left.to_string());
                }
                stream.opened = true;
            }
            if !self.transmit(envelope) {
                break;
            }
        }
    }

    fn reset(&mut self, call: u64, status: Status) {
        let Some(stream) = self.calls.get_mut(&call) else { return };
        if stream.terminal.is_some() || !stream.live {
            return;
        }
        stream.live = false;
        let wire_id = stream.wire_id;
        let blocked: usize = if self.open {
            0
        } else {
            stream.outgoing.iter().map(|payload| msg_frame(wire_id, payload.clone()).encoded_len()).sum()
        };
        stream.set_terminal(status, true);
        let opened = stream.opened;
        let rst = stream.terminal.clone();
        self.wire.remove(&wire_id);
        self.credit_blocked_before_open = self.credit_blocked_before_open.saturating_sub(blocked);
        let before = self.pending.len();
        if before > 0 {
            let mut removed = 0;
            self.pending.retain(|queued| {
                let keep = queued.stream_id != wire_id;
                if !keep {
                    removed += queued.encoded_len();
                }
                keep
            });
            self.pending_bytes -= removed;
        }
        if opened
            && self.end.is_none()
            && let Some(status) = rst
        {
            self.transmit(status_frame(wire_id, Kind::Rst, &status));
        }
        if let Some(stream) = self.calls.get_mut(&call) {
            stream.notify_finished();
        }
    }

    fn consumed(&mut self, call: u64, count: usize) {
        let threshold = (self.limits.initial_window / 2).max(1);
        let Some(stream) = self.calls.get_mut(&call) else { return };
        stream.consumed = stream.consumed.saturating_add(u32::try_from(count).unwrap_or(u32::MAX));
        if stream.consumed < threshold {
            return;
        }
        let window = std::mem::take(&mut stream.consumed);
        let update = Frame { window, ..frame(stream.wire_id, Kind::WindowUpdate) };
        self.transmit(update);
    }

    fn pump(&mut self, call: u64) {
        loop {
            let Some(stream) = self.calls.get_mut(&call) else { return };
            if stream.terminal.is_some() || stream.credit <= 0 {
                break;
            }
            let Some(payload) = stream.outgoing.pop_front() else { break };
            stream.outgoing_bytes -= payload.len();
            stream.credit -= i64::try_from(payload.len()).unwrap_or(i64::MAX);
            let wire_id = stream.wire_id;
            if !self.transmit(msg_frame(wire_id, payload)) {
                return;
            }
        }
        let Some(stream) = self.calls.get_mut(&call) else { return };
        if stream.terminal.is_none() && stream.closing && !stream.half_closed && stream.outgoing.is_empty() {
            stream.half_closed = true;
            let wire_id = stream.wire_id;
            self.transmit(frame(wire_id, Kind::HalfClose));
        }
    }

    fn take_transmit(&mut self) -> Transmit {
        if let Some(bytes) = self.out.pop_front() {
            self.out_bytes -= bytes.len();
            return Transmit::Frame(bytes);
        }
        if self.end.is_some() { Transmit::Closed } else { Transmit::Idle }
    }

    fn start(
        &mut self,
        path: &str,
        kind: MethodKind,
        mut headers: Metadata,
        deadline: Option<Instant>,
        now: Instant,
    ) -> u64 {
        let call = self.next_call;
        self.next_call += 1;
        let mut stream = Stream::new(kind, deadline);
        if let Some(end) = &self.end {
            stream.finish(end.status.clone(), true);
            self.calls.insert(call, stream);
            return call;
        }
        let Ok(wire_id) = u32::try_from(self.next_wire) else {
            stream.finish(Status::new(Code::ResourceExhausted, "stream ids exhausted"), true);
            self.calls.insert(call, stream);
            return call;
        };
        if let Some(deadline) = deadline {
            let left = remaining_ms(deadline, now);
            if left == 0 {
                stream.finish(Status::new(Code::DeadlineExceeded, "deadline exceeded"), true);
                self.calls.insert(call, stream);
                return call;
            }
            headers.insert(TIMEOUT_HEADER.to_owned(), left.to_string());
        }
        self.next_wire += 2;
        if deadline.is_some() {
            self.deadline_generation += 1;
            self.deadline_wakers.wake();
        }
        stream.wire_id = wire_id;
        stream.live = true;
        stream.credit = i64::from(self.limits.initial_window);
        stream.opened = self.open;
        self.calls.insert(call, stream);
        self.wire.insert(wire_id, call);
        let open = Frame { method: path.to_owned(), headers, ..frame(wire_id, Kind::Open) };
        self.transmit(open);
        call
    }

    fn receive(&mut self, message: &[u8]) {
        if !self.open {
            return;
        }
        if self.limits.max_frame_bytes != 0 && message.len() > self.limits.max_frame_bytes {
            self.telemetry.overflows += 1;
            self.stop(&Status::new(Code::ResourceExhausted, "incoming frame too large"), false);
            return;
        }
        let Ok(envelope) = Frame::decode(message) else { return };
        if envelope.kind == Kind::ConnEnd as i32 && envelope.stream_id == 0 {
            let mut status = Status::from_proto(envelope.status.as_ref());
            if status.code == Code::Ok {
                status = Status::new(Code::Unavailable, "server ended connection");
            }
            self.stop(&status, false);
            return;
        }
        let Some(&call) = self.wire.get(&envelope.stream_id) else { return };
        let initial_window = self.limits.initial_window as usize;
        let max_queued = self.limits.max_queued_messages;
        let Some(stream) = self.calls.get_mut(&call) else { return };
        match Kind::try_from(envelope.kind) {
            Ok(Kind::Header) => {
                if !stream.leading {
                    stream.headers.extend(envelope.headers);
                }
                stream.received_response = true;
                stream.leading = true;
                stream.wakers.wake();
            }
            Ok(Kind::WindowUpdate) => {
                stream.credit = (stream.credit + i64::from(envelope.window)).min(i64::from(u32::MAX));
                self.pump(call);
            }
            Ok(Kind::Msg) => {
                stream.received_response = true;
                if stream.terminal.is_some() {
                    stream.wakers.wake();
                    return;
                }
                let size = envelope.payload.len();
                if stream.kind == MethodKind::ClientStreaming {
                    stream.incoming.clear();
                    stream.incoming_bytes = 0;
                }
                if stream.kind == MethodKind::Unary && !stream.incoming.is_empty() {
                    self.reset(call, Status::new(Code::Internal, "multiple unary responses"));
                    return;
                }
                if stream.incoming_bytes >= initial_window || (max_queued != 0 && stream.incoming.len() >= max_queued) {
                    self.telemetry.overflows += 1;
                    self.reset(call, Status::new(Code::ResourceExhausted, "receive backlog full"));
                    return;
                }
                stream.incoming_bytes += size;
                stream.incoming.push_back(envelope.payload);
                stream.leading = true;
                let single = stream.single();
                stream.wakers.wake();
                if single {
                    self.consumed(call, size);
                }
            }
            Ok(kind @ (Kind::Rst | Kind::End)) => {
                self.wire.remove(&envelope.stream_id);
                stream.live = false;
                stream.trailers.extend(envelope.headers);
                let mut status = Status::from_proto(envelope.status.as_ref());
                if kind == Kind::Rst && status.code == Code::Ok {
                    status.code = Code::Cancelled;
                    if status.message.is_empty() {
                        "peer reset stream".clone_into(&mut status.message);
                    }
                }
                if stream.single() && status.code == Code::Ok && stream.incoming.is_empty() {
                    status = Status::new(Code::Internal, "missing unary response");
                }
                stream.finish(status, false);
            }
            _ => {}
        }
    }

    fn send(&mut self, call: u64, payload: Bytes) -> Result<(), Status> {
        let limits = self.limits;
        let open = self.open;
        let end = self.end.as_ref().map(|end| end.status.clone());
        let Some(stream) = self.calls.get_mut(&call) else {
            return Err(Status::new(Code::FailedPrecondition, "request side closed"));
        };
        if let Some(terminal) = &stream.terminal
            && terminal.code != Code::Ok
        {
            return Err(terminal.clone());
        }
        if let (Some(end), None) = (&end, &stream.terminal) {
            return Err(end.clone());
        }
        if stream.closing || stream.terminal.is_some() {
            return Err(Status::new(Code::FailedPrecondition, "request side closed"));
        }
        let backlog = stream.credit <= 0
            && payload.len() > limits.max_send_buffer - stream.outgoing_bytes.min(limits.max_send_buffer);
        if backlog || (limits.max_queued_messages != 0 && stream.outgoing.len() >= limits.max_queued_messages) {
            self.telemetry.overflows += 1;
            let status = Status::new(Code::ResourceExhausted, "send backlog full");
            self.reset(call, status.clone());
            return Err(status);
        }
        let wire_id = stream.wire_id;
        let blocked = !open && stream.credit <= 0;
        if blocked {
            let size = msg_frame(wire_id, payload.clone()).encoded_len();
            if !self.fits_before_open(size) {
                return Err(self
                    .end
                    .as_ref()
                    .map_or_else(|| Status::new(Code::Unavailable, "closed"), |e| e.status.clone()));
            }
            self.credit_blocked_before_open += size;
        }
        let Some(stream) = self.calls.get_mut(&call) else { return Ok(()) };
        stream.outgoing_bytes += payload.len();
        stream.outgoing.push_back(payload);
        self.pump(call);
        match self.calls.get(&call).and_then(|stream| stream.terminal.clone()) {
            Some(terminal) if terminal.code != Code::Ok => Err(terminal),
            _ => Ok(()),
        }
    }

    fn close_send(&mut self, call: u64) {
        let Some(stream) = self.calls.get_mut(&call) else { return };
        if stream.closing || stream.terminal.is_some() {
            return;
        }
        stream.closing = true;
        stream.wakers.wake();
        self.pump(call);
    }

    fn poll_read(
        &mut self,
        call: u64,
        cx: &mut Context<'_>,
        return_credit: bool,
    ) -> Poll<Result<Option<Bytes>, Status>> {
        let Some(stream) = self.calls.get_mut(&call) else {
            return Poll::Ready(Err(Status::new(Code::Internal, "call state missing")));
        };
        let ready = stream.terminal.is_some() || (!stream.single() && !stream.incoming.is_empty());
        if !ready {
            stream.wakers.register(cx.waker());
            return Poll::Pending;
        }
        if let Some(bytes) = stream.incoming.pop_front() {
            stream.incoming_bytes -= bytes.len();
            let credit = return_credit && stream.terminal.is_none() && !stream.single();
            if credit {
                self.consumed(call, bytes.len());
            }
            return Poll::Ready(Ok(Some(bytes)));
        }
        match &stream.terminal {
            Some(terminal) if terminal.code != Code::Ok => Poll::Ready(Err(terminal.clone())),
            _ => Poll::Ready(Ok(None)),
        }
    }

    fn expire(&mut self, now: Instant) {
        let expired: Vec<u64> = self
            .wire
            .values()
            .copied()
            .filter(|call| self.calls.get(call).and_then(|s| s.deadline).is_some_and(|deadline| deadline <= now))
            .collect();
        for call in expired {
            self.reset(call, Status::new(Code::DeadlineExceeded, "deadline exceeded"));
        }
    }

    fn next_deadline(&self) -> Option<Instant> {
        self.wire.values().filter_map(|call| self.calls.get(call).and_then(|s| s.deadline)).min()
    }
}

/// The client side of one WebSocket connection. Dropping it ends every call with `CANCELLED`.
#[derive(Debug)]
pub struct Session {
    conn: Arc<Mutex<Conn>>,
}

/// A weak reference to a [`Session`] that starts calls while the session lives.
#[derive(Debug, Clone)]
pub struct SessionHandle {
    conn: Weak<Mutex<Conn>>,
}

impl Session {
    #[must_use]
    pub fn new(limits: Limits) -> Self {
        Self { conn: Arc::new(Mutex::new(Conn::new(limits))) }
    }

    #[must_use]
    pub fn handle(&self) -> SessionHandle {
        SessionHandle { conn: Arc::downgrade(&self.conn) }
    }

    #[must_use]
    pub fn limits(&self) -> Limits {
        lock(&self.conn).limits
    }

    /// The WebSocket opened with `protocol`; frames queued before it are flushed with their remaining deadlines.
    pub fn opened(&self, protocol: &str, now: Instant) {
        let mut conn = lock(&self.conn);
        if conn.end.is_some() {
            return;
        }
        if protocol != SUBPROTOCOL {
            conn.stop(&Status::new(Code::Unavailable, "expected wsrpc.v1"), false);
        } else if !conn.open {
            conn.expire(now);
            if conn.end.is_none() {
                conn.flush(now);
            }
        }
    }

    pub fn receive(&self, message: &[u8]) {
        lock(&self.conn).receive(message);
    }

    /// The socket closed under the session.
    pub fn disconnected(&self) {
        lock(&self.conn).stop(&Status::new(Code::Unavailable, "connection lost"), true);
    }

    /// The application ends the session: every call ends `CANCELLED`, and the host closes the socket once
    /// `poll_transmit` returns `None`.
    pub fn close(&self) {
        lock(&self.conn).stop(&Status::new(Code::Cancelled, "session closed"), false);
    }

    /// The host could not accept a message for sending.
    pub fn transport_failed(&self) {
        lock(&self.conn).stop(&Status::new(Code::Unavailable, "host refused WebSocket message"), true);
    }

    pub fn expire(&self, now: Instant) {
        lock(&self.conn).expire(now);
    }

    #[must_use]
    pub fn next_deadline(&self) -> Option<Instant> {
        lock(&self.conn).next_deadline()
    }

    /// Completes once a call with a deadline started after this was created: re-read [`Session::next_deadline`].
    pub fn deadlines_changed(&self) -> impl Future<Output = ()> + Send + 'static {
        let conn = Arc::clone(&self.conn);
        let seen = lock(&conn).deadline_generation;
        std::future::poll_fn(move |cx| {
            let mut conn = lock(&conn);
            if conn.deadline_generation != seen || conn.end.is_some() {
                return Poll::Ready(());
            }
            conn.deadline_wakers.register(cx.waker());
            Poll::Pending
        })
    }

    #[must_use]
    pub fn is_open(&self) -> bool {
        lock(&self.conn).open
    }

    #[must_use]
    pub fn end(&self) -> Option<SessionEnd> {
        lock(&self.conn).end.clone()
    }

    /// Completes once the session ends.
    pub fn ended(&self) -> impl Future<Output = SessionEnd> + Send + 'static {
        let conn = Arc::clone(&self.conn);
        std::future::poll_fn(move |cx| {
            let mut conn = lock(&conn);
            if let Some(end) = &conn.end {
                return Poll::Ready(end.clone());
            }
            conn.end_wakers.register(cx.waker());
            Poll::Pending
        })
    }

    #[must_use]
    pub fn take_transmit(&self) -> Transmit {
        lock(&self.conn).take_transmit()
    }

    /// The next message for the socket; `None` once the session ended and the socket should close.
    pub fn poll_transmit(&self, cx: &mut Context<'_>) -> Poll<Option<Bytes>> {
        let mut conn = lock(&self.conn);
        match conn.take_transmit() {
            Transmit::Frame(bytes) => Poll::Ready(Some(bytes)),
            Transmit::Closed => Poll::Ready(None),
            Transmit::Idle => {
                conn.transmit_wakers.register(cx.waker());
                Poll::Pending
            }
        }
    }

    #[must_use]
    pub fn start(
        &self,
        path: &str,
        kind: MethodKind,
        headers: Metadata,
        deadline: Option<Instant>,
        now: Instant,
    ) -> Call {
        let id = lock(&self.conn).start(path, kind, headers, deadline, now);
        Call { conn: Arc::clone(&self.conn), id }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        lock(&self.conn).stop(&Status::new(Code::Cancelled, "session destroyed"), false);
    }
}

impl SessionHandle {
    /// The session's limits, or `None` once it is gone.
    #[must_use]
    pub fn limits(&self) -> Option<Limits> {
        self.conn.upgrade().map(|conn| lock(&conn).limits)
    }

    #[must_use]
    pub fn start(
        &self,
        path: &str,
        kind: MethodKind,
        headers: Metadata,
        deadline: Option<Instant>,
        now: Instant,
    ) -> Call {
        let conn = self.conn.upgrade().unwrap_or_else(|| {
            let mut gone = Conn::new(Limits::default());
            gone.stop(&Status::new(Code::Unavailable, "session closed"), true);
            Arc::new(Mutex::new(gone))
        });
        let id = lock(&conn).start(path, kind, headers, deadline, now);
        Call { conn, id }
    }
}

/// One RPC on a [`Session`], raw bytes in both directions. Dropping it resets a live call with `CANCELLED`.
///
/// Reading is cancel-safe: dropping a pending read loses nothing.
#[derive(Debug)]
pub struct Call {
    conn: Arc<Mutex<Conn>>,
    id: u64,
}

impl Call {
    fn with<R>(&self, f: impl FnOnce(&Stream) -> R) -> Option<R> {
        lock(&self.conn).calls.get(&self.id).map(f)
    }

    /// Queues one request message; it leaves as flow-control credit allows.
    ///
    /// # Errors
    /// The terminal status of a failed call, or `FAILED_PRECONDITION` after `close_send` or a successful end.
    pub fn send(&self, payload: Bytes) -> Result<(), Status> {
        lock(&self.conn).send(self.id, payload)
    }

    pub fn close_send(&self) {
        lock(&self.conn).close_send(self.id);
    }

    pub fn cancel(&self) {
        lock(&self.conn).reset(self.id, Status::new(Code::Cancelled, "cancelled"));
    }

    /// The next response; credit returns to the server as the message is taken. `Ok(None)` after a successful end.
    pub fn read(&self) -> impl Future<Output = Result<Option<Bytes>, Status>> + '_ {
        std::future::poll_fn(move |cx| lock(&self.conn).poll_read(self.id, cx, true))
    }

    /// As [`Call::read`], but the caller returns the credit itself with [`Call::return_credit`].
    pub fn read_without_credit(&self) -> impl Future<Output = Result<Option<Bytes>, Status>> + '_ {
        std::future::poll_fn(move |cx| lock(&self.conn).poll_read(self.id, cx, false))
    }

    pub fn return_credit(&self, bytes: usize) {
        let mut conn = lock(&self.conn);
        let streaming = conn.calls.get(&self.id).is_some_and(|s| s.terminal.is_none() && !s.single());
        if streaming {
            conn.consumed(self.id, bytes);
        }
    }

    #[must_use]
    pub fn headers(&self) -> Metadata {
        self.with(|s| s.headers.clone()).unwrap_or_default()
    }

    #[must_use]
    pub fn trailers(&self) -> Metadata {
        self.with(|s| s.trailers.clone()).unwrap_or_default()
    }

    #[must_use]
    pub fn status(&self) -> Option<Status> {
        self.with(|s| s.terminal.clone()).flatten()
    }

    /// A HEADER or a message arrived.
    #[must_use]
    pub fn response_started(&self) -> bool {
        self.with(|s| s.received_response).unwrap_or(false)
    }

    fn until<'a>(&'a self, condition: impl Fn(&Stream) -> bool + 'a) -> impl Future<Output = ()> + 'a {
        std::future::poll_fn(move |cx| {
            let mut conn = lock(&self.conn);
            let Some(stream) = conn.calls.get_mut(&self.id) else { return Poll::Ready(()) };
            if condition(stream) {
                return Poll::Ready(());
            }
            stream.wakers.register(cx.waker());
            Poll::Pending
        })
    }

    /// Completes when response headers are known: a HEADER, the first message or the end.
    pub fn headers_ready(&self) -> impl Future<Output = ()> + '_ {
        self.until(|s| s.leading)
    }

    pub fn finished(&self) -> impl Future<Output = ()> + '_ {
        self.until(|s| s.terminal.is_some())
    }

    /// Completes when the response started or the call ended.
    pub fn response_started_or_finished(&self) -> impl Future<Output = ()> + '_ {
        self.until(|s| s.received_response || s.terminal.is_some())
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        let mut conn = lock(&self.conn);
        conn.reset(self.id, Status::new(Code::Cancelled, "cancelled"));
        conn.calls.remove(&self.id);
    }
}
