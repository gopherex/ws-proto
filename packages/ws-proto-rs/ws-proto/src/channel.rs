//! The async client: one call machine for every method, interceptor hooks, retries before commit, typed handles.
//!
//! A call runs as a task on the host's [`LocalSpawn`]: it calls the hooks' `open`, starts an attempt on the session
//! the provider returns, feeds responses through `receive`, retries a failed attempt while nothing of the response
//! has arrived (the attempt is not committed) and ends with `finish`. Hooks see requests and responses as encoded
//! bytes; a hook that needs fields decodes them itself (with `prost-reflect`, say) and writes the bytes back.

use std::any::Any;
use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use tracing::Instrument;

use crate::telemetry::{self, Observation, Side};
use futures::future::{Either, LocalBoxFuture, select};
use futures::task::{LocalSpawn, LocalSpawnExt};
use prost::Message;

use crate::session::Call;
use crate::wakers::Wakers;
use crate::{Cancel, CancelSource, Code, Instant, Metadata, Method, MethodKind, SessionHandle, Status};

/// The shape of a method as a type, so a handle offers only the operations its method has.
pub trait Kind: 'static {
    const KIND: MethodKind;
}
/// The caller writes requests after the call started.
pub trait Uploads: Kind {}
/// The caller reads a stream of responses.
pub trait Downloads: Kind {}
/// The call carries one request, given when it starts.
pub trait SingleRequest: Kind {}
/// The call ends with one response.
pub trait SingleResponse: Kind {}

#[derive(Debug)]
pub enum Unary {}
#[derive(Debug)]
pub enum ServerStreaming {}
#[derive(Debug)]
pub enum ClientStreaming {}
#[derive(Debug)]
pub enum Bidi {}

impl Kind for Unary {
    const KIND: MethodKind = MethodKind::Unary;
}
impl Kind for ServerStreaming {
    const KIND: MethodKind = MethodKind::ServerStreaming;
}
impl Kind for ClientStreaming {
    const KIND: MethodKind = MethodKind::ClientStreaming;
}
impl Kind for Bidi {
    const KIND: MethodKind = MethodKind::Bidi;
}
impl SingleRequest for Unary {}
impl SingleResponse for Unary {}
impl SingleRequest for ServerStreaming {}
impl Downloads for ServerStreaming {}
impl Uploads for ClientStreaming {}
impl SingleResponse for ClientStreaming {}
impl Uploads for Bidi {}
impl Downloads for Bidi {}

/// What the caller asks of one call.
#[derive(Debug, Clone, Default)]
pub struct CallOptions {
    pub headers: Metadata,
    pub deadline: Option<Instant>,
    pub cancellation: Cancel,
}

/// What an `open` hook may change before the first attempt. The deadline can only move earlier.
#[derive(Debug, Clone, Default)]
pub struct Opening {
    pub headers: Metadata,
    pub deadline: Option<Instant>,
}

/// The method of a call, as hooks see it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallInfo {
    pub path: Cow<'static, str>,
    pub kind: MethodKind,
}

/// The call's stop signal (fires on cancel, deadline and end) and its logical deadline.
#[derive(Debug, Clone)]
pub struct CallContext {
    pub stop: Cancel,
    pub deadline: Option<Instant>,
}

/// One failed attempt that may be retried.
#[derive(Debug)]
pub struct AttemptFailure<'a> {
    pub status: &'a Status,
    pub trailers: &'a Metadata,
    pub attempt: usize,
}

/// The host's monotonic clock and timer.
pub trait Timer: 'static {
    fn now(&self) -> Instant;
    fn sleep_until(&self, at: Instant) -> LocalBoxFuture<'static, ()>;
}

/// An interceptor. A chain is a tuple of hooks: `open` and `send` run first to last, `receive`, `attempt_failed`
/// and `finish` last to first. `CallState` is the hook's own state of one call; hooks of one call can run
/// concurrently (a write's `send` while responses arrive), so the state is shared and interior-mutable.
pub trait Hook: 'static {
    type CallState: Default + 'static;
    /// Whether `attempt_failed` may ask for a retry; without it no request bytes are kept for replay.
    const RETRIES: bool = false;

    /// Runs once before the first attempt. An error ends the call with it.
    fn open(
        &self,
        _info: &CallInfo,
        _opening: &mut Opening,
        _ctx: &CallContext,
        _state: &Self::CallState,
    ) -> impl Future<Output = Result<(), Status>> {
        std::future::ready(Ok(()))
    }

    /// Runs once for every request before it is first sent; a retry resends the same bytes.
    fn send(
        &self,
        _info: &CallInfo,
        _request: &mut Bytes,
        _ctx: &CallContext,
        _state: &Self::CallState,
    ) -> impl Future<Output = Result<(), Status>> {
        std::future::ready(Ok(()))
    }

    /// Runs for every response before the caller sees it.
    fn receive(
        &self,
        _info: &CallInfo,
        _response: &Bytes,
        _ctx: &CallContext,
        _state: &Self::CallState,
    ) -> impl Future<Output = Result<(), Status>> {
        std::future::ready(Ok(()))
    }

    /// An uncommitted attempt failed: `Some(delay)` retries after it. The last hook that answers decides.
    fn attempt_failed(
        &self,
        _info: &CallInfo,
        _failure: &AttemptFailure<'_>,
        _ctx: &CallContext,
        _state: &Self::CallState,
    ) -> impl Future<Output = Option<Duration>> {
        std::future::ready(None)
    }

    /// Sees the terminal status once and may replace it.
    fn finish(
        &self,
        _info: &CallInfo,
        status: Status,
        _ctx: &CallContext,
        _state: &Self::CallState,
    ) -> impl Future<Output = Status> {
        std::future::ready(status)
    }
}

impl Hook for () {
    type CallState = ();
}

macro_rules! chain {
    ([$($forward:ident $fi:tt),+], [$($backward:ident $bi:tt),+]) => {
        impl<$($forward: Hook),+> Hook for ($($forward,)+) {
            type CallState = ($($forward::CallState,)+);
            const RETRIES: bool = $($forward::RETRIES)||+;

            async fn open(&self, info: &CallInfo, opening: &mut Opening, ctx: &CallContext, state: &Self::CallState)
                -> Result<(), Status> {
                $(self.$fi.open(info, opening, ctx, &state.$fi).await?;)+
                Ok(())
            }

            async fn send(&self, info: &CallInfo, request: &mut Bytes, ctx: &CallContext, state: &Self::CallState)
                -> Result<(), Status> {
                $(self.$fi.send(info, request, ctx, &state.$fi).await?;)+
                Ok(())
            }

            async fn receive(&self, info: &CallInfo, response: &Bytes, ctx: &CallContext, state: &Self::CallState)
                -> Result<(), Status> {
                $(self.$bi.receive(info, response, ctx, &state.$bi).await?;)+
                Ok(())
            }

            async fn attempt_failed(&self, info: &CallInfo, failure: &AttemptFailure<'_>, ctx: &CallContext,
                state: &Self::CallState) -> Option<Duration> {
                $(if $backward::RETRIES {
                    if let Some(delay) = self.$bi.attempt_failed(info, failure, ctx, &state.$bi).await {
                        return Some(delay);
                    }
                })+
                None
            }

            async fn finish(&self, info: &CallInfo, status: Status, ctx: &CallContext, state: &Self::CallState)
                -> Status {
                let status = status;
                $(let status = self.$bi.finish(info, status, ctx, &state.$bi).await;)+
                status
            }
        }
    };
}

chain!([A 0], [A 0]);
chain!([A 0, B 1], [B 1, A 0]);
chain!([A 0, B 1, C 2], [C 2, B 1, A 0]);
chain!([A 0, B 1, C 2, D 3], [D 3, C 2, B 1, A 0]);
chain!([A 0, B 1, C 2, D 3, E 4], [E 4, D 3, C 2, B 1, A 0]);
chain!([A 0, B 1, C 2, D 3, E 4, F 5], [F 5, E 4, D 3, C 2, B 1, A 0]);
chain!([A 0, B 1, C 2, D 3, E 4, F 5, G 6], [G 6, F 5, E 4, D 3, C 2, B 1, A 0]);
chain!([A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7], [H 7, G 6, F 5, E 4, D 3, C 2, B 1, A 0]);

/// Exponential backoff with jitter. The caller supplies the randomness, so tests stay deterministic.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ExponentialBackoff {
    pub initial: Duration,
    pub maximum: Duration,
    pub multiplier: f64,
    pub jitter: f64,
    pub max_attempts: usize,
}

impl ExponentialBackoff {
    /// The delay before the attempt after `failed_attempt` (1-based); `None` stops retrying.
    #[must_use]
    pub fn delay(&self, failed_attempt: usize, random_unit: f64) -> Option<Duration> {
        let valid = failed_attempt != 0
            && failed_attempt < self.max_attempts
            && self.maximum >= self.initial
            && self.multiplier.is_finite()
            && self.multiplier >= 1.0
            && (0.0..=1.0).contains(&self.jitter)
            && (0.0..=1.0).contains(&random_unit);
        if !valid {
            return None;
        }
        if self.initial.is_zero() {
            return Some(Duration::ZERO);
        }
        let cap = self.maximum.as_secs_f64();
        let exponent = i32::try_from(failed_attempt - 1).unwrap_or(i32::MAX);
        let scaled = self.initial.as_secs_f64() * self.multiplier.powi(exponent);
        let randomized = cap.min(scaled) * (1.0 + self.jitter * (2.0 * random_unit - 1.0));
        if randomized >= cap {
            return Some(self.maximum);
        }
        Some(Duration::from_secs_f64(randomized.max(0.0)))
    }
}

/// Decodes a response into the typed value the caller will read; `None` for bytes that do not decode.
pub type Decoder = fn(&Bytes) -> Option<Box<dyn Any>>;

/// One response: its bytes as they came off the wire and, for typed calls, the decoded value.
pub struct Response {
    pub bytes: Bytes,
    pub decoded: Option<Box<dyn Any>>,
}

impl std::fmt::Debug for Response {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Response").field("bytes", &self.bytes.len()).finish_non_exhaustive()
    }
}

struct Inner<H> {
    provider: Box<dyn Fn() -> Option<SessionHandle>>,
    timer: Rc<dyn Timer>,
    spawner: Rc<dyn LocalSpawn>,
    hooks: H,
}

/// The async client channel. Cheap to clone; every clone shares the provider, timer, spawner and hooks.
pub struct Channel<H: Hook> {
    inner: Rc<Inner<H>>,
}

impl<H: Hook> Clone for Channel<H> {
    fn clone(&self) -> Self {
        Self { inner: Rc::clone(&self.inner) }
    }
}

impl<H: Hook> std::fmt::Debug for Channel<H> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Channel").finish_non_exhaustive()
    }
}

impl<H: Hook> Channel<H> {
    /// `provider` returns the session for each attempt, or `None` when there is none (the attempt fails
    /// `UNAVAILABLE` and may be retried).
    pub fn new(
        provider: impl Fn() -> Option<SessionHandle> + 'static,
        timer: Rc<dyn Timer>,
        spawner: Rc<dyn LocalSpawn>,
        hooks: H,
    ) -> Self {
        Self { inner: Rc::new(Inner { provider: Box::new(provider), timer, spawner, hooks }) }
    }

    /// Starts a call of `path` with raw bytes; `first` is the request of a single-request method.
    ///
    /// A call already cancelled or past its deadline ends at once, and so does one the spawner refuses
    /// (`UNAVAILABLE`); the hooks do not run for it.
    pub fn invoke_raw(
        &self,
        path: impl Into<Cow<'static, str>>,
        kind: MethodKind,
        first: Option<Bytes>,
        options: CallOptions,
    ) -> RawRpc {
        self.start(path.into(), kind, first, options, None)
    }

    fn start(
        &self,
        path: Cow<'static, str>,
        kind: MethodKind,
        first: Option<Bytes>,
        mut options: CallOptions,
        decoder: Option<Decoder>,
    ) -> RawRpc {
        let method = match &path {
            Cow::Borrowed(method) => *method,
            Cow::Owned(_) => "unknown",
        };
        let observation = Observation::start(Side::Client, method, kind, &options.headers);
        let span = observation.span();
        telemetry::inject(&span, &mut options.headers);
        let expired = options.deadline.is_some_and(|deadline| deadline <= self.inner.timer.now());
        let cancellation = options.cancellation.clone();
        let state = Rc::new(State {
            inner: Rc::clone(&self.inner),
            info: CallInfo { path, kind },
            decoder,
            cancellation: cancellation.clone(),
            stop: CancelSource::new(),
            hook_data: H::CallState::default(),
            observation: RefCell::new(Some(observation)),
            shared: RefCell::new(Shared::new(options, !H::RETRIES)),
        });
        if expired {
            state.cancel(Status::new(Code::DeadlineExceeded, "deadline exceeded"));
            return RawRpc { machine: state, kind };
        }
        if cancellation.is_cancelled() {
            state.cancel(Status::new(Code::Cancelled, "cancelled"));
            return RawRpc { machine: state, kind };
        }
        let task = supervise(Rc::clone(&state), first).instrument(span);
        if self.inner.spawner.spawn_local(task).is_err() {
            state.cancel(Status::new(Code::Unavailable, "executor shut down"));
        }
        RawRpc { machine: state, kind }
    }

    pub fn invoke<M: Method>(&self, request: Option<M::Request>, options: CallOptions) -> Rpc<M> {
        let first = request.map(|request| Bytes::from(request.encode_to_vec()));
        let decoder: Decoder =
            |bytes| M::Response::decode(bytes.clone()).ok().map(|value| Box::new(value) as Box<dyn Any>);
        Rpc { raw: self.start(Cow::Borrowed(M::PATH), M::KIND, first, options, Some(decoder)), method: PhantomData }
    }

    /// The single response of a unary call.
    ///
    /// # Errors
    /// The terminal status of a failed call.
    pub fn unary<M: Method>(
        &self,
        request: M::Request,
        options: CallOptions,
    ) -> impl Future<Output = Result<M::Response, Status>> + use<M, H>
    where
        M::Kind: SingleRequest + SingleResponse,
    {
        let rpc = self.invoke::<M>(Some(request), options);
        async move { rpc.result().await }
    }

    pub fn server_streaming<M: Method>(&self, request: M::Request, options: CallOptions) -> Rpc<M>
    where
        M::Kind: SingleRequest + Downloads,
    {
        self.invoke::<M>(Some(request), options)
    }

    pub fn client_streaming<M: Method>(&self, options: CallOptions) -> Rpc<M>
    where
        M::Kind: Uploads + SingleResponse,
    {
        self.invoke::<M>(None, options)
    }

    pub fn bidi<M: Method>(&self, options: CallOptions) -> Rpc<M>
    where
        M::Kind: Uploads + Downloads,
    {
        self.invoke::<M>(None, options)
    }
}

struct Shared {
    options: CallOptions,
    call: Option<Rc<Call>>,
    responses: VecDeque<Response>,
    max_responses: usize,
    headers: Metadata,
    trailers: Metadata,
    stopping: Option<Status>,
    terminal: Option<Status>,
    replay: Vec<Bytes>,
    retry_bytes: usize,
    retry_limit: usize,
    committed: bool,
    commit_after_replay: bool,
    half_closed: bool,
    active: bool,
    closing: bool,
    reading: bool,
    writing: bool,
    running: bool,
    leading: bool,
    generation: u64,
    deadline_generation: u64,
    wakers: Wakers,
}

impl Shared {
    fn new(options: CallOptions, committed: bool) -> Self {
        Self {
            options,
            call: None,
            responses: VecDeque::new(),
            max_responses: 0,
            headers: Metadata::new(),
            trailers: Metadata::new(),
            stopping: None,
            terminal: None,
            replay: Vec::new(),
            retry_bytes: 0,
            retry_limit: 0,
            committed,
            commit_after_replay: false,
            half_closed: false,
            active: false,
            closing: false,
            reading: false,
            writing: false,
            running: false,
            leading: false,
            generation: 0,
            deadline_generation: 0,
            wakers: Wakers::default(),
        }
    }

    fn notify(&mut self) {
        self.generation += 1;
        self.wakers.wake();
    }

    fn commit(&mut self) {
        if std::mem::replace(&mut self.committed, true) {
            return;
        }
        self.replay = Vec::new();
        self.retry_bytes = 0;
    }

    fn remember(&mut self, retries: bool, bytes: &Bytes) {
        if !retries || self.committed {
            return;
        }
        let overhead = std::mem::size_of::<Bytes>();
        let room = self.retry_limit.saturating_sub(self.retry_bytes);
        if room < overhead || bytes.len() > room - overhead {
            self.commit();
            return;
        }
        self.replay.push(bytes.clone());
        self.retry_bytes += bytes.len() + overhead;
    }
}

struct State<H: Hook> {
    inner: Rc<Inner<H>>,
    info: CallInfo,
    decoder: Option<Decoder>,
    cancellation: Cancel,
    stop: CancelSource,
    hook_data: H::CallState,
    observation: RefCell<Option<Observation>>,
    shared: RefCell<Shared>,
}

impl<H: Hook> State<H> {
    fn context(&self) -> CallContext {
        CallContext { stop: self.stop.token(), deadline: self.shared.borrow().options.deadline }
    }

    fn stopping(&self) -> Option<Status> {
        if self.cancellation.is_cancelled() {
            self.cancel_with(Status::new(Code::Cancelled, "cancelled"));
        }
        self.shared.borrow().stopping.clone()
    }

    fn changed(&self) -> impl Future<Output = ()> + '_ {
        let seen = self.shared.borrow().generation;
        std::future::poll_fn(move |cx| {
            let mut shared = self.shared.borrow_mut();
            if shared.generation != seen {
                return Poll::Ready(());
            }
            shared.wakers.register(cx.waker());
            Poll::Pending
        })
    }

    fn deadline_changed(&self, seen: u64) -> impl Future<Output = ()> + '_ {
        std::future::poll_fn(move |cx| {
            let mut shared = self.shared.borrow_mut();
            if shared.deadline_generation != seen {
                return Poll::Ready(());
            }
            shared.wakers.register(cx.waker());
            Poll::Pending
        })
    }

    fn cancel_with(&self, status: Status) {
        let mut shared = self.shared.borrow_mut();
        if shared.stopping.is_some() || shared.terminal.is_some() || shared.closing {
            return;
        }
        shared.stopping = Some(status.clone());
        if !shared.running {
            shared.closing = true;
            drop(shared);
            self.stop.cancel();
            self.publish_terminal(status);
            return;
        }
        let call = shared.call.clone();
        shared.notify();
        drop(shared);
        self.stop.cancel();
        if let Some(call) = call {
            call.cancel();
        }
    }

    fn publish_terminal(&self, status: Status) {
        let code = status.code;
        {
            let mut shared = self.shared.borrow_mut();
            shared.terminal = Some(status);
            shared.leading = true;
            shared.notify();
        }
        let observation = self.observation.borrow_mut().take();
        if let Some(observation) = observation {
            observation.finish(code);
        }
    }

    fn accept_response(&self, call: &Call) {
        let mut shared = self.shared.borrow_mut();
        if shared.leading {
            return;
        }
        shared.commit();
        shared.headers = call.headers();
        shared.leading = true;
        shared.notify();
    }

    fn make_attempt(&self) -> Option<Rc<Call>> {
        if self.stopping().is_some() {
            return None;
        }
        let session = (self.inner.provider)()?;
        let limits = session.limits()?;
        let mut shared = self.shared.borrow_mut();
        if H::RETRIES {
            shared.retry_limit = limits.max_retry_buffer;
            if shared.retry_bytes > shared.retry_limit {
                shared.commit_after_replay = true;
            }
        }
        shared.max_responses = limits.max_queued_messages;
        let kind = if self.info.kind == MethodKind::ClientStreaming { MethodKind::Bidi } else { self.info.kind };
        let headers = shared.options.headers.clone();
        let deadline = shared.options.deadline;
        let call = Rc::new(session.start(&self.info.path, kind, headers, deadline, self.inner.timer.now()));
        shared.call = Some(Rc::clone(&call));
        Some(call)
    }

    async fn receive_responses(&self, call: &Call) -> Status {
        let downloads = matches!(self.info.kind, MethodKind::ServerStreaming | MethodKind::Bidi);
        loop {
            let Ok(Some(bytes)) = call.read_without_credit().await else {
                let status = call.status().unwrap_or_else(|| Status::new(Code::Internal, "missing terminal status"));
                let empty = self.shared.borrow().responses.is_empty();
                if !downloads && status.code == Code::Ok && empty {
                    return Status::new(Code::Internal, "missing response");
                }
                return status;
            };
            let decoded = match self.decoder {
                Some(decode) => match decode(&bytes) {
                    Some(value) => Some(value),
                    None => return Status::new(Code::DataLoss, "invalid protobuf response"),
                },
                None => None,
            };
            if let Err(status) = self.inner.hooks.receive(&self.info, &bytes, &self.context(), &self.hook_data).await {
                return status;
            }
            if let Some(stopping) = self.stopping() {
                return stopping;
            }
            if let Err(status) = self.queue_response(call, Response { bytes, decoded }) {
                return status;
            }
            if self.info.kind == MethodKind::Unary {
                call.finished().await;
                return call.status().unwrap_or_else(|| Status::new(Code::Internal, "missing terminal status"));
            }
        }
    }

    fn queue_response(&self, call: &Call, response: Response) -> Result<(), Status> {
        let mut shared = self.shared.borrow_mut();
        if self.info.kind == MethodKind::ClientStreaming {
            call.return_credit(response.bytes.len());
            shared.responses.clear();
        }
        if shared.max_responses != 0 && shared.responses.len() >= shared.max_responses {
            drop(shared);
            Side::Client.overflow(1);
            return Err(Status::new(Code::ResourceExhausted, "intercepted response backlog full"));
        }
        shared.responses.push_back(response);
        shared.notify();
        Ok(())
    }

    async fn attempt(&self, call: &Call, initial: &mut Option<Bytes>) -> Status {
        let downloads = matches!(self.info.kind, MethodKind::ServerStreaming | MethodKind::Bidi);
        let replay = {
            let mut shared = self.shared.borrow_mut();
            if let Some(bytes) = initial.take() {
                shared.remember(H::RETRIES, &bytes);
                shared.half_closed = true;
                vec![bytes]
            } else {
                shared.replay.clone()
            }
        };
        for bytes in replay {
            if call.send(bytes).is_err() {
                break;
            }
        }
        let half_closed = {
            let mut shared = self.shared.borrow_mut();
            if shared.commit_after_replay {
                shared.commit();
            }
            shared.active = true;
            shared.notify();
            shared.half_closed
        };
        if half_closed {
            call.close_send();
        }
        call.response_started_or_finished().await;
        let status = if call.response_started() {
            self.accept_response(call);
            self.receive_responses(call).await
        } else {
            let status = call.status().unwrap_or_else(|| Status::new(Code::Internal, "attempt did not complete"));
            if !downloads && status.code == Code::Ok { Status::new(Code::Internal, "missing response") } else { status }
        };
        let mut shared = self.shared.borrow_mut();
        shared.active = false;
        shared.notify();
        status
    }

    async fn run(&self, first: Option<Bytes>) -> Status {
        let mut opening = {
            let shared = self.shared.borrow();
            Opening { headers: shared.options.headers.clone(), deadline: shared.options.deadline }
        };
        if let Err(status) = self.inner.hooks.open(&self.info, &mut opening, &self.context(), &self.hook_data).await {
            return status;
        }
        {
            let mut shared = self.shared.borrow_mut();
            shared.options.headers = opening.headers;
            shared.options.deadline = match (shared.options.deadline, opening.deadline) {
                (Some(caller), Some(hook)) => Some(caller.min(hook)),
                (caller, hook) => caller.or(hook),
            };
            shared.deadline_generation += 1;
            shared.notify();
        }
        if let Some(stopping) = self.stopping() {
            return stopping;
        }
        let mut initial = None;
        if let Some(mut bytes) = first {
            if let Err(status) = self.inner.hooks.send(&self.info, &mut bytes, &self.context(), &self.hook_data).await {
                return status;
            }
            initial = Some(bytes);
        }
        for attempt in 1.. {
            if let Some(stopping) = self.stopping() {
                return stopping;
            }
            let mut status = Status::new(Code::Unavailable, "no session available");
            let mut attempt_trailers = Metadata::new();
            if let Some(call) = self.make_attempt() {
                status = self.attempt(&call, &mut initial).await;
                attempt_trailers = call.trailers();
            }
            if let Some(stopping) = self.stopping() {
                return stopping;
            }
            let committed = self.shared.borrow().committed;
            if H::RETRIES && !committed && status.code != Code::Ok {
                self.shared.borrow_mut().call = None;
                let failure = AttemptFailure { status: &status, trailers: &attempt_trailers, attempt };
                let retry =
                    self.inner.hooks.attempt_failed(&self.info, &failure, &self.context(), &self.hook_data).await;
                if let Some(stopping) = self.stopping() {
                    return stopping;
                }
                if let Some(delay) = retry {
                    let at = self.inner.timer.now().saturating_add(delay);
                    self.inner.timer.sleep_until(at).await;
                    continue;
                }
            }
            self.shared.borrow_mut().trailers = attempt_trailers;
            return status;
        }
        Status::new(Code::Internal, "attempts exhausted")
    }

    async fn watch_deadline(&self) {
        loop {
            let (deadline, seen) = {
                let shared = self.shared.borrow();
                (shared.options.deadline, shared.deadline_generation)
            };
            match deadline {
                None => self.deadline_changed(seen).await,
                Some(at) => {
                    let sleep = self.inner.timer.sleep_until(at);
                    if let Either::Left(_) = select(sleep, pin!(self.deadline_changed(seen))).await {
                        let current = self.shared.borrow().options.deadline;
                        if current == Some(at) && self.inner.timer.now() >= at {
                            self.cancel_with(Status::new(Code::DeadlineExceeded, "deadline exceeded"));
                            return;
                        }
                    }
                }
            }
        }
    }
}

async fn supervise<H: Hook>(state: Rc<State<H>>, first: Option<Bytes>) {
    {
        let mut shared = state.shared.borrow_mut();
        if shared.terminal.is_some() {
            return;
        }
        shared.running = true;
    }
    let expired = state.shared.borrow().options.deadline.is_some_and(|at| at <= state.inner.timer.now());
    if expired {
        state.cancel_with(Status::new(Code::DeadlineExceeded, "deadline exceeded"));
    }
    if let Some(status) = state.stopping() {
        state.shared.borrow_mut().closing = true;
        state.stop.cancel();
        state.publish_terminal(status);
        return;
    }
    let cancellation = state.cancellation.clone();
    let status = {
        let run = pin!(state.run(first));
        let stop = pin!(state.stop.token().cancelled());
        let cancelled = pin!(async {
            cancellation.cancelled().await;
            state.cancel_with(Status::new(Code::Cancelled, "cancelled"));
        });
        let deadline = pin!(state.watch_deadline());
        let interrupt = select(stop, select(cancelled, deadline));
        match select(interrupt, run).await {
            Either::Left(_) => Status::new(Code::Cancelled, "cancelled"),
            Either::Right((status, _)) => status,
        }
    };
    let status = {
        let mut shared = state.shared.borrow_mut();
        shared.active = false;
        shared.closing = true;
        shared.commit();
        let status = shared.stopping.clone().unwrap_or(status);
        shared.call = None;
        status
    };
    state.stop.cancel();
    let status = state.inner.hooks.finish(&state.info, status, &state.context(), &state.hook_data).await;
    state.publish_terminal(status);
}

trait Machine {
    fn cancel(&self, status: Status);
    fn write(self: Rc<Self>, request: Bytes) -> LocalBoxFuture<'static, Result<(), Status>>;
    fn close_send(&self) -> Result<(), Status>;
    fn read(self: Rc<Self>) -> LocalBoxFuture<'static, Result<Option<Response>, Status>>;
    fn wait(self: Rc<Self>, terminal: bool) -> LocalBoxFuture<'static, ()>;
    fn headers(&self) -> Metadata;
    fn trailers(&self) -> Metadata;
    fn terminal(&self) -> Option<Status>;
}

impl<H: Hook> Machine for State<H> {
    fn cancel(&self, status: Status) {
        self.cancel_with(status);
    }

    fn write(self: Rc<Self>, request: Bytes) -> LocalBoxFuture<'static, Result<(), Status>> {
        Box::pin(async move {
            {
                let mut shared = self.shared.borrow_mut();
                if shared.writing || shared.half_closed || shared.closing || shared.stopping.is_some() {
                    return Err(Status::new(Code::FailedPrecondition, "write side closed or write pending"));
                }
                shared.writing = true;
            }
            let _busy = Busy { state: &self, write: true };
            self.submit(request).await
        })
    }

    fn close_send(&self) -> Result<(), Status> {
        if let Some(status) = self.stopping() {
            return Err(status);
        }
        let mut shared = self.shared.borrow_mut();
        if shared.writing || shared.stopping.is_some() || shared.closing {
            return Err(Status::new(Code::FailedPrecondition, "write side closed or write pending"));
        }
        shared.half_closed = true;
        if shared.active
            && let Some(call) = &shared.call
        {
            call.close_send();
        }
        Ok(())
    }

    fn read(self: Rc<Self>) -> LocalBoxFuture<'static, Result<Option<Response>, Status>> {
        Box::pin(async move {
            {
                let mut shared = self.shared.borrow_mut();
                if shared.reading {
                    return Err(Status::new(Code::FailedPrecondition, "read already pending"));
                }
                shared.reading = true;
            }
            let _busy = Busy { state: &self, write: false };
            self.next_response().await
        })
    }

    fn wait(self: Rc<Self>, terminal: bool) -> LocalBoxFuture<'static, ()> {
        Box::pin(async move {
            loop {
                {
                    let shared = self.shared.borrow();
                    if shared.terminal.is_some() || (!terminal && shared.leading) {
                        return;
                    }
                }
                self.changed().await;
            }
        })
    }

    fn headers(&self) -> Metadata {
        self.shared.borrow().headers.clone()
    }

    fn trailers(&self) -> Metadata {
        self.shared.borrow().trailers.clone()
    }

    fn terminal(&self) -> Option<Status> {
        self.shared.borrow().terminal.clone()
    }
}

struct Busy<'a, H: Hook> {
    state: &'a State<H>,
    write: bool,
}

impl<H: Hook> Drop for Busy<'_, H> {
    fn drop(&mut self) {
        let mut shared = self.state.shared.borrow_mut();
        if self.write {
            shared.writing = false;
        } else {
            shared.reading = false;
        }
        shared.notify();
    }
}

impl<H: Hook> State<H> {
    async fn submit(&self, mut request: Bytes) -> Result<(), Status> {
        if let Some(status) = self.stopping() {
            return Err(status);
        }
        if let Err(status) = self.inner.hooks.send(&self.info, &mut request, &self.context(), &self.hook_data).await {
            self.cancel_with(status.clone());
            return Err(self.stopping().unwrap_or(status));
        }
        loop {
            if let Some(status) = self.stopping() {
                return Err(status);
            }
            let call = {
                let mut shared = self.shared.borrow_mut();
                if shared.closing || shared.stopping.is_some() {
                    return Err(shared
                        .stopping
                        .clone()
                        .unwrap_or_else(|| Status::new(Code::FailedPrecondition, "write side closed")));
                }
                match &shared.call {
                    Some(call) if shared.active && call.status().is_none() => {
                        let call = Rc::clone(call);
                        if call.response_started() {
                            shared.commit();
                        }
                        shared.remember(H::RETRIES, &request);
                        Some(call)
                    }
                    _ => None,
                }
            };
            if let Some(call) = call {
                let sent = call.send(request);
                let retrying = H::RETRIES && !self.shared.borrow().committed && call.status().is_some();
                if retrying && self.stopping().is_none() {
                    return Ok(());
                }
                return sent;
            }
            self.changed().await;
        }
    }

    async fn next_response(&self) -> Result<Option<Response>, Status> {
        let downloads = matches!(self.info.kind, MethodKind::ServerStreaming | MethodKind::Bidi);
        loop {
            {
                let mut shared = self.shared.borrow_mut();
                let ok = shared.terminal.as_ref().is_some_and(|t| t.code == Code::Ok);
                if !shared.responses.is_empty() && (downloads || ok) {
                    let Some(response) = shared.responses.pop_front() else { continue };
                    if downloads && let Some(call) = &shared.call {
                        call.return_credit(response.bytes.len());
                    }
                    return Ok(Some(response));
                }
                if let Some(terminal) = &shared.terminal {
                    return if terminal.code == Code::Ok { Ok(None) } else { Err(terminal.clone()) };
                }
            }
            self.changed().await;
        }
    }
}

/// A call with raw bytes. Dropping it cancels the call unless it already ended.
pub struct RawRpc {
    machine: Rc<dyn Machine>,
    kind: MethodKind,
}

impl std::fmt::Debug for RawRpc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RawRpc").field("kind", &self.kind).field("terminal", &self.machine.terminal()).finish()
    }
}

impl RawRpc {
    pub fn cancel(&self) {
        self.machine.cancel(Status::new(Code::Cancelled, "cancelled"));
    }

    /// # Errors
    /// The call's failure, or `FAILED_PRECONDITION` when the write side is closed or another write is pending.
    pub async fn write(&self, request: Bytes) -> Result<(), Status> {
        Rc::clone(&self.machine).write(request).await
    }

    /// # Errors
    /// `FAILED_PRECONDITION` while a write is pending or after the call ended.
    pub fn close_send(&self) -> Result<(), Status> {
        self.machine.close_send()
    }

    /// The next response: as it arrives for streaming responses, after a successful end for a single response.
    ///
    /// # Errors
    /// The terminal status of a failed call.
    pub async fn read(&self) -> Result<Option<Bytes>, Status> {
        Ok(Rc::clone(&self.machine).read().await?.map(|response| response.bytes))
    }

    /// # Errors
    /// The terminal status of a failed call; `INTERNAL` when a successful call carried no response.
    pub async fn result(&self) -> Result<Bytes, Status> {
        self.read().await?.ok_or_else(|| Status::new(Code::Internal, "missing response"))
    }

    /// # Errors
    /// The terminal status of a failed call.
    pub async fn finish(&self) -> Result<(), Status> {
        Rc::clone(&self.machine).wait(true).await;
        match self.machine.terminal() {
            Some(status) if status.code == Code::Ok => Ok(()),
            Some(status) => Err(status),
            None => Err(Status::new(Code::Internal, "missing terminal status")),
        }
    }

    pub async fn headers_ready(&self) {
        Rc::clone(&self.machine).wait(false).await;
    }

    pub async fn finished(&self) {
        Rc::clone(&self.machine).wait(true).await;
    }

    #[must_use]
    pub fn headers(&self) -> Metadata {
        self.machine.headers()
    }

    #[must_use]
    pub fn trailers(&self) -> Metadata {
        self.machine.trailers()
    }

    #[must_use]
    pub fn status(&self) -> Option<Status> {
        self.machine.terminal()
    }
}

impl Drop for RawRpc {
    fn drop(&mut self) {
        self.cancel();
    }
}

/// A typed call of method `M`; it offers the operations `M`'s kind has. Dropping it cancels the call.
pub struct Rpc<M: Method> {
    raw: RawRpc,
    method: PhantomData<fn() -> M>,
}

impl<M: Method> std::fmt::Debug for Rpc<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Rpc").field("path", &M::PATH).field("raw", &self.raw).finish()
    }
}

fn typed<T: 'static>(response: Response) -> Result<(Bytes, T), Status> {
    let value = response.decoded.and_then(|value| value.downcast::<T>().ok());
    match value {
        Some(value) => Ok((response.bytes, *value)),
        None => Err(Status::new(Code::Internal, "response was not decoded")),
    }
}

impl<M: Method> Rpc<M> {
    pub fn cancel(&self) {
        self.raw.cancel();
    }

    /// # Errors
    /// The terminal status of a failed call.
    pub async fn finish(&self) -> Result<(), Status> {
        self.raw.finish().await
    }

    pub async fn headers_ready(&self) {
        self.raw.headers_ready().await;
    }

    pub async fn finished(&self) {
        self.raw.finished().await;
    }

    #[must_use]
    pub fn headers(&self) -> Metadata {
        self.raw.headers()
    }

    #[must_use]
    pub fn trailers(&self) -> Metadata {
        self.raw.trailers()
    }

    #[must_use]
    pub fn status(&self) -> Option<Status> {
        self.raw.status()
    }
}

impl<M: Method> Rpc<M>
where
    M::Kind: Uploads,
{
    /// # Errors
    /// The call's failure, or `FAILED_PRECONDITION` when the write side is closed or another write is pending.
    pub async fn write(&self, request: M::Request) -> Result<(), Status> {
        self.raw.write(Bytes::from(request.encode_to_vec())).await
    }

    /// # Errors
    /// `FAILED_PRECONDITION` while a write is pending or after the call ended.
    pub fn close_send(&self) -> Result<(), Status> {
        self.raw.close_send()
    }
}

impl<M: Method> Rpc<M>
where
    M::Kind: Downloads,
{
    /// # Errors
    /// The terminal status of a failed call; `DATA_LOSS` for a response that does not decode.
    pub async fn read(&self) -> Result<Option<M::Response>, Status> {
        Ok(self.read_with_bytes().await?.map(|(_, value)| value))
    }

    /// As [`Rpc::read`], with the response's bytes as they came off the wire (unknown fields included).
    ///
    /// # Errors
    /// The terminal status of a failed call.
    pub async fn read_with_bytes(&self) -> Result<Option<(Bytes, M::Response)>, Status> {
        match Rc::clone(&self.raw.machine).read().await? {
            Some(response) => typed(response).map(Some),
            None => Ok(None),
        }
    }
}

impl<M: Method> Rpc<M>
where
    M::Kind: SingleResponse,
{
    /// # Errors
    /// The terminal status of a failed call; `DATA_LOSS` for a response that does not decode.
    pub async fn result(&self) -> Result<M::Response, Status> {
        Ok(self.result_with_bytes().await?.1)
    }

    /// As [`Rpc::result`], with the response's bytes as they came off the wire (unknown fields included).
    ///
    /// # Errors
    /// The terminal status of a failed call; `INTERNAL` when a successful call carried no response.
    pub async fn result_with_bytes(&self) -> Result<(Bytes, M::Response), Status> {
        match Rc::clone(&self.raw.machine).read().await? {
            Some(response) => typed(response),
            None => Err(Status::new(Code::Internal, "missing response")),
        }
    }
}
