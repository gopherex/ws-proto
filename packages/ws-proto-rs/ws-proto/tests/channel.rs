#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::unused_async_trait_impl)]

mod support;

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use futures::FutureExt;
use futures::executor::LocalPool;
use support::{BIDI, CLIENT_STREAM, ManualTimer, UNARY, at, echo_server, settle};
use ws_proto::channel::{
    AttemptFailure, CallContext, CallInfo, CallOptions, Channel, ExponentialBackoff, Hook, Opening,
};
use ws_proto::testing::Loopback;
use ws_proto::{CancelSource, Code, Limits, Metadata, MethodKind, SessionHandle, Status};

#[derive(Clone, Default)]
struct Journal(Rc<RefCell<Vec<String>>>);

impl Journal {
    fn push(&self, entry: impl Into<String>) {
        self.0.borrow_mut().push(entry.into());
    }
    fn entries(&self) -> Vec<String> {
        self.0.borrow().clone()
    }
}

struct Recorder {
    name: &'static str,
    journal: Journal,
}

impl Hook for Recorder {
    type CallState = Cell<u32>;

    async fn open(
        &self,
        _: &CallInfo,
        opening: &mut Opening,
        _: &CallContext,
        state: &Cell<u32>,
    ) -> Result<(), Status> {
        state.set(state.get() + 1);
        opening.headers.insert(format!("x-{}", self.name), "1".into());
        self.journal.push(format!("{}:open", self.name));
        Ok(())
    }

    async fn send(&self, _: &CallInfo, request: &mut Bytes, _: &CallContext, _: &Cell<u32>) -> Result<(), Status> {
        let mut bytes = request.to_vec();
        bytes.extend_from_slice(self.name.as_bytes());
        *request = Bytes::from(bytes);
        self.journal.push(format!("{}:send", self.name));
        Ok(())
    }

    async fn receive(&self, _: &CallInfo, _: &Bytes, _: &CallContext, _: &Cell<u32>) -> Result<(), Status> {
        self.journal.push(format!("{}:receive", self.name));
        Ok(())
    }

    async fn finish(&self, _: &CallInfo, status: Status, _: &CallContext, state: &Cell<u32>) -> Status {
        assert!(state.get() <= 1);
        self.journal.push(format!("{}:finish:{:?}", self.name, status.code));
        status
    }
}

struct Retry {
    backoff: ExponentialBackoff,
    seen: Rc<RefCell<Vec<(Code, usize)>>>,
}

impl Hook for Retry {
    type CallState = ();
    const RETRIES: bool = true;

    async fn attempt_failed(
        &self,
        _: &CallInfo,
        failure: &AttemptFailure<'_>,
        _: &CallContext,
        (): &(),
    ) -> Option<Duration> {
        self.seen.borrow_mut().push((failure.status.code, failure.attempt));
        self.backoff.delay(failure.attempt, 0.5)
    }
}

fn backoff() -> ExponentialBackoff {
    ExponentialBackoff {
        initial: Duration::from_millis(100),
        maximum: Duration::from_secs(1),
        multiplier: 2.0,
        jitter: 0.0,
        max_attempts: 3,
    }
}

struct Fixture {
    pool: LocalPool,
    lb: Rc<RefCell<Loopback>>,
    inbox: support::Inbox,
    timer: ManualTimer,
    available: Rc<Cell<bool>>,
}

impl Fixture {
    fn new() -> Self {
        let (lb, inbox) = echo_server(Limits::default());
        Self {
            pool: LocalPool::new(),
            lb: Rc::new(RefCell::new(lb)),
            inbox,
            timer: ManualTimer::default(),
            available: Rc::new(Cell::new(true)),
        }
    }

    fn channel<H: Hook>(&self, hooks: H) -> Channel<H> {
        let handle: SessionHandle = self.lb.borrow().client.handle();
        let available = self.available.clone();
        Channel::new(
            move || available.get().then(|| handle.clone()),
            Rc::new(self.timer.clone()),
            Rc::new(self.pool.spawner()),
            hooks,
        )
    }

    fn open(&mut self) {
        self.lb.borrow_mut().open_default();
        self.settle();
    }

    fn settle(&mut self) {
        settle(&mut self.pool, &self.lb);
    }

    fn advance(&mut self, ms: u64) {
        self.timer.advance_to(at(ms), &self.lb);
        self.settle();
    }
}

#[test]
fn hooks_run_in_order_around_a_unary_call() {
    let mut f = Fixture::new();
    f.open();
    let journal = Journal::default();
    let channel =
        f.channel((Recorder { name: "a", journal: journal.clone() }, Recorder { name: "b", journal: journal.clone() }));
    let rpc = channel.invoke_raw(UNARY, MethodKind::Unary, Some(Bytes::from_static(b"q")), CallOptions::default());
    f.settle();
    let server = f.inbox.take();
    assert_eq!(server.headers().get("x-a").map(String::as_str), Some("1"));
    assert_eq!(server.headers().get("x-b").map(String::as_str), Some("1"));
    assert_eq!(server.read().now_or_never().unwrap().unwrap(), Some(Bytes::from_static(b"qab")));
    server.write(Bytes::from_static(b"r")).unwrap();
    server.finish(Status::ok(), Metadata::new());
    f.settle();
    assert_eq!(rpc.result().now_or_never().unwrap().unwrap(), Bytes::from_static(b"r"));
    assert_eq!(
        journal.entries(),
        ["a:open", "b:open", "a:send", "b:send", "b:receive", "a:receive", "b:finish:Ok", "a:finish:Ok"]
    );
}

#[test]
fn an_attempt_without_a_session_is_retried() {
    let mut f = Fixture::new();
    f.open();
    f.available.set(false);
    let seen = Rc::new(RefCell::new(Vec::new()));
    let channel = f.channel(Retry { backoff: backoff(), seen: seen.clone() });
    let rpc = channel.invoke_raw(UNARY, MethodKind::Unary, Some(Bytes::from_static(b"q")), CallOptions::default());
    f.settle();
    assert_eq!(*seen.borrow(), [(Code::Unavailable, 1)]);
    f.available.set(true);
    f.advance(100);
    let server = f.inbox.take();
    assert_eq!(server.read().now_or_never().unwrap().unwrap(), Some(Bytes::from_static(b"q")));
    server.write(Bytes::from_static(b"r")).unwrap();
    server.finish(Status::ok(), Metadata::new());
    f.settle();
    assert_eq!(rpc.result().now_or_never().unwrap().unwrap(), Bytes::from_static(b"r"));
}

#[test]
fn a_failed_attempt_replays_the_written_stream() {
    let mut f = Fixture::new();
    f.open();
    let seen = Rc::new(RefCell::new(Vec::new()));
    let channel = f.channel(Retry { backoff: backoff(), seen: seen.clone() });
    let rpc = channel.invoke_raw(CLIENT_STREAM, MethodKind::ClientStreaming, None, CallOptions::default());
    f.settle();
    let writes = async {
        rpc.write(Bytes::from_static(b"1")).await.unwrap();
        rpc.write(Bytes::from_static(b"2")).await.unwrap();
        rpc.close_send().unwrap();
    };
    f.pool.run_until(writes);
    f.settle();
    f.inbox.take().abort(Status::new(Code::Unavailable, "replica restarting"));
    f.settle();
    assert_eq!(*seen.borrow(), [(Code::Unavailable, 1)]);
    f.advance(100);
    let server = f.inbox.take();
    let mut got = Vec::new();
    while let Some(bytes) = server.read().now_or_never().unwrap().unwrap() {
        got.push(bytes);
    }
    assert_eq!(got, [Bytes::from_static(b"1"), Bytes::from_static(b"2")]);
    server.write(Bytes::from_static(b"done")).unwrap();
    server.finish(Status::ok(), Metadata::new());
    f.settle();
    assert_eq!(rpc.result().now_or_never().unwrap().unwrap(), Bytes::from_static(b"done"));
}

#[test]
fn headers_commit_the_attempt() {
    let mut f = Fixture::new();
    f.open();
    let seen = Rc::new(RefCell::new(Vec::new()));
    let channel = f.channel(Retry { backoff: backoff(), seen: seen.clone() });
    let rpc = channel.invoke_raw(BIDI, MethodKind::Bidi, None, CallOptions::default());
    f.settle();
    let server = f.inbox.take();
    server.send_headers(Metadata::new()).unwrap();
    f.settle();
    server.abort(Status::new(Code::Unavailable, "late"));
    f.settle();
    assert!(seen.borrow().is_empty());
    assert_eq!(rpc.status().map(|s| s.code), Some(Code::Unavailable));
}

#[test]
fn the_deadline_ends_a_call_waiting_for_a_retry() {
    let mut f = Fixture::new();
    f.open();
    f.available.set(false);
    let seen = Rc::new(RefCell::new(Vec::new()));
    let journal = Journal::default();
    let channel = f.channel((Recorder { name: "a", journal: journal.clone() }, Retry { backoff: backoff(), seen }));
    let options = CallOptions { deadline: Some(at(50)), ..CallOptions::default() };
    let rpc = channel.invoke_raw(UNARY, MethodKind::Unary, Some(Bytes::new()), options);
    f.settle();
    f.advance(50);
    assert_eq!(rpc.status().map(|s| s.code), Some(Code::DeadlineExceeded));
    assert_eq!(journal.entries().last().map(String::as_str), Some("a:finish:DeadlineExceeded"));
}

#[test]
fn a_cancellation_token_cancels_the_call() {
    let mut f = Fixture::new();
    f.open();
    let channel = f.channel(());
    let source = CancelSource::new();
    let options = CallOptions { cancellation: source.token(), ..CallOptions::default() };
    let rpc = channel.invoke_raw(BIDI, MethodKind::Bidi, None, options);
    f.settle();
    let server = f.inbox.take();
    source.cancel();
    f.settle();
    assert_eq!(rpc.status().map(|s| s.code), Some(Code::Cancelled));
    assert!(server.cancelled().now_or_never().is_some());
}

#[test]
fn dropping_the_handle_cancels_the_call() {
    let mut f = Fixture::new();
    f.open();
    let channel = f.channel(());
    let rpc = channel.invoke_raw(BIDI, MethodKind::Bidi, None, CallOptions::default());
    f.settle();
    let server = f.inbox.take();
    drop(rpc);
    f.settle();
    assert!(server.cancelled().now_or_never().is_some());
}

struct Rewrite;

impl Hook for Rewrite {
    type CallState = ();

    async fn finish(&self, _: &CallInfo, status: Status, _: &CallContext, (): &()) -> Status {
        if status.code == Code::NotFound { Status::new(Code::FailedPrecondition, "rewritten") } else { status }
    }
}

#[test]
fn finish_can_replace_the_status() {
    let mut f = Fixture::new();
    f.open();
    let channel = f.channel(Rewrite);
    let rpc = channel.invoke_raw(UNARY, MethodKind::Unary, Some(Bytes::new()), CallOptions::default());
    f.settle();
    f.inbox.take().abort(Status::new(Code::NotFound, "missing"));
    f.settle();
    let error = rpc.result().now_or_never().unwrap().unwrap_err();
    assert_eq!(error.code, Code::FailedPrecondition);
}

#[test]
fn bidi_reads_and_writes_interleave() {
    let mut f = Fixture::new();
    f.open();
    let channel = f.channel(());
    let rpc = channel.invoke_raw(BIDI, MethodKind::Bidi, None, CallOptions::default());
    f.settle();
    let server = f.inbox.take();
    for round in 0..3_u8 {
        f.pool.run_until(rpc.write(Bytes::from(vec![round]))).unwrap();
        f.settle();
        let request = server.read().now_or_never().unwrap().unwrap().unwrap();
        server.write(request).unwrap();
        f.settle();
        assert_eq!(rpc.read().now_or_never().unwrap().unwrap(), Some(Bytes::from(vec![round])));
    }
    rpc.close_send().unwrap();
    f.settle();
    assert_eq!(server.read().now_or_never().unwrap().unwrap(), None);
    server.finish(Status::ok(), Metadata::from([("t".into(), "v".into())]));
    f.settle();
    assert_eq!(rpc.read().now_or_never().unwrap().unwrap(), None);
    assert_eq!(rpc.trailers().get("t").map(String::as_str), Some("v"));
}

#[test]
fn backoff_grows_caps_and_stops() {
    let policy = ExponentialBackoff { jitter: 0.5, ..backoff() };
    assert_eq!(policy.delay(1, 0.5), Some(Duration::from_millis(100)));
    assert_eq!(policy.delay(2, 0.5), Some(Duration::from_millis(200)));
    assert_eq!(policy.delay(1, 0.0), Some(Duration::from_millis(50)));
    assert_eq!(policy.delay(3, 0.5), None);
    assert_eq!(policy.delay(0, 0.5), None);
    assert_eq!(policy.delay(1, 2.0), None);
    let capped = ExponentialBackoff { max_attempts: 10, jitter: 0.0, ..backoff() };
    assert_eq!(capped.delay(9, 0.5), Some(Duration::from_secs(1)));
}

#[derive(Clone, PartialEq, prost::Message)]
struct Text {
    #[prost(string, tag = "1")]
    value: String,
}

struct EchoUnary;

impl ws_proto::Method for EchoUnary {
    type Request = Text;
    type Response = Text;
    type Kind = ws_proto::channel::Unary;
    const PATH: &'static str = UNARY;
    const KIND: MethodKind = MethodKind::Unary;
}

struct EchoBidi;

impl ws_proto::Method for EchoBidi {
    type Request = Text;
    type Response = Text;
    type Kind = ws_proto::channel::Bidi;
    const PATH: &'static str = BIDI;
    const KIND: MethodKind = MethodKind::Bidi;
}

#[test]
fn a_typed_call_decodes_before_finish() {
    let mut f = Fixture::new();
    f.open();
    let journal = Journal::default();
    let channel = f.channel(Recorder { name: "a", journal: journal.clone() });
    let rpc = channel.invoke::<EchoUnary>(Some(Text { value: "q".into() }), CallOptions::default());
    f.settle();
    let server = f.inbox.take();
    server.write(Bytes::from_static(&[0xff, 0xff])).unwrap();
    server.finish(Status::ok(), Metadata::new());
    f.settle();
    let error = rpc.result().now_or_never().unwrap().unwrap_err();
    assert_eq!(error.code, Code::DataLoss);
    assert_eq!(rpc.status().map(|s| s.code), Some(Code::DataLoss));
    assert_eq!(journal.entries().last().map(String::as_str), Some("a:finish:DataLoss"));
}

#[test]
fn a_typed_response_keeps_its_wire_bytes() {
    let mut f = Fixture::new();
    f.open();
    let channel = f.channel(());
    let rpc = channel.invoke::<EchoUnary>(Some(Text { value: "q".into() }), CallOptions::default());
    f.settle();
    let server = f.inbox.take();
    let mut wire = prost::Message::encode_to_vec(&Text { value: "r".into() });
    wire.extend_from_slice(&[0x10, 0x07]);
    server.write(Bytes::from(wire.clone())).unwrap();
    server.finish(Status::ok(), Metadata::new());
    f.settle();
    let (bytes, value) = rpc.result_with_bytes().now_or_never().unwrap().unwrap();
    assert_eq!(value.value, "r");
    assert_eq!(bytes, Bytes::from(wire));
}

#[test]
fn work_cancelled_before_the_first_poll_never_opens() {
    let mut f = Fixture::new();
    f.open();
    let journal = Journal::default();
    let channel = f.channel(Recorder { name: "a", journal: journal.clone() });
    let source = CancelSource::new();
    let options = CallOptions { cancellation: source.token(), ..CallOptions::default() };
    let rpc = channel.invoke_raw(UNARY, MethodKind::Unary, Some(Bytes::new()), options);
    source.cancel();
    f.settle();
    assert_eq!(f.inbox.len(), 0);
    assert_eq!(rpc.status().map(|s| s.code), Some(Code::Cancelled));
    assert_eq!(journal.entries(), Vec::<String>::new());
}

#[test]
fn a_dropped_read_frees_the_read_side() {
    let mut f = Fixture::new();
    f.open();
    let channel = f.channel(());
    let rpc = channel.bidi::<EchoBidi>(CallOptions::default());
    f.settle();
    let server = f.inbox.take();
    assert!(rpc.read().now_or_never().is_none());
    server.write(Bytes::from(prost::Message::encode_to_vec(&Text { value: "x".into() }))).unwrap();
    f.settle();
    assert_eq!(rpc.read().now_or_never().unwrap().unwrap().map(|t| t.value), Some("x".into()));
}

#[test]
fn a_handle_dropped_before_the_first_poll_runs_no_hooks() {
    let mut f = Fixture::new();
    f.open();
    let journal = Journal::default();
    let channel = f.channel(Recorder { name: "a", journal: journal.clone() });
    drop(channel.invoke_raw(BIDI, MethodKind::Bidi, None, CallOptions::default()));
    f.settle();
    assert_eq!(f.inbox.len(), 0);
    assert_eq!(journal.entries(), Vec::<String>::new());
}

#[test]
fn a_write_after_the_token_fired_sends_nothing() {
    let mut f = Fixture::new();
    f.open();
    let channel = f.channel(());
    let source = CancelSource::new();
    let options = CallOptions { cancellation: source.token(), ..CallOptions::default() };
    let rpc = channel.invoke_raw(BIDI, MethodKind::Bidi, None, options);
    f.settle();
    let server = f.inbox.take();
    source.cancel();
    let write = rpc.write(Bytes::from_static(b"late")).now_or_never().unwrap();
    assert_eq!(write.unwrap_err().code, Code::Cancelled);
    assert_eq!(rpc.close_send().unwrap_err().code, Code::Cancelled);
    f.settle();
    assert_eq!(server.read().now_or_never().unwrap().unwrap_err().code, Code::Cancelled);
}

#[test]
fn a_deadline_passed_before_the_first_poll_runs_no_hooks() {
    let mut f = Fixture::new();
    f.open();
    let journal = Journal::default();
    let channel = f.channel(Recorder { name: "a", journal: journal.clone() });
    let options = CallOptions { deadline: Some(at(10)), ..CallOptions::default() };
    let rpc = channel.invoke_raw(UNARY, MethodKind::Unary, Some(Bytes::new()), options);
    f.timer.advance_to(at(10), &f.lb);
    f.settle();
    assert_eq!(rpc.status().map(|s| s.code), Some(Code::DeadlineExceeded));
    assert_eq!(f.inbox.len(), 0);
    assert_eq!(journal.entries(), Vec::<String>::new());
}
