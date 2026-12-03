#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::unused_async_trait_impl)]

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

use futures::channel::mpsc;
use futures::executor::LocalPool;
use futures::future::{BoxFuture, LocalBoxFuture};
use futures::task::LocalSpawnExt;
use futures::{FutureExt, StreamExt};
use ws_proto::channel::{CallOptions, Channel, Timer};
use ws_proto::server::{Spawn, Typed};
use ws_proto::testing::Loopback;
use ws_proto::{Code, Instant, Limits, Metadata, Status};
use ws_proto_echo::echo::v1::echo_service_ws::{
    Bidi, ClientStream, EchoServiceServer, ServerStream, Unary, register_echo_service,
};
use ws_proto_echo::echo::v1::{
    BidiRequest, BidiResponse, ClientStreamRequest, ClientStreamResponse, ServerStreamRequest, ServerStreamResponse,
    UnaryRequest, UnaryResponse,
};

struct Echo;

impl EchoServiceServer for Echo {
    async fn unary(&self, call: Typed<Unary>) {
        let request = call.read().await.ok().flatten().unwrap_or_default();
        if request.name == "!error" {
            call.abort(Status::new(Code::InvalidArgument, "bad name"));
            return;
        }
        call.respond(Ok(UnaryResponse { greeting: format!("hello {}", request.name) }));
    }

    async fn server_stream(&self, call: Typed<ServerStream>) {
        let count = call.read().await.ok().flatten().unwrap_or_default().count;
        for index in 0..count {
            if call.write(&ServerStreamResponse { index }).is_err() {
                return;
            }
        }
        call.finish(Status::ok(), Metadata::from([("x-trailer".into(), "done".into())]));
    }

    async fn client_stream(&self, call: Typed<ClientStream>) {
        let mut sum = 0;
        loop {
            match call.read().await {
                Ok(Some(request)) => sum += request.value,
                Ok(None) => break,
                Err(status) => return call.abort(status),
            }
        }
        call.respond(Ok(ClientStreamResponse { sum }));
    }

    async fn bidi(&self, call: Typed<Bidi>) {
        while let Ok(Some(request)) = call.read().await {
            if call.write(&BidiResponse { echo: format!("echo:{}", request.text) }).is_err() {
                return;
            }
        }
        call.finish(Status::ok(), Metadata::new());
    }
}

struct Frozen;

impl Timer for Frozen {
    fn now(&self) -> Instant {
        Instant::default()
    }

    fn sleep_until(&self, _: Instant) -> LocalBoxFuture<'static, ()> {
        Box::pin(std::future::pending())
    }
}

struct Fixture {
    pool: LocalPool,
    loopback: Rc<RefCell<Loopback>>,
    channel: Channel<()>,
}

impl Fixture {
    fn new() -> Self {
        let pool = LocalPool::new();
        let loopback = Loopback::new(Limits::default());
        let (sender, mut receiver) = mpsc::unbounded::<BoxFuture<'static, ()>>();
        let spawn: Spawn = Arc::new(move |task| {
            let _ = sender.unbounded_send(task);
        });
        assert!(register_echo_service(&loopback.server, Arc::new(Echo), spawn));
        let spawner = pool.spawner();
        let local = spawner.clone();
        spawner
            .spawn_local(async move {
                while let Some(task) = receiver.next().await {
                    let _ = local.spawn_local(task);
                }
            })
            .unwrap();
        let handle = loopback.client.handle();
        let channel = Channel::new(move || Some(handle.clone()), Rc::new(Frozen), Rc::new(pool.spawner()), ());
        let loopback = Rc::new(RefCell::new(loopback));
        loopback.borrow_mut().open_default();
        Self { pool, loopback, channel }
    }

    fn run<T>(&mut self, future: impl Future<Output = T>) -> T {
        let mut future = Box::pin(future);
        loop {
            if let Some(value) = (&mut future).now_or_never() {
                return value;
            }
            self.pool.run_until_stalled();
            if let Some(value) = (&mut future).now_or_never() {
                return value;
            }
            assert!(self.loopback.borrow_mut().step(), "stalled");
        }
    }
}

#[test]
fn unary_answers() {
    let mut f = Fixture::new();
    let reply = f.channel.unary::<Unary>(UnaryRequest { name: "rust".into() }, CallOptions::default());
    assert_eq!(f.run(reply).unwrap().greeting, "hello rust");
}

#[test]
fn unary_refusal_reaches_the_caller() {
    let mut f = Fixture::new();
    let reply = f.channel.unary::<Unary>(UnaryRequest { name: "!error".into() }, CallOptions::default());
    let status = f.run(reply).unwrap_err();
    assert_eq!((status.code, status.message.as_str()), (Code::InvalidArgument, "bad name"));
}

#[test]
fn server_stream_delivers_every_response_and_trailers() {
    let mut f = Fixture::new();
    let rpc = f.channel.server_streaming::<ServerStream>(ServerStreamRequest { count: 5 }, CallOptions::default());
    let mut got = Vec::new();
    while let Some(response) = f.run(rpc.read()).unwrap() {
        got.push(response.index);
    }
    assert_eq!(got, [0, 1, 2, 3, 4]);
    assert_eq!(rpc.trailers().get("x-trailer").map(String::as_str), Some("done"));
}

#[test]
fn client_stream_sums() {
    let mut f = Fixture::new();
    let rpc = f.channel.client_streaming::<ClientStream>(CallOptions::default());
    for value in 1..=4 {
        f.run(rpc.write(ClientStreamRequest { value })).unwrap();
    }
    rpc.close_send().unwrap();
    assert_eq!(f.run(rpc.result()).unwrap().sum, 10);
}

#[test]
fn bidi_echoes_in_turn() {
    let mut f = Fixture::new();
    let rpc = f.channel.bidi::<Bidi>(CallOptions::default());
    for text in ["a", "b"] {
        f.run(rpc.write(BidiRequest { text: text.into() })).unwrap();
        assert_eq!(f.run(rpc.read()).unwrap().map(|r| r.echo), Some(format!("echo:{text}")));
    }
    rpc.close_send().unwrap();
    assert_eq!(f.run(rpc.read()).unwrap(), None);
    assert_eq!(rpc.status(), Some(Status::ok()));
}
