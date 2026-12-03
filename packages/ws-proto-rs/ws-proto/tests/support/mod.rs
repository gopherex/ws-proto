#![allow(dead_code, clippy::unwrap_used)]

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::Duration;

use futures::executor::LocalPool;
use futures::future::LocalBoxFuture;
use ws_proto::channel::Timer;
use ws_proto::server::{Handler, ServerCall};
use ws_proto::testing::Loopback;
use ws_proto::{Instant, Limits, MethodKind};

pub const UNARY: &str = "/echo.v1.EchoService/Unary";
pub const SERVER_STREAM: &str = "/echo.v1.EchoService/ServerStream";
pub const CLIENT_STREAM: &str = "/echo.v1.EchoService/ClientStream";
pub const BIDI: &str = "/echo.v1.EchoService/Bidi";

pub fn at(ms: u64) -> Instant {
    Instant::from_origin(Duration::from_millis(ms))
}

#[derive(Clone, Default)]
pub struct Inbox(Arc<Mutex<Vec<ServerCall>>>);

impl Inbox {
    pub fn handler(&self) -> Handler {
        let inbox = self.0.clone();
        Arc::new(move |call| inbox.lock().unwrap().push(call))
    }

    pub fn take(&self) -> ServerCall {
        let mut calls = self.0.lock().unwrap();
        assert!(!calls.is_empty(), "no inbound call");
        calls.remove(0)
    }

    pub fn len(&self) -> usize {
        self.0.lock().unwrap().len()
    }
}

pub fn echo_server(limits: Limits) -> (Loopback, Inbox) {
    let loopback = Loopback::new(limits);
    let inbox = Inbox::default();
    for (path, kind) in [
        (UNARY, MethodKind::Unary),
        (SERVER_STREAM, MethodKind::ServerStreaming),
        (CLIENT_STREAM, MethodKind::ClientStreaming),
        (BIDI, MethodKind::Bidi),
    ] {
        assert!(loopback.server.register(path, kind, inbox.handler()));
    }
    (loopback, inbox)
}

#[derive(Default)]
struct Clock {
    now: Instant,
    sleepers: Vec<(Instant, Waker)>,
}

/// A manual timer sharing its time with the loopback: `advance` moves both.
#[derive(Clone, Default)]
pub struct ManualTimer(Rc<RefCell<Clock>>);

impl ManualTimer {
    pub fn advance_to(&self, now: Instant, loopback: &RefCell<Loopback>) {
        let due: Vec<Waker> = {
            let mut clock = self.0.borrow_mut();
            clock.now = now;
            let (due, later) = clock.sleepers.drain(..).partition(|(at, _)| *at <= now);
            clock.sleepers = later;
            due.into_iter().map(|(_, waker)| waker).collect()
        };
        loopback.borrow_mut().advance_to(now);
        for waker in due {
            waker.wake();
        }
    }
}

impl Timer for ManualTimer {
    fn now(&self) -> Instant {
        self.0.borrow().now
    }

    fn sleep_until(&self, at: Instant) -> LocalBoxFuture<'static, ()> {
        let clock = self.0.clone();
        Box::pin(std::future::poll_fn(move |cx| {
            let mut clock = clock.borrow_mut();
            if clock.now >= at {
                return Poll::Ready(());
            }
            clock.sleepers.push((at, cx.waker().clone()));
            Poll::Pending
        }))
    }
}

/// Runs tasks and delivers frames until neither makes progress.
pub fn settle(pool: &mut LocalPool, loopback: &RefCell<Loopback>) {
    loop {
        pool.run_until_stalled();
        if !loopback.borrow_mut().step() {
            pool.run_until_stalled();
            if !loopback.borrow_mut().step() {
                return;
            }
        }
    }
}
