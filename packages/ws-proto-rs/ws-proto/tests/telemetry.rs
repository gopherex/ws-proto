//! Dedicated binary: installs one global test subscriber without touching other tests' dispatchers.
#![allow(clippy::unwrap_used)]

mod support;

use std::cell::RefCell;
use std::rc::Rc;

use bytes::Bytes;
use futures::executor::LocalPool;
use support::{ManualTimer, UNARY, at};
use ws_proto::channel::{CallOptions, Channel};
use ws_proto::{Limits, MethodKind, SUBPROTOCOL, Session};

#[test]
fn terminal_call_emits_span_status_and_lifecycle_metrics() {
    use tracing::field::Visit;
    use tracing_subscriber::layer::{Context, SubscriberExt};
    struct Fields<'a>(&'a RefCell<Vec<String>>);
    impl Visit for Fields<'_> {
        fn record_debug(&mut self, field: &tracing::field::Field, _: &dyn std::fmt::Debug) {
            self.0.borrow_mut().push(field.name().to_owned());
        }
    }
    struct Seen(std::sync::Arc<std::sync::Mutex<Vec<String>>>);
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Seen {
        fn on_record(&self, _: &tracing::Id, record: &tracing::span::Record<'_>, _: Context<'_, S>) {
            let fields = RefCell::new(Vec::new());
            record.record(&mut Fields(&fields));
            self.0.lock().unwrap().extend(fields.into_inner());
        }
        fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
            let fields = RefCell::new(Vec::new());
            event.record(&mut Fields(&fields));
            self.0.lock().unwrap().extend(fields.into_inner());
        }
    }
    let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(Seen(events.clone()))).unwrap();
    let pool = LocalPool::new();
    let channel = Channel::new(|| None, Rc::new(ManualTimer::default()), Rc::new(pool.spawner()), ());
    let call = channel.invoke_raw(UNARY, MethodKind::Unary, Some(Bytes::new()), CallOptions::default());
    call.cancel();
    let session = Session::new(Limits { max_frame_bytes: 1, ..Limits::default() });
    session.opened(SUBPROTOCOL, at(0));
    session.receive(&[0x08, 0x01]);
    let events = events.lock().unwrap();
    for expected in [
        "rpc.status_code",
        "histogram.wsrpc.call.duration",
        "monotonic_counter.wsrpc.calls",
        "gauge.wsrpc.open_streams",
        "monotonic_counter.wsrpc.frame_overflow",
    ] {
        assert!(events.iter().any(|key| key == expected), "missing {expected}: {events:?}");
    }
}
