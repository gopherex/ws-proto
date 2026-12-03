use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};

use tracing::{Level, Span, field};

use crate::{Code, Metadata, MethodKind};

const TARGET: &str = "ws_proto::metrics";

#[derive(Debug, Clone, Copy)]
pub(crate) enum Side {
    Client,
    Server,
}

impl Side {
    const fn label(self) -> &'static str {
        match self {
            Self::Client => "client",
            Self::Server => "server",
        }
    }

    fn open(self) -> &'static AtomicU64 {
        static CLIENT: AtomicU64 = AtomicU64::new(0);
        static SERVER: AtomicU64 = AtomicU64::new(0);
        match self {
            Self::Client => &CLIENT,
            Self::Server => &SERVER,
        }
    }

    pub(crate) fn overflow(self, count: u64) {
        tracing::event!(target: TARGET, Level::INFO, monotonic_counter.wsrpc.frame_overflow = count, rpc.side = self.label());
    }

    fn report_open(self) {
        tracing::event!(target: TARGET, Level::INFO, gauge.wsrpc.open_streams = self.open().load(Ordering::Relaxed), rpc.side = self.label());
    }
}

#[derive(Debug)]
pub(crate) struct Observation {
    span: Span,
    side: Side,
    start: web_time::Instant,
    finished: bool,
}

impl Observation {
    pub(crate) fn start(side: Side, method: &str, kind: MethodKind, headers: &Metadata) -> Self {
        let span = tracing::info_span!(
            "wsrpc.call", rpc.method = method, rpc.kind = ?kind, rpc.side = side.label(), rpc.status_code = field::Empty,
            otel.kind = side.label(), otel.status_code = field::Empty,
        );
        if matches!(side, Side::Server) {
            propagation::parent(&span, headers);
        }
        side.open().fetch_add(1, Ordering::Relaxed);
        side.report_open();
        Self { span, side, start: web_time::Instant::now(), finished: false }
    }

    pub(crate) fn span(&self) -> Span {
        self.span.clone()
    }

    pub(crate) fn finish(mut self, code: Code) {
        self.record(code);
    }

    fn record(&mut self, code: Code) {
        self.finished = true;
        self.span.record("rpc.status_code", code as i32);
        if matches!(code, Code::Unknown | Code::Internal | Code::Unavailable | Code::DataLoss) {
            self.span.record("otel.status_code", "ERROR");
        }
        self.side.open().fetch_sub(1, Ordering::Relaxed);
        let report = || {
            let side = self.side.label();
            let status = code as i64;
            tracing::event!(target: TARGET, Level::INFO, histogram.wsrpc.call.duration = self.start.elapsed().as_secs_f64(), rpc.side = side, rpc.status_code = status);
            tracing::event!(target: TARGET, Level::INFO, monotonic_counter.wsrpc.calls = 1u64, rpc.side = side, rpc.status_code = status);
            self.side.report_open();
        };
        if self.span.with_subscriber(|(_, dispatcher)| tracing::dispatcher::with_default(dispatcher, report)).is_none()
        {
            report();
        }
    }
}

impl Drop for Observation {
    fn drop(&mut self) {
        if !self.finished {
            self.record(Code::Cancelled);
        }
    }
}

pub(crate) use propagation::inject;

#[cfg(not(feature = "otel"))]
mod propagation {
    use super::{Metadata, Span};

    pub(super) fn parent(_: &Span, _: &Metadata) {}
    pub(crate) fn inject(_: &Span, _: &mut Metadata) {}
}

#[cfg(feature = "otel")]
mod propagation {
    use super::{Metadata, Span};
    use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator};
    use opentelemetry::trace::TraceContextExt;
    use opentelemetry_sdk::propagation::TraceContextPropagator;
    use tracing_opentelemetry::OpenTelemetrySpanExt;

    struct In<'a>(&'a Metadata);
    struct Out<'a>(&'a mut Metadata);

    impl Extractor for In<'_> {
        fn get(&self, name: &str) -> Option<&str> {
            if let Some(value) = self.0.get(name) {
                return Some(value);
            }
            let mut matches = self.0.iter().filter(|(key, _)| key.eq_ignore_ascii_case(name));
            let value = matches.next()?.1;
            matches.next().is_none().then_some(value)
        }

        fn keys(&self) -> Vec<&str> {
            self.0.keys().map(String::as_str).collect()
        }
    }

    impl Injector for Out<'_> {
        fn set(&mut self, name: &str, value: String) {
            self.0.insert(name.to_owned(), value);
        }
    }

    pub(super) fn parent(span: &Span, headers: &Metadata) {
        let context = TraceContextPropagator::new().extract_with_context(&opentelemetry::Context::new(), &In(headers));
        if context.span().span_context().is_valid() {
            let _ = span.set_parent(context);
        }
    }

    pub(crate) fn inject(span: &Span, headers: &mut Metadata) {
        if headers.keys().any(|key| key.eq_ignore_ascii_case("traceparent")) {
            return;
        }
        TraceContextPropagator::new().inject_context(&span.context(), &mut Out(headers));
    }
}

// Recording a span or event may call a subscriber. Queue terminal observations while the protocol
// state is locked; drop the mutex guard before delivering them to that subscriber.
#[derive(Debug, Default)]
pub(crate) struct Deferred {
    pub(crate) completed: Vec<(Observation, Code)>,
    pub(crate) overflows: u64,
}

pub(crate) trait Observed {
    const SIDE: Side;
    fn deferred(&mut self) -> &mut Deferred;
}

pub(crate) struct Guard<'a, T: Observed> {
    state: MutexGuard<'a, T>,
    notifications: Notifications,
}

struct Notifications(Side, Deferred);

impl Drop for Notifications {
    fn drop(&mut self) {
        for (call, code) in std::mem::take(&mut self.1.completed) {
            call.finish(code);
        }
        if self.1.overflows != 0 {
            self.0.overflow(self.1.overflows);
        }
    }
}

impl<T: Observed> Drop for Guard<'_, T> {
    fn drop(&mut self) {
        self.notifications.1 = std::mem::take(self.state.deferred());
    }
}

impl<T: Observed> Deref for Guard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.state
    }
}

impl<T: Observed> DerefMut for Guard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.state
    }
}

pub(crate) fn lock<T: Observed>(mutex: &Mutex<T>) -> Guard<'_, T> {
    Guard { state: crate::lock(mutex), notifications: Notifications(T::SIDE, Deferred::default()) }
}
