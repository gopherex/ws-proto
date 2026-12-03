//! Against the Go fixture `tests/mobile-server`: `scripts/with-mobile-server.sh cargo test -p ws-proto-echo --test
//! interop -- --include-ignored`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::unused_async_trait_impl)]

use std::rc::Rc;
use std::time::Duration;

use prost::Message;
use ws_proto::channel::{CallOptions, Channel};
use ws_proto::tokio::{Clock, LocalSpawner, run};
use ws_proto::{CancelSource, Code, Limits, Metadata, Session, SessionHandle};
use ws_proto_echo::echo::v1::echo_service_ws::{Bidi, ClientStream, ServerStream, Unary};
use ws_proto_echo::echo::v1::{BidiRequest, ClientStreamRequest, ServerStreamRequest, UnaryRequest};

fn url() -> String {
    std::env::var("WS_PROTO_TEST_URL").expect("WS_PROTO_TEST_URL: run through scripts/with-mobile-server.sh")
}

async fn with_channel<T>(test: impl AsyncFnOnce(&Channel<()>, &Session, Clock) -> T) -> T {
    let clock = Clock::new();
    let session = Rc::new(Session::new(Limits::default()));
    let driver = {
        let session = Rc::clone(&session);
        tokio::task::spawn_local(async move { run(&session, &url(), clock).await })
    };
    let handle: SessionHandle = session.handle();
    let channel = Channel::new(move || Some(handle.clone()), Rc::new(clock), Rc::new(LocalSpawner), ());
    let result = test(&channel, &session, clock).await;
    drop(channel);
    session.close();
    let _ = driver.await;
    result
}

fn local<F: Future>(future: F) -> F::Output {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    tokio::task::LocalSet::new().block_on(&runtime, future)
}

fn options() -> CallOptions {
    CallOptions {
        headers: Metadata::from([("x-test".into(), "rust".into())]),
        deadline: None,
        ..CallOptions::default()
    }
}

#[test]
#[ignore = "needs the Go fixture"]
fn unary_carries_metadata_both_ways() {
    local(with_channel(async |channel, _, _| {
        let rpc = channel.invoke::<Unary>(Some(UnaryRequest { name: "rust".into() }), options());
        assert_eq!(rpc.result().await.unwrap().greeting, "hello rust");
        assert_eq!(rpc.headers().get("x-header").map(String::as_str), Some("ready"));
        assert_eq!(rpc.headers().get("x-echo").map(String::as_str), Some("rust"));
        assert_eq!(rpc.trailers().get("x-trailer").map(String::as_str), Some("done"));
    }));
}

#[test]
#[ignore = "needs the Go fixture"]
fn a_detailed_error_keeps_its_details() {
    local(with_channel(async |channel, _, _| {
        let status = channel.unary::<Unary>(UnaryRequest { name: "!error".into() }, options()).await.unwrap_err();
        assert_eq!((status.code, status.message.as_str()), (Code::InvalidArgument, "mobile-error"));
        assert_eq!(status.details.len(), 1);
        let any = prost_types_any(&status.details[0]);
        assert_eq!(any.0, "type.googleapis.com/google.protobuf.StringValue");
        assert_eq!(String::decode(any.1.as_slice()).unwrap(), "mobile-detail");
    }));
}

#[test]
#[ignore = "needs the Go fixture"]
fn a_missing_unary_response_is_internal() {
    local(with_channel(async |channel, _, _| {
        let status = channel.unary::<Unary>(UnaryRequest { name: "!empty".into() }, options()).await.unwrap_err();
        assert_eq!(status.code, Code::Internal);
    }));
}

#[test]
#[ignore = "needs the Go fixture"]
fn server_stream_and_client_stream() {
    local(with_channel(async |channel, _, _| {
        let rpc = channel.server_streaming::<ServerStream>(ServerStreamRequest { count: 3 }, options());
        let mut got = Vec::new();
        while let Some(response) = rpc.read().await.unwrap() {
            got.push(response.index);
        }
        assert_eq!(got, [0, 1, 2]);

        let rpc = channel.client_streaming::<ClientStream>(options());
        for value in [5, 6, 7] {
            rpc.write(ClientStreamRequest { value }).await.unwrap();
        }
        rpc.close_send().unwrap();
        assert_eq!(rpc.result().await.unwrap().sum, 18);
    }));
}

#[test]
#[ignore = "needs the Go fixture"]
fn bidi_echoes_and_ends() {
    local(with_channel(async |channel, _, _| {
        let rpc = channel.bidi::<Bidi>(options());
        rpc.write(BidiRequest { text: "x".into() }).await.unwrap();
        assert_eq!(rpc.read().await.unwrap().map(|r| r.echo), Some("echo:x".to_owned()));
        rpc.write(BidiRequest { text: "!end".into() }).await.unwrap();
        assert_eq!(rpc.read().await.unwrap(), None);
        assert_eq!(rpc.status().map(|s| s.code), Some(Code::Ok));
    }));
}

#[test]
#[ignore = "needs the Go fixture"]
fn cancellation_reaches_the_server() {
    local(with_channel(async |channel, _, _| {
        let source = CancelSource::new();
        let mut options = options();
        options.headers.insert("x-probe-id".into(), "rust-cancel".into());
        options.cancellation = source.token();
        let rpc = channel.invoke::<Unary>(Some(UnaryRequest { name: "!wait".into() }), options);
        rpc.headers_ready().await;
        source.cancel();
        assert_eq!(rpc.result().await.unwrap_err().code, Code::Cancelled);
        let probe = probe_url("rust-cancel");
        for _ in 0..50 {
            let state = http_get(&probe).await;
            if state.contains("\"finished\":true") {
                assert!(state.contains("\"cancelled\":true"), "{state}");
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("the server never saw the cancellation");
    }));
}

#[test]
#[ignore = "needs the Go fixture"]
fn a_deadline_ends_the_call() {
    local(with_channel(async |channel, _, clock| {
        let mut options = options();
        options.deadline = Some(clock.now().saturating_add(Duration::from_millis(100)));
        let status = channel.unary::<Unary>(UnaryRequest { name: "!wait".into() }, options).await.unwrap_err();
        assert_eq!(status.code, Code::DeadlineExceeded);
    }));
}

#[test]
#[ignore = "needs the Go fixture"]
fn conn_end_ends_the_session_without_retry() {
    local(with_channel(async |channel, session, _| {
        let status = channel.unary::<Unary>(UnaryRequest { name: "!conn-end".into() }, options()).await.unwrap_err();
        assert_eq!(status.code, Code::PermissionDenied);
        let end = session.ended().await;
        assert_eq!((end.status.code, end.retryable), (Code::PermissionDenied, false));
    }));
}

fn prost_types_any(bytes: &[u8]) -> (String, Vec<u8>) {
    #[derive(Clone, PartialEq, Message)]
    struct Any {
        #[prost(string, tag = "1")]
        type_url: String,
        #[prost(bytes = "vec", tag = "2")]
        value: Vec<u8>,
    }
    let any = Any::decode(bytes).unwrap();
    (any.type_url, any.value)
}

fn probe_url(id: &str) -> String {
    let address = url().trim_start_matches("ws://").trim_end_matches('/').to_owned();
    format!("{address}/probe?id={id}")
}

async fn http_get(address_and_path: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (host, path) = address_and_path.split_once('/').unwrap();
    let mut stream = tokio::net::TcpStream::connect(host).await.unwrap();
    let request = format!("GET /{path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    response
}

#[cfg(feature = "otel")]
#[test]
#[ignore = "needs the Go fixture"]
fn rust_open_parents_the_go_handler_span() {
    use opentelemetry::propagation::{Extractor, TextMapPropagator};
    use opentelemetry::trace::{TraceContextExt, TracerProvider};
    use opentelemetry_sdk::propagation::TraceContextPropagator;
    use tracing::Instrument;
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    use tracing_subscriber::layer::SubscriberExt;

    struct Headers(Metadata);
    impl Extractor for Headers {
        fn get(&self, key: &str) -> Option<&str> {
            self.0.get(key).map(String::as_str)
        }
        fn keys(&self) -> Vec<&str> {
            self.0.keys().map(String::as_str).collect()
        }
    }
    use opentelemetry_sdk::error::OTelSdkResult;
    use opentelemetry_sdk::trace::{SdkTracerProvider, Span, SpanData, SpanProcessor};
    use std::sync::{Arc, Mutex};

    #[derive(Debug, Clone, Default)]
    struct Collected(Arc<Mutex<Vec<SpanData>>>);
    impl SpanProcessor for Collected {
        fn on_start(&self, _: &mut Span, _: &opentelemetry::Context) {}
        fn on_end(&self, span: SpanData) {
            self.0.lock().unwrap().push(span);
        }
        fn force_flush(&self) -> OTelSdkResult {
            Ok(())
        }
        fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
            Ok(())
        }
    }
    let collected = Collected::default();
    let sdk = SdkTracerProvider::builder().with_span_processor(collected.clone()).build();
    let subscriber =
        tracing_subscriber::registry().with(tracing_opentelemetry::layer().with_tracer(sdk.tracer("test")));
    tracing::subscriber::set_global_default(subscriber).unwrap();
    {
        let kernel = tracing::info_span!("kernel");
        let parent = TraceContextPropagator::new().extract_with_context(
            &opentelemetry::Context::new(),
            &Headers(Metadata::from([
                ("traceparent".into(), "00-00000000000000000000000000000123-0000000000000456-01".into()),
                ("tracestate".into(), "test=interop".into()),
            ])),
        );
        kernel.set_parent(parent).unwrap();
        let context = kernel.context();
        let kernel_span = context.span().span_context().span_id().to_string();
        let go_parent = local(
            with_channel(async |channel, _, _| {
                let options = CallOptions {
                    headers: Metadata::from([("x-test".into(), "rust-otel".into())]),
                    ..CallOptions::default()
                };
                let rpc = channel.invoke::<Unary>(Some(UnaryRequest { name: "trace".into() }), options);
                assert_eq!(rpc.result().await.unwrap().greeting, "hello trace");
                let headers = rpc.headers();
                assert_eq!(headers["x-otel-trace"], "00000000000000000000000000000123");
                assert_eq!(headers["x-otel-tracestate"], "test=interop");
                assert_ne!(headers["x-otel-parent"], "0000000000000000");
                assert_ne!(headers["x-otel-parent"], kernel_span);
                assert_ne!(headers["x-otel-parent"], headers["x-otel-span"]);
                headers["x-otel-parent"].clone()
            })
            .instrument(kernel),
        );
        let finished = collected.0.lock().unwrap();
        let sender = finished
            .iter()
            .find(|span| span.name == "wsrpc.call" && span.parent_span_id.to_string() == kernel_span)
            .unwrap();
        assert_eq!(sender.parent_span_id.to_string(), kernel_span);
        assert_eq!(sender.span_context.span_id().to_string(), go_parent);
    }
}
