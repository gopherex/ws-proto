#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::unused_async_trait_impl)]

mod support;

use bytes::Bytes;
use futures::FutureExt;
use prost::Message;
use support::{BIDI, CLIENT_STREAM, SERVER_STREAM, UNARY, at, echo_server};
use ws_proto::testing::Direction;
use ws_proto::transport::{Frame, Kind};
use ws_proto::{Code, Limits, Metadata, MethodKind, Status, TIMEOUT_HEADER, Transmit};

fn ok() -> Status {
    Status::ok()
}

#[test]
fn unary_round_trip_carries_headers_and_trailers() {
    let (mut lb, inbox) = echo_server(Limits::default());
    lb.open_default();
    let mut headers = Metadata::new();
    headers.insert("x-request".into(), "1".into());
    let call = lb.client.start(UNARY, MethodKind::Unary, headers, None, lb.now());
    call.send(Bytes::from_static(b"ping")).unwrap();
    call.close_send();
    lb.drain();
    let server = inbox.take();
    assert_eq!(server.headers().get("x-request").map(String::as_str), Some("1"));
    assert_eq!(server.read().now_or_never().unwrap().unwrap(), Some(Bytes::from_static(b"ping")));
    assert_eq!(server.read().now_or_never().unwrap().unwrap(), None);
    server.send_headers(Metadata::from([("x-head".into(), "h".into())])).unwrap();
    server.write(Bytes::from_static(b"pong")).unwrap();
    server.finish(ok(), Metadata::from([("x-trail".into(), "t".into())]));
    lb.drain();
    assert_eq!(call.read().now_or_never().unwrap().unwrap(), Some(Bytes::from_static(b"pong")));
    assert_eq!(call.read().now_or_never().unwrap().unwrap(), None);
    assert_eq!(call.headers().get("x-head").map(String::as_str), Some("h"));
    assert_eq!(call.trailers().get("x-trail").map(String::as_str), Some("t"));
    assert_eq!(call.status(), Some(ok()));
}

#[test]
fn unary_result_waits_for_the_end() {
    let (mut lb, inbox) = echo_server(Limits::default());
    lb.open_default();
    let call = lb.client.start(UNARY, MethodKind::Unary, Metadata::new(), None, lb.now());
    call.send(Bytes::from_static(b"a")).unwrap();
    call.close_send();
    lb.drain();
    let server = inbox.take();
    server.write(Bytes::from_static(b"b")).unwrap();
    lb.drain();
    assert!(call.read().now_or_never().is_none());
    server.finish(ok(), Metadata::new());
    lb.drain();
    assert_eq!(call.read().now_or_never().unwrap().unwrap(), Some(Bytes::from_static(b"b")));
}

#[test]
fn frames_before_open_flush_with_the_remaining_deadline() {
    let (mut lb, inbox) = echo_server(Limits::default());
    let call = lb.client.start(UNARY, MethodKind::Unary, Metadata::new(), Some(at(1_000)), at(0));
    call.send(Bytes::from_static(b"x")).unwrap();
    call.close_send();
    lb.drain();
    assert_eq!(inbox.len(), 0);
    lb.advance_to(at(400));
    lb.open_default();
    lb.drain();
    let server = inbox.take();
    assert_eq!(server.headers().get(TIMEOUT_HEADER).map(String::as_str), Some("600"));
    assert_eq!(server.deadline(), Some(at(1_000)));
}

#[test]
fn a_call_expired_before_open_never_reaches_the_server() {
    let (mut lb, inbox) = echo_server(Limits::default());
    let call = lb.client.start(UNARY, MethodKind::Unary, Metadata::new(), Some(at(100)), at(0));
    lb.advance_to(at(100));
    lb.open_default();
    lb.drain();
    assert_eq!(inbox.len(), 0);
    assert_eq!(call.status().map(|s| s.code), Some(Code::DeadlineExceeded));
}

#[test]
fn pre_open_overflow_ends_the_session() {
    let limits = Limits { max_preopen_bytes: 64, ..Limits::default() };
    let (lb, _inbox) = echo_server(limits);
    let call = lb.client.start(BIDI, MethodKind::Bidi, Metadata::new(), None, at(0));
    let error = call.send(Bytes::from(vec![0; 128])).unwrap_err();
    assert_eq!(error.code, Code::Unavailable);
    let end = lb.client.end().unwrap();
    assert!(!end.retryable);
    assert_eq!(lb.client.take_transmit(), Transmit::Closed);
}

#[test]
fn expiry_resets_the_call_and_the_server_sees_cancellation() {
    let (mut lb, inbox) = echo_server(Limits::default());
    lb.open_default();
    lb.drain();
    let call = lb.client.start(BIDI, MethodKind::Bidi, Metadata::new(), Some(at(50)), lb.now());
    lb.drain();
    let server = inbox.take();
    assert_eq!(lb.client.next_deadline(), Some(at(50)));
    lb.advance_to(at(50));
    lb.drain();
    assert_eq!(call.status().map(|s| s.code), Some(Code::DeadlineExceeded));
    assert!(server.cancelled().now_or_never().is_some());
    assert_eq!(lb.client.next_deadline(), None);
}

#[test]
fn a_new_deadline_wakes_the_driver() {
    let (mut lb, _inbox) = echo_server(Limits::default());
    lb.open_default();
    lb.drain();
    let mut changed = Box::pin(lb.client.deadlines_changed());
    assert!(changed.as_mut().now_or_never().is_none());
    let _plain = lb.client.start(BIDI, MethodKind::Bidi, Metadata::new(), None, lb.now());
    assert!(changed.as_mut().now_or_never().is_none());
    let _timed = lb.client.start(BIDI, MethodKind::Bidi, Metadata::new(), Some(at(10)), lb.now());
    assert!(changed.now_or_never().is_some());
}

#[test]
fn dropping_a_call_resets_it() {
    let (mut lb, inbox) = echo_server(Limits::default());
    lb.open_default();
    let call = lb.client.start(BIDI, MethodKind::Bidi, Metadata::new(), None, lb.now());
    lb.drain();
    let server = inbox.take();
    drop(call);
    lb.drain();
    assert!(server.cancelled().now_or_never().is_some());
    assert_eq!(server.read().now_or_never().unwrap().unwrap_err().code, Code::Cancelled);
}

#[test]
fn unknown_method_is_unimplemented() {
    let (mut lb, _inbox) = echo_server(Limits::default());
    lb.open_default();
    let call = lb.client.start("/x.v1.Nope/Call", MethodKind::Unary, Metadata::new(), None, lb.now());
    call.send(Bytes::new()).unwrap();
    call.close_send();
    lb.drain();
    assert_eq!(call.status().map(|s| s.code), Some(Code::Unimplemented));
}

#[test]
fn a_missing_unary_response_is_internal() {
    let (mut lb, inbox) = echo_server(Limits::default());
    lb.open_default();
    let call = lb.client.start(UNARY, MethodKind::Unary, Metadata::new(), None, lb.now());
    call.send(Bytes::new()).unwrap();
    call.close_send();
    lb.drain();
    inbox.take().finish(ok(), Metadata::new());
    lb.drain();
    assert_eq!(call.status().map(|s| s.code), Some(Code::Internal));
}

#[test]
fn client_streaming_delivers_every_request_then_eof() {
    let (mut lb, inbox) = echo_server(Limits::default());
    lb.open_default();
    let call = lb.client.start(CLIENT_STREAM, MethodKind::ClientStreaming, Metadata::new(), None, lb.now());
    for part in [&b"a"[..], b"b", b"c"] {
        call.send(Bytes::copy_from_slice(part)).unwrap();
    }
    call.close_send();
    lb.drain();
    let server = inbox.take();
    let mut got = Vec::new();
    while let Some(bytes) = server.read().now_or_never().unwrap().unwrap() {
        got.push(bytes);
    }
    assert_eq!(got, vec![Bytes::from_static(b"a"), Bytes::from_static(b"b"), Bytes::from_static(b"c")]);
    assert_eq!(call.send(Bytes::new()).unwrap_err().code, Code::FailedPrecondition);
}

#[test]
fn server_streaming_waits_for_credit() {
    let limits = Limits { initial_window: 8, ..Limits::default() };
    let (mut lb, inbox) = echo_server(limits);
    lb.open_default();
    let call = lb.client.start(SERVER_STREAM, MethodKind::ServerStreaming, Metadata::new(), None, lb.now());
    call.send(Bytes::new()).unwrap();
    call.close_send();
    lb.drain();
    let server = inbox.take();
    for _ in 0..4 {
        server.write(Bytes::from(vec![7; 8])).unwrap();
    }
    server.finish(ok(), Metadata::new());
    lb.drain();
    let mut received = 0;
    while let Some(bytes) = call.read().now_or_never().unwrap().unwrap() {
        assert_eq!(bytes.len(), 8);
        received += 1;
        lb.drain();
    }
    assert_eq!(received, 4);
    assert_eq!(call.status(), Some(ok()));
}

#[test]
fn conn_end_ends_the_session_without_retry() {
    let (mut lb, _inbox) = echo_server(Limits::default());
    lb.open_default();
    let call = lb.client.start(BIDI, MethodKind::Bidi, Metadata::new(), None, lb.now());
    lb.drain();
    let end = Frame {
        kind: Kind::ConnEnd as i32,
        status: Some(ws_proto::transport::Status {
            code: Code::PermissionDenied as i32,
            message: "gone".into(),
            details: vec![],
        }),
        ..Frame::default()
    };
    lb.inject(Direction::ToClient, Bytes::from(end.encode_to_vec()));
    lb.drain();
    let session_end = lb.client.end().unwrap();
    assert_eq!(session_end.status.code, Code::PermissionDenied);
    assert!(!session_end.retryable);
    assert_eq!(call.status().map(|s| s.code), Some(Code::PermissionDenied));
}

#[test]
fn disconnect_is_retryable_and_ends_calls() {
    let (mut lb, _inbox) = echo_server(Limits::default());
    lb.open_default();
    let call = lb.client.start(BIDI, MethodKind::Bidi, Metadata::new(), None, lb.now());
    lb.drain();
    lb.disconnect();
    lb.drain();
    let end = lb.client.ended().now_or_never().unwrap();
    assert!(end.retryable);
    assert_eq!(end.status.code, Code::Unavailable);
    assert_eq!(call.status().map(|s| s.code), Some(Code::Unavailable));
}

#[test]
fn an_oversized_frame_ends_the_session() {
    let limits = Limits { max_frame_bytes: 48, ..Limits::default() };
    let (mut lb, inbox) = echo_server(limits);
    lb.open_default();
    let call = lb.client.start(SERVER_STREAM, MethodKind::ServerStreaming, Metadata::new(), None, lb.now());
    call.send(Bytes::new()).unwrap();
    call.close_send();
    lb.drain();
    inbox.take().write(Bytes::from(vec![1; 64])).unwrap();
    lb.drain();
    assert_eq!(lb.client.end().map(|e| e.status.code), Some(Code::ResourceExhausted));
}

#[test]
fn a_wrong_subprotocol_ends_the_session() {
    let (mut lb, _inbox) = echo_server(Limits::default());
    lb.open("other");
    lb.drain();
    assert_eq!(lb.client.end().map(|e| e.status.code), Some(Code::Unavailable));
}

#[test]
fn a_dropped_handler_ends_the_call_internal() {
    let (mut lb, inbox) = echo_server(Limits::default());
    lb.open_default();
    let call = lb.client.start(BIDI, MethodKind::Bidi, Metadata::new(), None, lb.now());
    lb.drain();
    drop(inbox.take());
    lb.drain();
    assert_eq!(call.status().map(|s| s.code), Some(Code::Internal));
}

#[test]
fn a_dropped_session_cancels_its_calls() {
    let (lb, _inbox) = echo_server(Limits::default());
    let handle = lb.client.handle();
    let call = lb.client.start(BIDI, MethodKind::Bidi, Metadata::new(), None, at(0));
    drop(lb);
    assert_eq!(call.status().map(|s| s.code), Some(Code::Cancelled));
    let late = handle.start(BIDI, MethodKind::Bidi, Metadata::new(), None, at(0));
    assert_eq!(late.status().map(|s| s.code), Some(Code::Cancelled));
}

#[test]
fn an_undrained_transmit_queue_ends_the_session() {
    let limits = Limits { max_transmit_bytes: 256, ..Limits::default() };
    let (lb, _inbox) = echo_server(limits);
    let mut lb = lb;
    lb.open_default();
    lb.drain();
    let call = lb.client.start(BIDI, MethodKind::Bidi, Metadata::new(), None, lb.now());
    let mut sent = 0;
    while call.send(Bytes::from(vec![1; 64])).is_ok() {
        sent += 1;
        assert!(sent < 16);
    }
    let end = lb.client.end().unwrap();
    assert!(end.retryable);
    assert_eq!(end.status.message, "transmit backlog full");
}

#[test]
fn an_open_past_the_stream_limit_is_reset() {
    let limits = Limits { max_concurrent_streams: 2, ..Limits::default() };
    let (mut lb, inbox) = echo_server(limits);
    lb.open_default();
    let calls: Vec<_> =
        (0..3).map(|_| lb.client.start(BIDI, MethodKind::Bidi, Metadata::new(), None, lb.now())).collect();
    lb.drain();
    assert_eq!(inbox.len(), 2);
    assert_eq!(
        calls[2].status().map(|s| (s.code, s.message)),
        Some((Code::ResourceExhausted, "max concurrent streams exceeded".into()))
    );
    drop(inbox.take());
    lb.drain();
    let next = lb.client.start(BIDI, MethodKind::Bidi, Metadata::new(), None, lb.now());
    lb.drain();
    assert_eq!(inbox.len(), 2);
    assert_eq!(next.status(), None);
}

#[test]
fn reset_streams_still_count_while_their_handlers_hold_them() {
    let limits = Limits { max_concurrent_streams: 2, ..Limits::default() };
    let (mut lb, inbox) = echo_server(limits);
    lb.open_default();
    lb.drain();
    for _ in 0..2 {
        drop(lb.client.start(BIDI, MethodKind::Bidi, Metadata::new(), None, lb.now()));
        lb.drain();
    }
    assert_eq!(inbox.len(), 2);
    let third = lb.client.start(BIDI, MethodKind::Bidi, Metadata::new(), None, lb.now());
    lb.drain();
    assert_eq!(third.status().map(|s| s.code), Some(Code::ResourceExhausted));
    drop(inbox.take());
    let fourth = lb.client.start(BIDI, MethodKind::Bidi, Metadata::new(), None, lb.now());
    lb.drain();
    assert_eq!(fourth.status(), None);
    assert_eq!(inbox.len(), 2);
}
