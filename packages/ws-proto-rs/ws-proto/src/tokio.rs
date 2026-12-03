//! Drives a client [`Session`] over a WebSocket with tokio and tokio-tungstenite.

use std::future::poll_fn;

use futures::future::LocalBoxFuture;
use futures::task::{LocalFutureObj, LocalSpawn, SpawnError};
use futures::{FutureExt, SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::{Error, Message};

use crate::channel::Timer;
use crate::{Instant, SUBPROTOCOL, Session};

/// Monotonic time of one process: [`Instant`] counts from the moment the clock was made.
#[derive(Debug, Clone, Copy)]
pub struct Clock {
    origin: tokio::time::Instant,
}

impl Default for Clock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock {
    #[must_use]
    pub fn new() -> Self {
        Self { origin: tokio::time::Instant::now() }
    }

    #[must_use]
    pub fn now(&self) -> Instant {
        Instant::from_origin(self.origin.elapsed())
    }

    pub async fn sleep_until(&self, at: Instant) {
        tokio::time::sleep_until(self.origin + at.since_origin()).await;
    }
}

impl Timer for Clock {
    fn now(&self) -> Instant {
        Clock::now(self)
    }

    fn sleep_until(&self, at: Instant) -> LocalBoxFuture<'static, ()> {
        let clock = *self;
        Box::pin(async move { clock.sleep_until(at).await })
    }
}

/// Spawns onto the current `tokio::task::LocalSet`; use it from inside one.
#[derive(Debug, Clone, Copy, Default)]
pub struct LocalSpawner;

impl LocalSpawn for LocalSpawner {
    fn spawn_local_obj(&self, future: LocalFutureObj<'static, ()>) -> Result<(), SpawnError> {
        tokio::task::spawn_local(future);
        Ok(())
    }
}

/// Opens `url` with the `wsrpc.v1` subprotocol and carries frames between it and `session` until either side
/// ends. A failed handshake or socket error ends the session as a transport failure, a clean close as a
/// disconnect; both are retryable.
///
/// # Errors
/// An invalid `url`; the session is told of the failure as well.
pub async fn run(session: &Session, url: &str, clock: Clock) -> Result<(), Error> {
    let mut request = match url.into_client_request() {
        Ok(request) => request,
        Err(error) => {
            session.transport_failed();
            return Err(error);
        }
    };
    request.headers_mut().insert("sec-websocket-protocol", HeaderValue::from_static(SUBPROTOCOL));
    let Ok((socket, response)) = tokio_tungstenite::connect_async(request).await else {
        session.transport_failed();
        return Ok(());
    };
    let protocol = response.headers().get("sec-websocket-protocol").and_then(|v| v.to_str().ok()).unwrap_or("");
    session.opened(protocol, clock.now());
    let (mut sink, mut stream) = socket.split();
    loop {
        let deadline = session.next_deadline();
        let expiry = async {
            match deadline {
                Some(at) => clock.sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        futures::select! {
            message = stream.next().fuse() => match message {
                Some(Ok(Message::Binary(bytes))) => session.receive(&bytes),
                Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => {}
                Some(Ok(Message::Close(_))) | None => {
                    session.disconnected();
                    return Ok(());
                }
                Some(Ok(Message::Text(_)) | Err(_)) => {
                    session.transport_failed();
                    return Ok(());
                }
            },
            outgoing = poll_fn(|cx| session.poll_transmit(cx)).fuse() => if let Some(bytes) = outgoing {
                if sink.send(Message::Binary(bytes)).await.is_err() {
                    session.transport_failed();
                    return Ok(());
                }
            } else {
                let _ = sink.close().await;
                return Ok(());
            },
            () = Box::pin(expiry).fuse() => session.expire(clock.now()),
            () = session.deadlines_changed().fuse() => {}
        }
    }
}
