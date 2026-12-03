//! An in-process connection for tests: a client [`Session`] and a [`ServerSession`] joined by two lanes.

use std::collections::VecDeque;
use std::time::Duration;

use bytes::Bytes;

use crate::server::ServerSession;
use crate::session::Transmit;
use crate::{Instant, Limits, SUBPROTOCOL, Session};

/// The lane a frame travels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    ToServer,
    ToClient,
}

#[derive(Debug, Default)]
struct Lane {
    held: bool,
    delay: Duration,
    queue: VecDeque<(u64, Instant, Bytes)>,
}

/// Both sessions live on the caller's thread; only [`Loopback::step`] and [`Loopback::drain`] deliver frames. Time
/// moves only when the test calls [`Loopback::advance_to`].
#[derive(Debug)]
pub struct Loopback {
    pub client: Session,
    pub server: ServerSession,
    now: Instant,
    lanes: [Lane; 2],
    sequence: u64,
    opening: Option<String>,
    closed: bool,
    closing: bool,
}

impl Loopback {
    #[must_use]
    pub fn new(limits: Limits) -> Self {
        Self {
            client: Session::new(limits),
            server: ServerSession::new(limits),
            now: Instant::default(),
            lanes: [Lane::default(), Lane::default()],
            sequence: 0,
            opening: None,
            closed: false,
            closing: false,
        }
    }

    #[must_use]
    pub fn now(&self) -> Instant {
        self.now
    }

    /// The socket opens on the next step with `protocol`.
    pub fn open(&mut self, protocol: &str) {
        if !self.closed && !self.server.is_open() {
            self.opening = Some(protocol.to_owned());
        }
    }

    /// Opens with the `wsrpc.v1` subprotocol.
    pub fn open_default(&mut self) {
        self.open(SUBPROTOCOL);
    }

    /// The socket breaks; both sides learn it on the next step and frames in flight are lost.
    pub fn disconnect(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        self.closing = true;
        self.opening = None;
        for lane in &mut self.lanes {
            lane.queue.clear();
        }
    }

    pub fn hold(&mut self, direction: Direction, held: bool) {
        self.lane(direction).held = held;
    }

    pub fn delay(&mut self, direction: Direction, delay: Duration) {
        self.lane(direction).delay = delay;
    }

    /// Puts a raw message on a lane as if a peer sent it.
    pub fn inject(&mut self, direction: Direction, frame: Bytes) -> bool {
        if self.closed {
            return false;
        }
        let due = self.now.saturating_add(self.lane(direction).delay);
        let sequence = self.sequence;
        self.sequence += 1;
        self.lane(direction).queue.push_back((sequence, due, frame));
        true
    }

    /// Moves time forward to `now` and expires both sides' deadlines; an earlier `now` is ignored.
    pub fn advance_to(&mut self, now: Instant) {
        if now < self.now {
            return;
        }
        self.now = now;
        self.server.expire(now);
        self.client.expire(now);
    }

    fn lane(&mut self, direction: Direction) -> &mut Lane {
        match direction {
            Direction::ToServer => &mut self.lanes[0],
            Direction::ToClient => &mut self.lanes[1],
        }
    }

    fn collect(&mut self) {
        loop {
            match self.client.take_transmit() {
                Transmit::Frame(frame) => {
                    self.inject(Direction::ToServer, frame);
                }
                Transmit::Closed => {
                    self.disconnect();
                    break;
                }
                Transmit::Idle => break,
            }
        }
        loop {
            match self.server.take_transmit() {
                Transmit::Frame(frame) => {
                    self.inject(Direction::ToClient, frame);
                }
                Transmit::Closed => {
                    self.disconnect();
                    break;
                }
                Transmit::Idle => break,
            }
        }
    }

    /// Delivers one event: the close, the open, or the oldest due frame. `false` when nothing is due.
    pub fn step(&mut self) -> bool {
        self.collect();
        if self.closing {
            self.closing = false;
            self.client.disconnected();
            self.server.disconnected();
            return true;
        }
        if let Some(protocol) = self.opening.take() {
            self.server.opened(&protocol);
            self.client.opened(&protocol, self.now);
            return true;
        }
        let now = self.now;
        let next = (0..2)
            .filter(|&index| {
                let lane = &self.lanes[index];
                !lane.held && lane.queue.front().is_some_and(|(_, due, _)| *due <= now)
            })
            .min_by_key(|&index| self.lanes[index].queue.front().map_or(u64::MAX, |(sequence, _, _)| *sequence));
        let Some(index) = next else { return false };
        let Some((_, _, frame)) = self.lanes[index].queue.pop_front() else { return false };
        if index == 0 {
            self.server.receive(&frame, now);
        } else {
            self.client.receive(&frame);
        }
        true
    }

    /// Steps until nothing is due.
    pub fn drain(&mut self) {
        while self.step() {}
    }
}
