use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use crate::lock;

#[derive(Debug, Default)]
struct State {
    cancelled: bool,
    next: u64,
    waiting: HashMap<u64, Waker>,
}

/// Raises a [`Cancel`] signal for every holder of its tokens at once.
#[derive(Debug)]
pub struct CancelSource {
    state: Arc<Mutex<State>>,
}

/// A cancellation signal. The default token never fires.
#[derive(Debug, Clone, Default)]
pub struct Cancel {
    state: Option<Arc<Mutex<State>>>,
}

impl Default for CancelSource {
    fn default() -> Self {
        Self::new()
    }
}

impl CancelSource {
    #[must_use]
    pub fn new() -> Self {
        Self { state: Arc::new(Mutex::new(State::default())) }
    }

    #[must_use]
    pub fn token(&self) -> Cancel {
        Cancel { state: Some(Arc::clone(&self.state)) }
    }

    pub fn cancel(&self) {
        let waiting = {
            let mut state = lock(&self.state);
            state.cancelled = true;
            std::mem::take(&mut state.waiting)
        };
        for waker in waiting.into_values() {
            waker.wake();
        }
    }

    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        lock(&self.state).cancelled
    }
}

impl Cancel {
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.state.as_ref().is_some_and(|state| lock(state).cancelled)
    }

    /// Completes once the signal fires; never completes for the default token. Dropping it unregisters its waker,
    /// so a long-lived token does not collect the wakers of finished waits.
    #[must_use]
    pub fn cancelled(&self) -> Cancelled {
        Cancelled { state: self.state.clone(), slot: None }
    }
}

/// The future of [`Cancel::cancelled`].
#[derive(Debug)]
pub struct Cancelled {
    state: Option<Arc<Mutex<State>>>,
    slot: Option<u64>,
}

impl Future for Cancelled {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let Some(state) = &this.state else { return Poll::Pending };
        let mut state = lock(state);
        if state.cancelled {
            return Poll::Ready(());
        }
        let slot = *this.slot.get_or_insert_with(|| {
            state.next += 1;
            state.next
        });
        state.waiting.insert(slot, cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for Cancelled {
    fn drop(&mut self) {
        if let (Some(state), Some(slot)) = (&self.state, self.slot) {
            lock(state).waiting.remove(&slot);
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;

    use super::*;

    #[test]
    fn tokens_observe_the_source() {
        let source = CancelSource::new();
        let token = source.token();
        let mut waiting = token.cancelled();
        assert!((&mut waiting).now_or_never().is_none());
        source.cancel();
        assert!(token.is_cancelled());
        assert!(waiting.now_or_never().is_some());
    }

    #[test]
    fn default_token_never_fires() {
        let token = Cancel::default();
        assert!(!token.is_cancelled());
        assert!(token.cancelled().now_or_never().is_none());
    }

    #[test]
    fn a_dropped_wait_unregisters() {
        let source = CancelSource::new();
        let token = source.token();
        for _ in 0..3 {
            let mut waiting = token.cancelled();
            assert!((&mut waiting).now_or_never().is_none());
        }
        assert!(lock(&source.state).waiting.is_empty());
    }
}
