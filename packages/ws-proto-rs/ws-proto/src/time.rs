use std::time::Duration;

/// A point on the host's monotonic clock: the time elapsed since an origin the host chose.
///
/// The runtime never reads a clock. `std::time::Instant` does not exist on `wasm32-unknown-unknown`, so the host
/// passes `now` into every operation that needs it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Instant(Duration);

impl Instant {
    #[must_use]
    pub const fn from_origin(elapsed: Duration) -> Self {
        Self(elapsed)
    }

    #[must_use]
    pub const fn since_origin(self) -> Duration {
        self.0
    }

    #[must_use]
    pub fn saturating_add(self, duration: Duration) -> Self {
        Self(self.0.saturating_add(duration))
    }

    #[must_use]
    pub fn saturating_duration_since(self, earlier: Self) -> Duration {
        self.0.saturating_sub(earlier.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arithmetic_saturates() {
        let at = Instant::from_origin(Duration::from_secs(5));
        assert_eq!(at.saturating_add(Duration::MAX).since_origin(), Duration::MAX);
        assert_eq!(Instant::default().saturating_duration_since(at), Duration::ZERO);
        assert_eq!(at.saturating_duration_since(Instant::default()), Duration::from_secs(5));
    }
}
