//! Manually advanced monotonic clock.

use std::time::Duration;

use hio_trait::Clock;

/// Nanoseconds in one millisecond.
pub(crate) const NS_PER_MS: u64 = 1_000_000;

/// Mock clock driven by the test loop rather than the operating system.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MockClock {
  now_ns: u64,
  tick_cnt: u64,
}

impl MockClock {
  /// Creates a clock stopped at time zero.
  #[inline]
  pub const fn new() -> Self {
    Self {
      now_ns: 0,
      tick_cnt: 0,
    }
  }

  /// Current simulated time in nanoseconds.
  #[inline]
  pub const fn now_ns(&self) -> u64 {
    self.now_ns
  }

  /// Number of loop steps executed so far.
  #[inline]
  pub const fn tick_cnt(&self) -> u64 {
    self.tick_cnt
  }

  /// Advances the clock by `dur`.
  #[inline]
  pub fn advance(&mut self, dur: Duration) {
    self.advance_ns(dur.as_nanos().min(u128::from(u64::MAX)) as u64);
  }

  /// Advances the clock by `ns` nanoseconds.
  #[inline]
  pub fn advance_ns(&mut self, ns: u64) {
    self.now_ns = self.now_ns.saturating_add(ns);
  }

  /// Advances one loop step of `step_ns` nanoseconds and counts it.
  #[inline]
  pub fn step_tick(&mut self, step_ns: u64) {
    self.advance_ns(step_ns);
    self.tick_cnt += 1;
  }
}

impl Clock for MockClock {
  #[inline]
  fn now_ns(&self) -> u64 {
    self.now_ns()
  }
}
