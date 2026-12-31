//! Per-key cooldown entry type driven by `Clock` and `DeadlineNs`.

use core::time::Duration;

use crate::{clock::Clock, deadline::DeadlineNs};

/// Per-key cooldown state holding a monotonic deadline, attempt count, and metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CooldownEntry<V = ()> {
  pub(super) deadline: DeadlineNs,
  pub(super) attempts: u32,
  pub(super) meta: V,
}

impl<V> CooldownEntry<V> {
  /// Builds an entry from an explicit deadline, attempt count, and metadata.
  #[inline]
  #[must_use]
  pub const fn new(deadline: DeadlineNs, attempts: u32, meta: V) -> Self {
    Self {
      deadline,
      attempts,
      meta,
    }
  }

  /// Configured monotonic nanosecond deadline.
  #[inline]
  #[must_use]
  pub const fn deadline(&self) -> DeadlineNs {
    self.deadline
  }

  /// Configured expiration timestamp in nanoseconds, if armed.
  #[inline]
  #[must_use]
  pub const fn until_ns(&self) -> Option<u64> {
    self.deadline.deadline_ns()
  }

  /// Recorded consecutive attempt count.
  #[inline]
  #[must_use]
  pub const fn attempts(&self) -> u32 {
    self.attempts
  }

  /// Caller metadata stored with this key.
  #[inline]
  #[must_use]
  pub const fn meta(&self) -> &V {
    &self.meta
  }

  /// Whether this entry is actively cooling at `now_ns`.
  #[inline]
  #[must_use]
  pub const fn is_active(&self, now_ns: u64) -> bool {
    self.deadline.deadline_ns().is_some() && !self.deadline.is_expired(now_ns)
  }

  /// Whether this entry is actively cooling at the reading from `clock`.
  #[inline]
  #[must_use]
  pub fn is_active_at(&self, clock: &impl Clock) -> bool {
    self.is_active(clock.now_ns())
  }

  /// Remaining cooldown time in nanoseconds at `now_ns`, floored at zero.
  #[inline]
  #[must_use]
  pub const fn remaining_ns(&self, now_ns: u64) -> u64 {
    match self.deadline.remaining_ns(now_ns) {
      Some(ns) => ns,
      None => 0,
    }
  }

  /// Remaining cooldown duration at `now_ns`, floored at zero.
  #[inline]
  #[must_use]
  pub fn remaining(&self, now_ns: u64) -> Duration {
    Duration::from_nanos(self.remaining_ns(now_ns))
  }

  /// Remaining whole milliseconds at `now_ns`, floored at zero.
  #[inline]
  #[must_use]
  pub const fn remaining_ms(&self, now_ns: u64) -> u64 {
    self.remaining_ns(now_ns) / 1_000_000
  }

  /// Remaining cooldown time in nanoseconds read from `clock`, floored at zero.
  #[inline]
  #[must_use]
  pub fn remaining_ns_at(&self, clock: &impl Clock) -> u64 {
    self.remaining_ns(clock.now_ns())
  }

  /// Remaining cooldown duration read from `clock`, floored at zero.
  #[inline]
  #[must_use]
  pub fn remaining_at(&self, clock: &impl Clock) -> Duration {
    self.remaining(clock.now_ns())
  }

  /// Remaining whole milliseconds read from `clock`, floored at zero.
  #[inline]
  #[must_use]
  pub fn remaining_ms_at(&self, clock: &impl Clock) -> u64 {
    self.remaining_ms(clock.now_ns())
  }
}
