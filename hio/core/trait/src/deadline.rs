//! Monotonic nanosecond deadline helpers shared by every hio layer.

use core::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
  time::Duration,
};

use crate::Clock;

/// Error returned when a deadline has already elapsed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeadlineElapsed;

impl Display for DeadlineElapsed {
  #[inline]
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str("deadline elapsed")
  }
}

impl Error for DeadlineElapsed {}

/// Non-consuming monotonic nanosecond deadline helper.
///
/// Stores an optional `u64` deadline in nanoseconds on the single-core
/// monotonic clock so retry loops and timers share deterministic
/// remaining-time, expiration, and delay-clamping checks without OS clock
/// syscalls.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DeadlineNs {
  deadline_ns: Option<u64>,
}

impl DeadlineNs {
  /// Empty check with no deadline.
  pub const EMPTY: Self = Self { deadline_ns: None };

  /// Wraps an optional monotonic nanosecond deadline.
  #[inline]
  #[must_use]
  pub const fn new(deadline_ns: Option<u64>) -> Self {
    Self { deadline_ns }
  }

  /// Wraps a fixed monotonic nanosecond deadline.
  #[inline]
  #[must_use]
  pub const fn at(deadline_ns: u64) -> Self {
    Self {
      deadline_ns: Some(deadline_ns),
    }
  }

  /// Configured deadline in nanoseconds, if any.
  #[inline]
  #[must_use]
  pub const fn deadline_ns(self) -> Option<u64> {
    self.deadline_ns
  }

  /// Replaces the deadline.
  #[inline]
  #[must_use]
  pub const fn with_deadline(mut self, deadline_ns: Option<u64>) -> Self {
    self.deadline_ns = deadline_ns;
    self
  }

  /// Returns the earlier of two optional deadlines.
  #[inline]
  #[must_use]
  pub const fn min_deadline(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    match (left, right) {
      (Some(a), Some(b)) => Some(if a <= b { a } else { b }),
      (Some(a), None) => Some(a),
      (None, Some(b)) => Some(b),
      (None, None) => None,
    }
  }

  /// Keeps the earlier of `self` and `other`.
  #[inline]
  #[must_use]
  pub const fn min(self, other: Self) -> Self {
    Self {
      deadline_ns: Self::min_deadline(self.deadline_ns, other.deadline_ns),
    }
  }

  /// Earliest of `N` optional deadlines.
  #[inline]
  #[must_use]
  pub fn earliest_of<const N: usize>(deadline_li: [Option<u64>; N]) -> Option<u64> {
    deadline_li.into_iter().flatten().min()
  }

  /// Whether the configured deadline has reached or passed `now_ns`.
  #[inline]
  #[must_use]
  pub const fn is_expired(self, now_ns: u64) -> bool {
    match self.deadline_ns {
      Some(deadline_ns) => deadline_ns <= now_ns,
      None => false,
    }
  }

  /// Rejects the check when the deadline has reached or passed `now_ns`.
  ///
  /// # Errors
  /// Returns [`DeadlineElapsed`] when `self.is_expired(now_ns)` is `true`.
  #[inline]
  pub const fn check(self, now_ns: u64) -> Result<(), DeadlineElapsed> {
    if self.is_expired(now_ns) {
      Err(DeadlineElapsed)
    } else {
      Ok(())
    }
  }

  /// Remaining nanoseconds until the deadline, floored at zero.
  #[inline]
  #[must_use]
  pub const fn remaining_ns(self, now_ns: u64) -> Option<u64> {
    match self.deadline_ns {
      Some(deadline_ns) => Some(deadline_ns.saturating_sub(now_ns)),
      None => None,
    }
  }

  /// Remaining duration until the deadline, floored at zero.
  #[inline]
  #[must_use]
  pub fn remaining(self, now_ns: u64) -> Option<Duration> {
    self.remaining_ns(now_ns).map(Duration::from_nanos)
  }

  /// Remaining whole milliseconds until the deadline, floored at zero.
  #[inline]
  #[must_use]
  pub const fn remaining_ms(self, now_ns: u64) -> Option<u64> {
    match self.remaining_ns(now_ns) {
      Some(ns) => Some(ns / 1_000_000),
      None => None,
    }
  }

  /// Clamps `delay_ns` against the nanoseconds remaining after `now_ns`.
  ///
  /// Returns `(clamped_ns, clamped)`, where `clamped` is `true` when the
  /// deadline truncated or matched `delay_ns`.
  #[inline]
  #[must_use]
  pub const fn clamp_delay_ns(self, now_ns: u64, delay_ns: u64) -> (u64, bool) {
    match self.remaining_ns(now_ns) {
      Some(remaining_ns) if delay_ns >= remaining_ns => (remaining_ns, true),
      _ => (delay_ns, false),
    }
  }

  /// Clamps `delay` against the time remaining after `now_ns`.
  ///
  /// Returns `(clamped_delay, clamped)`, where `clamped` is `true` when the
  /// deadline truncated or matched `delay`.
  #[inline]
  #[must_use]
  pub fn clamp_delay(self, now_ns: u64, delay: Duration) -> (Duration, bool) {
    if let Some(remaining) = self.remaining(now_ns)
      && delay >= remaining
    {
      (remaining, true)
    } else {
      (delay, false)
    }
  }

  /// Whether the configured deadline has reached or passed the clock reading.
  #[inline]
  #[must_use]
  pub fn is_expired_at(self, clock: &impl Clock) -> bool {
    self.is_expired(clock.now_ns())
  }

  /// Rejects the check when the deadline has reached the clock reading.
  ///
  /// # Errors
  /// Returns [`DeadlineElapsed`] when the deadline already elapsed.
  #[inline]
  pub fn check_at(self, clock: &impl Clock) -> Result<(), DeadlineElapsed> {
    self.check(clock.now_ns())
  }

  /// Remaining nanoseconds until the deadline read from `clock`, floored at zero.
  #[inline]
  #[must_use]
  pub fn remaining_ns_at(self, clock: &impl Clock) -> Option<u64> {
    self.remaining_ns(clock.now_ns())
  }

  /// Remaining duration until the deadline read from `clock`, floored at zero.
  #[inline]
  #[must_use]
  pub fn remaining_at(self, clock: &impl Clock) -> Option<Duration> {
    self.remaining(clock.now_ns())
  }

  /// Remaining whole milliseconds until the deadline read from `clock`.
  #[inline]
  #[must_use]
  pub fn remaining_ms_at(self, clock: &impl Clock) -> Option<u64> {
    self.remaining_ms(clock.now_ns())
  }

  /// Clamps `delay` against the remaining time read from `clock`.
  ///
  /// Returns `(clamped_delay, clamped)`, where `clamped` is `true` when the
  /// deadline truncated or matched `delay`.
  #[inline]
  #[must_use]
  pub fn clamp_delay_at(self, clock: &impl Clock, delay: Duration) -> (Duration, bool) {
    self.clamp_delay(clock.now_ns(), delay)
  }
}
