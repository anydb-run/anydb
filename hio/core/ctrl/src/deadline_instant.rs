//! `Instant` compatibility adapter for the nanosecond deadline helpers.

use core::time::Duration;
use std::time::Instant;

use super::deadline::DeadlineElapsed;

/// Non-consuming monotonic deadline helper over host [`Instant`].
///
/// Compatibility facade for callers already holding [`Instant`] deadlines.
/// The crate internals use [`super::deadline::DeadlineNs`] on the single-core
/// `u64` nanosecond clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DeadlineCheck {
  deadline: Option<Instant>,
}

impl DeadlineCheck {
  /// Empty check with no deadline.
  pub const EMPTY: Self = Self { deadline: None };

  /// Wraps an optional monotonic deadline.
  #[inline]
  #[must_use]
  pub const fn new(deadline: Option<Instant>) -> Self {
    Self { deadline }
  }

  /// Wraps a fixed monotonic deadline.
  #[inline]
  #[must_use]
  pub const fn at(deadline: Instant) -> Self {
    Self {
      deadline: Some(deadline),
    }
  }

  /// Configured deadline, if any.
  #[inline]
  #[must_use]
  pub const fn deadline(self) -> Option<Instant> {
    self.deadline
  }

  /// Replaces the deadline.
  #[inline]
  #[must_use]
  pub const fn with_deadline(mut self, deadline: Option<Instant>) -> Self {
    self.deadline = deadline;
    self
  }

  /// Returns the earlier of two optional deadlines.
  #[inline]
  #[must_use]
  pub fn min_deadline(left: Option<Instant>, right: Option<Instant>) -> Option<Instant> {
    match (left, right) {
      (Some(a), Some(b)) => Some(a.min(b)),
      (Some(a), None) => Some(a),
      (None, Some(b)) => Some(b),
      (None, None) => None,
    }
  }

  /// Keeps the earlier of `self` and `other`.
  #[inline]
  #[must_use]
  pub fn min(self, other: Self) -> Self {
    Self {
      deadline: Self::min_deadline(self.deadline, other.deadline),
    }
  }

  /// Earliest of `N` optional deadlines.
  #[inline]
  #[must_use]
  pub fn earliest_of<const N: usize>(deadline_li: [Option<Instant>; N]) -> Option<Instant> {
    let mut earliest: Option<Instant> = None;
    for candidate in deadline_li.into_iter().flatten() {
      earliest = Some(match earliest {
        Some(cur) if cur <= candidate => cur,
        _ => candidate,
      });
    }
    earliest
  }

  /// Whether the configured deadline has reached or passed `now`.
  #[inline]
  #[must_use]
  pub fn is_expired(self, now: Instant) -> bool {
    self.deadline.is_some_and(|deadline| deadline <= now)
  }

  /// Rejects the check when the deadline has reached or passed `now`.
  ///
  /// # Errors
  /// Returns [`DeadlineElapsed`] when `self.is_expired(now)` is `true`.
  #[inline]
  pub fn check(self, now: Instant) -> Result<(), DeadlineElapsed> {
    if self.is_expired(now) {
      Err(DeadlineElapsed)
    } else {
      Ok(())
    }
  }

  /// Remaining duration until the deadline, floored at zero.
  #[inline]
  #[must_use]
  pub fn remaining(self, now: Instant) -> Option<Duration> {
    self
      .deadline
      .map(|deadline| deadline.saturating_duration_since(now))
  }

  /// Remaining whole milliseconds until the deadline, floored at zero.
  #[inline]
  #[must_use]
  pub fn remaining_ms(self, now: Instant) -> Option<u64> {
    self.remaining(now).map(|dur| {
      let ms = dur.as_millis();
      u64::try_from(ms).unwrap_or(u64::MAX)
    })
  }

  /// Clamps `delay` against the time remaining after `now`.
  ///
  /// Returns `(clamped_delay, clamped)`, where `clamped` is `true` when the
  /// deadline truncated or matched `delay`.
  #[inline]
  #[must_use]
  pub fn clamp_delay(self, now: Instant, delay: Duration) -> (Duration, bool) {
    if let Some(remaining) = self.remaining(now)
      && delay >= remaining
    {
      (remaining, true)
    } else {
      (delay, false)
    }
  }
}
