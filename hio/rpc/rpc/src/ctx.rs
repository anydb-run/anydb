//! Single-core monotonic call budgets, cooperative cancellation, and request context.

use core::time::Duration;
use std::time::Instant;

use hio_ctrl::{DeadlineNs, MockClock};
use hio_sync::{AbortFut, AbortToken};
use hio_trait::Clock;

use crate::error::{RpcErr, RpcResult};

#[inline]
pub(crate) fn duration_ns(dur: Duration) -> u64 {
  u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX)
}

/// Rounds a live duration up to whole milliseconds, never returning zero.
#[inline]
fn round_up_ms(rem: Duration) -> u64 {
  let ms = rem.as_nanos().saturating_add(999_999) / 1_000_000;
  let clamped = ms.min(u128::from(u64::MAX)) as u64;
  clamped.max(1)
}

/// Reads the executor nanosecond clock shared by timers and call budgets.
///
/// Returns `None` when no executor context is entered. The executor timeline is
/// only defined while its clock is live, so callers must never substitute a
/// fabricated zero reading for a missing clock.
#[inline]
pub(crate) fn try_clock_now_ns() -> Option<u64> {
  hio_exec::try_now_ns().ok()
}

/// Projects an `Instant` deadline onto the entered executor nanosecond timeline.
///
/// Returns `None` outside an executor context, where there is no nanosecond
/// reading to project against.
fn instant_deadline_to_ns(deadline: Instant) -> Option<u64> {
  let now_ns = try_clock_now_ns()?;
  let now_inst = hio_exec::try_now_instant().ok()?;
  if deadline >= now_inst {
    let delta = deadline.saturating_duration_since(now_inst);
    Some(now_ns.saturating_add(duration_ns(delta)))
  } else {
    let delta = now_inst.saturating_duration_since(deadline);
    Some(now_ns.saturating_sub(duration_ns(delta)))
  }
}

/// Projects an executor nanosecond deadline onto the unified instant anchor.
///
/// Returns `None` outside an executor context, where the nanosecond timeline
/// has no reading to anchor.
fn ns_deadline_to_instant(deadline_ns: u64) -> Option<Instant> {
  let now_ns = try_clock_now_ns()?;
  let now_inst = hio_exec::try_now_instant().ok()?;
  if deadline_ns >= now_ns {
    now_inst.checked_add(Duration::from_nanos(deadline_ns - now_ns))
  } else {
    now_inst.checked_sub(Duration::from_nanos(now_ns - deadline_ns))
  }
}

/// Returns `true` once the unified instant clock reaches `deadline`.
#[inline]
fn instant_is_expired(deadline: Instant) -> bool {
  hio_exec::now_instant() >= deadline
}

/// Returns the duration left until `deadline`, or `None` once reached.
#[inline]
fn instant_remaining(deadline: Instant) -> Option<Duration> {
  let now = hio_exec::now_instant();
  if now >= deadline {
    None
  } else {
    Some(deadline.saturating_duration_since(now))
  }
}

/// Returns the remaining duration at `now_ns`, or `None` once expired.
#[inline]
fn remaining_at_ns(deadline: DeadlineNs, now_ns: u64) -> Option<Duration> {
  if deadline.is_expired(now_ns) {
    None
  } else {
    deadline.remaining(now_ns)
  }
}

/// Returns the remaining budget in milliseconds at `now_ns`.
#[inline]
fn remaining_ms_at_ns(deadline: DeadlineNs, now_ns: u64) -> Option<u64> {
  remaining_at_ns(deadline, now_ns).map(round_up_ms)
}

/// Resolves expiry from the unified instant anchor or the entered executor
/// clock.
///
/// A bounded deadline with no readable clock fails closed instead of mixing a
/// zero reading into the comparison.
#[inline]
fn implicit_is_expired(deadline: DeadlineNs, instant: Option<Instant>) -> bool {
  if let Some(instant) = instant {
    return instant_is_expired(instant);
  }
  match deadline.deadline_ns() {
    Some(_) => match try_clock_now_ns() {
      Some(now_ns) => deadline.is_expired(now_ns),
      None => true,
    },
    None => false,
  }
}

/// Resolves the remaining duration from the unified instant anchor or the
/// entered executor clock.
#[inline]
fn implicit_remaining(deadline: DeadlineNs, instant: Option<Instant>) -> Option<Duration> {
  if let Some(instant) = instant {
    return instant_remaining(instant);
  }
  remaining_at_ns(deadline, try_clock_now_ns()?)
}

/// Resolves the remaining millisecond budget from the unified instant anchor or
/// the entered executor clock.
#[inline]
fn implicit_remaining_ms(deadline: DeadlineNs, instant: Option<Instant>) -> Option<u64> {
  if let Some(instant) = instant {
    return instant_remaining(instant).map(round_up_ms);
  }
  remaining_ms_at_ns(deadline, try_clock_now_ns()?)
}

/// Monotonic deadline shared across stream setup, transport, and retries.
///
/// The nanosecond deadline belongs to the executor timeline. A budget built
/// outside an executor also records an `Instant` deadline on the unified
/// single-core anchor clock, so it never treats a missing executor reading as
/// zero and never inflates its remaining time after the executor exits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallBudget {
  deadline: DeadlineNs,
  instant: Option<Instant>,
}

impl CallBudget {
  /// Creates a budget expiring `dur` from the current monotonic reading.
  ///
  /// The unified instant anchor carries the deadline across executor entry and
  /// exit. The executor nanosecond deadline is populated while a context is
  /// entered and derived from the anchor on demand otherwise.
  #[inline]
  pub fn from_timeout(dur: Duration) -> Self {
    let deadline_ns = try_clock_now_ns().map(|now_ns| now_ns.saturating_add(duration_ns(dur)));
    Self {
      deadline: DeadlineNs::new(deadline_ns),
      instant: hio_exec::now_instant().checked_add(dur),
    }
  }

  /// Creates a budget expiring `dur` from `clock`'s current reading.
  ///
  /// This is the explicit single-clock contract for callers outside an
  /// executor or holding a deterministic clock; checks use the matching
  /// `*_at` methods.
  #[inline]
  pub fn from_timeout_at(clock: &impl Clock, dur: Duration) -> Self {
    Self {
      deadline: DeadlineNs::at(clock.now_ns().saturating_add(duration_ns(dur))),
      instant: None,
    }
  }

  /// Creates a budget anchored at an existing monotonic nanosecond deadline.
  ///
  /// When an executor context is entered the deadline is also projected onto
  /// the unified instant anchor so implicit checks keep working after exit.
  #[inline]
  #[must_use]
  pub fn from_deadline_ns(deadline_ns: u64) -> Self {
    Self {
      deadline: DeadlineNs::at(deadline_ns),
      instant: ns_deadline_to_instant(deadline_ns),
    }
  }

  /// Returns the nanosecond deadline view of this budget.
  #[inline]
  #[must_use]
  pub fn as_deadline_ns(self) -> DeadlineNs {
    DeadlineNs::new(self.deadline_ns())
  }

  /// Returns the configured nanosecond deadline, if any.
  ///
  /// Budgets anchored outside an executor resolve their executor deadline when
  /// a context is entered; outside it the nanosecond view is unavailable.
  #[inline]
  #[must_use]
  pub fn deadline_ns(self) -> Option<u64> {
    self
      .deadline
      .deadline_ns()
      .or_else(|| self.instant.and_then(instant_deadline_to_ns))
  }

  /// Returns `true` when the deadline has been reached or passed.
  #[inline]
  pub fn is_expired(self) -> bool {
    implicit_is_expired(self.deadline, self.instant)
  }

  /// Returns `true` when the deadline has reached or passed `clock`'s reading.
  #[inline]
  pub fn is_expired_at(self, clock: &impl Clock) -> bool {
    self.deadline.is_expired(clock.now_ns())
  }

  /// Returns the remaining duration, or `None` once expired.
  #[inline]
  pub fn remaining(self) -> Option<Duration> {
    implicit_remaining(self.deadline, self.instant)
  }

  /// Returns the remaining duration at `clock`'s reading, or `None` once expired.
  #[inline]
  pub fn remaining_at(self, clock: &impl Clock) -> Option<Duration> {
    remaining_at_ns(self.deadline, clock.now_ns())
  }

  /// Returns remaining budget encoded in milliseconds for wire transport.
  ///
  /// Live sub-millisecond budgets round up to `Some(1)` so they are never
  /// mistaken for `Some(0)` (already expired).
  #[inline]
  pub fn remaining_ms(self) -> Option<u64> {
    implicit_remaining_ms(self.deadline, self.instant)
  }

  /// Returns remaining budget in milliseconds at `clock`'s reading.
  #[inline]
  pub fn remaining_ms_at(self, clock: &impl Clock) -> Option<u64> {
    remaining_ms_at_ns(self.deadline, clock.now_ns())
  }
}

/// Per-call execution context passed to [`crate::RpcHandler::handle`].
#[derive(Clone)]
pub struct CallCtx {
  deadline: DeadlineNs,
  instant: Option<Instant>,
  cancel: AbortToken,
  idem_key: Option<u64>,
}

impl CallCtx {
  /// Constructs a server-side call context from an optional nanosecond deadline.
  pub fn new_ns(deadline_ns: Option<u64>, cancel: AbortToken, idem_key: Option<u64>) -> Self {
    Self {
      deadline: DeadlineNs::new(deadline_ns),
      instant: deadline_ns.and_then(ns_deadline_to_instant),
      cancel,
      idem_key,
    }
  }

  /// Constructs a deterministic context backed by a manual clock for tests.
  #[inline]
  #[must_use]
  pub fn with_mock_clock(
    clock: &MockClock,
    timeout: Duration,
    cancel: AbortToken,
    idem_key: Option<u64>,
  ) -> Self {
    Self {
      deadline: DeadlineNs::at(clock.now_ns().saturating_add(duration_ns(timeout))),
      instant: None,
      cancel,
      idem_key,
    }
  }

  /// Returns the local nanosecond deadline derived from the wire timeout budget.
  #[inline]
  pub const fn deadline_ns(&self) -> Option<u64> {
    self.deadline.deadline_ns()
  }

  /// Returns the nanosecond deadline view over the server-side deadline.
  #[inline]
  pub const fn as_deadline_ns(&self) -> DeadlineNs {
    self.deadline
  }

  /// Returns the remaining duration before deadline expiry, if bounded.
  #[inline]
  pub fn remaining(&self) -> Option<Duration> {
    implicit_remaining(self.deadline, self.instant)
  }

  /// Returns the remaining duration at `clock`'s reading, if bounded.
  #[inline]
  pub fn remaining_at(&self, clock: &impl Clock) -> Option<Duration> {
    remaining_at_ns(self.deadline, clock.now_ns())
  }

  /// Returns `true` when a deadline is set and has already elapsed.
  #[inline]
  pub fn is_expired(&self) -> bool {
    implicit_is_expired(self.deadline, self.instant)
  }

  /// Returns `true` when the deadline has elapsed at `clock`'s reading.
  #[inline]
  pub fn is_expired_at(&self, clock: &impl Clock) -> bool {
    self.deadline.is_expired(clock.now_ns())
  }

  /// Returns `true` when cancellation was requested or the timer fired.
  #[inline]
  pub fn is_canceled(&self) -> bool {
    self.cancel.is_aborted()
  }

  /// Returns a future resolving when cancellation is signaled.
  #[inline]
  pub fn cancelled(&self) -> AbortFut<'_> {
    self.cancel.aborted()
  }

  /// Returns the optional caller-supplied idempotency key.
  #[inline]
  pub const fn idem_key(&self) -> Option<u64> {
    self.idem_key
  }

  /// Checks cancellation and expiry before committing side effects.
  pub fn check(&self) -> RpcResult<()> {
    if self.is_expired() {
      return Err(RpcErr::Timeout);
    }
    if self.is_canceled() {
      return Err(RpcErr::Canceled);
    }
    Ok(())
  }
}
