//! Fully jittered exponential backoff for single-core retry loops.
//!
//! Every attempt draws a delay in `1..=ceiling` instead of sleeping for a fixed
//! period, spreading competing callers cleanly. Delays are clamped against an
//! optional monotonic deadline so the final retry never overshoots.

use core::time::Duration;
#[cfg(feature = "rt")]
use core::{
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
};
#[cfg(feature = "rt")]
use std::time::Instant;

use crypto_base::{SPLITMIX_GAMMA, splitmix64};
#[cfg(feature = "rt")]
use hio_exec::{Either, Sleep, now_ns, select, sleep, sleep_until};
#[cfg(feature = "rt")]
use hio_sync::AbortToken;
use thiserror::Error;

#[cfg(feature = "rt")]
use super::clock::ExecClock;
#[cfg(feature = "rt")]
use super::deadline_instant::DeadlineCheck;
use super::{clock::Clock, deadline::DeadlineNs};

/// Delay ceiling of attempt zero in microseconds.
pub const CAS_BACKOFF_BASE_US: u64 = 1_000;
/// Largest delay one retry may draw, in microseconds.
pub const CAS_BACKOFF_CAP_US: u64 = 16_000;

/// Failure returned by a bounded backoff wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum BackoffErr {
  /// The cooperative abort token triggered before or during the backoff wait.
  #[error("backoff aborted")]
  Aborted,
  /// The monotonic deadline expired before or at the end of the backoff wait.
  #[error("backoff deadline elapsed")]
  TimedOut,
}

/// Result alias for backoff waits.
pub type BackoffResult<T> = Result<T, BackoffErr>;

/// Exponential backoff policy shared by retry loops.
///
/// The ceiling doubles per attempt from `base_us` up to `cap_us`, and the
/// actual delay is drawn uniformly from `1..=ceiling`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExpBackoff {
  base_us: u64,
  cap_us: u64,
  max_shift: u32,
}

impl ExpBackoff {
  /// Builds a policy, clamping the cap up to the base and the shift to 63.
  #[inline]
  #[must_use]
  pub const fn new(base_us: u64, cap_us: u64, max_shift: u32) -> Self {
    Self {
      base_us,
      cap_us: if cap_us < base_us { base_us } else { cap_us },
      max_shift: if max_shift > 63 { 63 } else { max_shift },
    }
  }

  /// Builds a policy from `[min, max]` durations with `max_shift = 63`.
  #[inline]
  #[must_use]
  pub fn from_duration(min: Duration, max: Duration) -> Self {
    let base_us = u64::try_from(min.as_micros()).unwrap_or(u64::MAX).max(1);
    let cap_us = u64::try_from(max.as_micros())
      .unwrap_or(u64::MAX)
      .max(base_us);
    Self::new(base_us, cap_us, 63)
  }

  /// Policy matching the compare-and-swap retry constants.
  #[inline]
  #[must_use]
  pub const fn cas() -> Self {
    Self::new(CAS_BACKOFF_BASE_US, CAS_BACKOFF_CAP_US, 4)
  }

  /// Delay ceiling of attempt zero.
  #[inline]
  #[must_use]
  pub const fn base_us(self) -> u64 {
    self.base_us
  }

  /// Largest delay this policy ever draws.
  #[inline]
  #[must_use]
  pub const fn cap_us(self) -> u64 {
    self.cap_us
  }

  /// Largest shift applied to the base delay.
  #[inline]
  #[must_use]
  pub const fn max_shift(self) -> u32 {
    self.max_shift
  }

  /// Delay ceiling in microseconds for `attempt`, bounded by `[max(base_us, 1), max(cap_us, 1)]`.
  #[inline]
  #[must_use]
  pub const fn ceiling_us(self, attempt: u32) -> u64 {
    let shift_len = if attempt < self.max_shift {
      attempt
    } else {
      self.max_shift
    };
    let shifted = match 1_u64.checked_shl(shift_len) {
      Some(mul) => match self.base_us.checked_mul(mul) {
        Some(val) => val,
        None => self.cap_us,
      },
      None => self.cap_us,
    };
    let capped = if shifted < self.cap_us {
      shifted
    } else {
      self.cap_us
    };
    if capped < 1 { 1 } else { capped }
  }

  /// Draws one fully jittered delay for `attempt`.
  #[inline]
  #[must_use]
  pub fn delay(self, attempt: u32) -> Duration {
    Duration::from_micros(1 + jitter_us(self, attempt))
  }

  /// Draws one equal-jittered delay in `[max(ceiling / 2, base_us), ceiling]`.
  #[inline]
  #[must_use]
  pub fn equal_jitter_delay(&self, attempt: u32) -> Duration {
    let (floor, ceiling) = equal_jitter_bounds(self.base_us, self.ceiling_us(attempt));
    Duration::from_micros(fastrand::u64(floor..=ceiling))
  }

  /// Starts a stateful retry sequence under this policy.
  #[inline]
  #[must_use]
  pub const fn state(self) -> BackoffState {
    BackoffState {
      cfg: self,
      attempt: 0,
    }
  }
}

impl Default for ExpBackoff {
  #[inline]
  fn default() -> Self {
    Self::cas()
  }
}

/// Draws the jittered microsecond delay, excluding the one-microsecond floor.
#[inline]
fn jitter_us(cfg: ExpBackoff, attempt: u32) -> u64 {
  fastrand::u64(0..cfg.ceiling_us(attempt))
}

/// Bounds of the equal-jitter window for an already clamped `ceiling`.
///
/// Returns `(floor, ceiling)` where the floor is `max(ceiling / 2, base_us,
/// 1)` and is never larger than `ceiling` for any `ceiling >= 1`.
#[inline]
fn equal_jitter_bounds(base_us: u64, ceiling: u64) -> (u64, u64) {
  let floor = (ceiling / 2).max(base_us.min(ceiling)).max(1);
  (floor, ceiling)
}

/// Computes deterministic equal-jittered exponential backoff in microseconds.
///
/// Positive bounds yield a value in `[max(ceiling / 2, base_us), ceiling]`,
/// where `ceiling = min(base_us << min(attempt, 63), max(base_us, cap_us))`.
/// Zero `base_us` or `cap_us` returns `0`.
#[inline]
#[must_use]
pub fn equal_jitter_us(base_us: u64, cap_us: u64, attempt: u32, seed: u64) -> u64 {
  if base_us == 0 || cap_us == 0 {
    return 0;
  }
  let policy_ceiling = ExpBackoff::new(base_us, cap_us, 63).ceiling_us(attempt);
  let (floor, ceiling) = equal_jitter_bounds(base_us, policy_ceiling);
  let span = ceiling.saturating_sub(floor).saturating_add(1);
  // The shared mixer advances its input by gamma internally; compensate so
  // equal_jitter_us keeps its original raw-mixed stream.
  let mixed = splitmix64(
    (seed ^ u64::from(attempt).wrapping_mul(SPLITMIX_GAMMA)).wrapping_sub(SPLITMIX_GAMMA),
  );
  floor.saturating_add(mixed % span)
}

/// Computes deterministic symmetric jitter around `ceiling_us` in microseconds.
///
/// `span_bps` is the half-width in basis points of `ceiling_us`, so the result
/// lies in `[ceiling_us - span, ceiling_us + span]` where
/// `span = ceiling_us * span_bps / 10_000`. A zero `ceiling_us`, zero `span_bps`
/// or a span that truncates to zero returns `ceiling_us` unchanged.
#[inline]
#[must_use]
pub fn bps_jitter_us(ceiling_us: u64, span_bps: u16, seed: u64) -> u64 {
  if ceiling_us == 0 || span_bps == 0 {
    return ceiling_us;
  }
  let span =
    u64::try_from((u128::from(ceiling_us) * u128::from(span_bps)) / 10_000).unwrap_or(u64::MAX);
  if span == 0 {
    return ceiling_us;
  }
  let offset = splitmix64(seed) % span.saturating_mul(2).saturating_add(1);
  ceiling_us.saturating_sub(span).saturating_add(offset)
}

/// Stateful exponential-backoff sequence with an attempt counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackoffState {
  cfg: ExpBackoff,
  attempt: u32,
}

impl BackoffState {
  /// Starts a fresh sequence under `cfg`.
  #[inline]
  #[must_use]
  pub const fn new(cfg: ExpBackoff) -> Self {
    Self { cfg, attempt: 0 }
  }

  /// Number of delays already handed out.
  #[inline]
  #[must_use]
  pub const fn attempt(self) -> u32 {
    self.attempt
  }

  /// Policy in force.
  #[inline]
  #[must_use]
  pub const fn cfg(self) -> ExpBackoff {
    self.cfg
  }

  /// Draws the delay for the current attempt and advances the counter.
  #[inline]
  pub fn next_delay(&mut self) -> Duration {
    let delay = self.cfg.delay(self.attempt);
    self.attempt = self.attempt.saturating_add(1);
    delay
  }

  /// Draws an equal-jittered delay in `[max(ceiling / 2, base_us), ceiling]`
  /// and advances the attempt counter.
  #[inline]
  pub fn next_equal_jitter(&mut self) -> Duration {
    let delay = self.cfg.equal_jitter_delay(self.attempt);
    self.attempt = self.attempt.saturating_add(1);
    delay
  }

  /// Returns to attempt zero after a success.
  #[inline]
  pub const fn reset(&mut self) {
    self.attempt = 0;
  }
}

/// One retry delay planned against a nanosecond deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackoffPlan {
  /// Delay to sleep.
  pub delay: Duration,
  /// Whether the deadline truncated or matched the delay.
  pub clamped: bool,
}

/// Clamps an already drawn `delay` against `deadline` read from `clock`.
///
/// # Errors
/// Returns [`BackoffErr::TimedOut`] when the deadline already elapsed.
#[inline]
pub fn clamp_backoff_wait(
  deadline: DeadlineNs,
  clock: &impl Clock,
  delay: Duration,
) -> BackoffResult<BackoffPlan> {
  let now_ns = clock.now_ns();
  if deadline.is_expired(now_ns) {
    return Err(BackoffErr::TimedOut);
  }
  let (delay, clamped) = deadline.clamp_delay(now_ns, delay);
  Ok(BackoffPlan { delay, clamped })
}

/// Draws the next delay from `state` and clamps it against `deadline` read
/// from `clock`.
///
/// The attempt counter advances only when the deadline has not elapsed.
///
/// # Errors
/// Returns [`BackoffErr::TimedOut`] when the deadline already elapsed.
#[inline]
pub fn plan_backoff_wait(
  state: &mut BackoffState,
  deadline: DeadlineNs,
  clock: &impl Clock,
) -> BackoffResult<BackoffPlan> {
  let now_ns = clock.now_ns();
  if deadline.is_expired(now_ns) {
    return Err(BackoffErr::TimedOut);
  }
  let delay = state.next_delay();
  let (delay, clamped) = deadline.clamp_delay(now_ns, delay);
  Ok(BackoffPlan { delay, clamped })
}

/// Deadline source bound to an [`AbortableBackoff`].
#[cfg(feature = "rt")]
#[derive(Debug, Clone, Copy)]
enum BackoffDeadline {
  None,
  Ns(DeadlineNs),
  Instant(Instant),
}

/// Retry loop that races every delay against a deadline and an abort token.
///
/// The deadline is clamped before sleeping so the last attempt never overshoots
/// the configured limit, and an abort during the sleep returns immediately with
/// [`BackoffErr::Aborted`].
#[cfg(feature = "rt")]
#[derive(Debug)]
pub struct AbortableBackoff<'a> {
  state: BackoffState,
  deadline: BackoffDeadline,
  abort: &'a AbortToken,
}

#[cfg(feature = "rt")]
impl<'a> AbortableBackoff<'a> {
  /// Binds a policy to an optional monotonic deadline and cooperative abort token.
  #[inline]
  #[must_use]
  pub const fn new(cfg: ExpBackoff, deadline: Option<Instant>, abort: &'a AbortToken) -> Self {
    let deadline = match deadline {
      Some(at) => BackoffDeadline::Instant(at),
      None => BackoffDeadline::None,
    };
    Self {
      state: cfg.state(),
      deadline,
      abort,
    }
  }

  /// Binds a policy to an existing [`DeadlineCheck`] and cooperative abort token.
  #[inline]
  #[must_use]
  pub const fn from_check(cfg: ExpBackoff, check: DeadlineCheck, abort: &'a AbortToken) -> Self {
    Self::new(cfg, check.deadline(), abort)
  }

  /// Binds a policy to an optional single-core nanosecond deadline and abort token.
  #[inline]
  #[must_use]
  pub const fn new_ns(cfg: ExpBackoff, deadline_ns: Option<u64>, abort: &'a AbortToken) -> Self {
    let deadline = match deadline_ns {
      Some(at_ns) => BackoffDeadline::Ns(DeadlineNs::at(at_ns)),
      None => BackoffDeadline::None,
    };
    Self {
      state: cfg.state(),
      deadline,
      abort,
    }
  }

  /// Binds a policy to an existing [`DeadlineNs`] and cooperative abort token.
  #[inline]
  #[must_use]
  pub const fn from_ns(cfg: ExpBackoff, check: DeadlineNs, abort: &'a AbortToken) -> Self {
    Self::new_ns(cfg, check.deadline_ns(), abort)
  }

  /// Configured `Instant` deadline, if bound to one.
  #[inline]
  #[must_use]
  pub const fn deadline(&self) -> Option<Instant> {
    match self.deadline {
      BackoffDeadline::Instant(at) => Some(at),
      BackoffDeadline::None | BackoffDeadline::Ns(_) => None,
    }
  }

  /// Configured nanosecond deadline, if bound to one.
  #[inline]
  #[must_use]
  pub const fn deadline_ns(&self) -> Option<u64> {
    match self.deadline {
      BackoffDeadline::Ns(check) => check.deadline_ns(),
      BackoffDeadline::None | BackoffDeadline::Instant(_) => None,
    }
  }

  /// Number of completed attempts.
  #[inline]
  #[must_use]
  pub const fn attempt(&self) -> u32 {
    self.state.attempt()
  }

  /// Returns to attempt zero after a success.
  #[inline]
  pub const fn reset(&mut self) {
    self.state.reset();
  }

  /// Waits one clamped retry delay and returns the duration actually slept.
  ///
  /// # Errors
  /// Returns [`BackoffErr::Aborted`] if the abort token fired, or
  /// [`BackoffErr::TimedOut`] if the deadline expired before or during sleep.
  pub async fn wait(&mut self) -> BackoffResult<Duration> {
    if self.abort.is_aborted() {
      return Err(BackoffErr::Aborted);
    }
    match self.deadline {
      BackoffDeadline::None => {
        let delay = self.state.next_delay();
        match select(self.abort.aborted(), sleep(delay)).await {
          Either::Left(()) => Err(BackoffErr::Aborted),
          Either::Right(()) => Ok(delay),
        }
      }
      BackoffDeadline::Ns(check) => {
        let plan = plan_backoff_wait(&mut self.state, check, &ExecClock)?;
        if plan.delay.is_zero() {
          return if plan.clamped {
            Err(BackoffErr::TimedOut)
          } else {
            Ok(plan.delay)
          };
        }
        match select(self.abort.aborted(), sleep(plan.delay)).await {
          Either::Left(()) => Err(BackoffErr::Aborted),
          Either::Right(()) => {
            if plan.clamped || check.is_expired(ExecClock.now_ns()) {
              Err(BackoffErr::TimedOut)
            } else {
              Ok(plan.delay)
            }
          }
        }
      }
      BackoffDeadline::Instant(at) => wait_until_instant(&mut self.state, self.abort, at).await,
    }
  }
}

/// Races one backoff delay against an `Instant` deadline resolved on the active
/// `hio_exec` timer wheel without reading the host wall clock directly.
#[cfg(feature = "rt")]
async fn wait_until_instant(
  state: &mut BackoffState,
  abort: &AbortToken,
  at: Instant,
) -> BackoffResult<Duration> {
  let mut dl = pin!(sleep_until(at));
  let mut abort_fut = pin!(abort.aborted());
  let mut delay_sleep = pin!(None::<Sleep>);
  let mut chosen_delay: Option<Duration> = None;

  poll_fn(|cx| {
    if abort_fut.as_mut().poll(cx).is_ready() {
      dl.cancel();
      delay_sleep.set(None);
      return Poll::Ready(Err(BackoffErr::Aborted));
    }
    if dl.as_mut().poll(cx).is_ready() {
      delay_sleep.set(None);
      return Poll::Ready(Err(BackoffErr::TimedOut));
    }
    let delay = match chosen_delay {
      Some(d) => d,
      None => {
        let d = state.next_delay();
        chosen_delay = Some(d);
        delay_sleep.set(Some(sleep(d)));
        d
      }
    };
    if let Some(sleep_fut) = delay_sleep.as_mut().as_pin_mut()
      && sleep_fut.poll(cx).is_ready()
    {
      dl.cancel();
      return Poll::Ready(Ok(delay));
    }
    Poll::Pending
  })
  .await
}

/// Runs bounded CAS attempts, retrying conflict errors with jittered exponential backoff.
///
/// Returns `Ok(None)` when every attempt ended in a conflicting error.
#[cfg(feature = "rt")]
pub async fn retry_cas_with<T, E, F, Fut>(
  limit: u32,
  backoff: ExpBackoff,
  mut is_conflict: impl FnMut(&E) -> bool,
  mut op: F,
) -> Result<Option<T>, E>
where
  F: FnMut(u32) -> Fut,
  Fut: Future<Output = Result<T, E>>,
{
  let max_attempts = limit.max(1);
  for attempt in 0..max_attempts {
    match op(attempt).await {
      Ok(val) => return Ok(Some(val)),
      Err(err) if is_conflict(&err) => {
        if attempt + 1 >= max_attempts {
          return Ok(None);
        }
        sleep(backoff.equal_jitter_delay(attempt)).await;
      }
      Err(err) => return Err(err),
    }
  }
  Ok(None)
}

/// Draws one bounded, fully jittered delay for retry `attempt`.
///
/// `attempt` zero already carries sub-millisecond jitter. A zero remaining
/// budget yields a zero delay so the caller can check the deadline and stop.
#[inline]
#[must_use]
pub fn cas_backoff_dur(attempt: u32, remaining: Option<Duration>) -> Duration {
  let mut delay = ExpBackoff::cas().delay(attempt);
  if let Some(remaining) = remaining {
    delay = delay.min(remaining);
  }
  delay
}

/// Sleeps for one bounded retry delay, honouring `deadline_ns` on the
/// single-core monotonic clock.
///
/// # Errors
/// Returns [`BackoffErr::TimedOut`] when `deadline_ns` already expired before
/// or after sleeping.
#[cfg(feature = "rt")]
pub async fn cas_backoff_wait_ns(attempt: u32, deadline_ns: Option<u64>) -> BackoffResult<()> {
  let check = DeadlineNs::new(deadline_ns);
  let now = now_ns();
  if check.is_expired(now) {
    return Err(BackoffErr::TimedOut);
  }
  let delay = cas_backoff_dur(attempt, check.remaining(now));
  if !delay.is_zero() {
    sleep(delay).await;
  }
  if check.is_expired(now_ns()) {
    Err(BackoffErr::TimedOut)
  } else {
    Ok(())
  }
}

/// Sleeps for one bounded retry delay, honouring `deadline`.
///
/// # Errors
/// Returns [`BackoffErr::TimedOut`] when `deadline` already expired before or
/// after sleeping.
#[cfg(feature = "rt")]
pub async fn cas_backoff_wait(attempt: u32, deadline: Option<Instant>) -> BackoffResult<()> {
  let Some(at) = deadline else {
    sleep(cas_backoff_dur(attempt, None)).await;
    return Ok(());
  };
  let mut dl = pin!(sleep_until(at));
  let mut delay_sleep = pin!(None::<Sleep>);
  let mut armed = false;

  poll_fn(|cx| {
    if dl.as_mut().poll(cx).is_ready() {
      delay_sleep.set(None);
      return Poll::Ready(Err(BackoffErr::TimedOut));
    }
    if !armed {
      armed = true;
      let delay = cas_backoff_dur(attempt, None);
      if delay.is_zero() {
        dl.cancel();
        return Poll::Ready(Ok(()));
      }
      delay_sleep.set(Some(sleep(delay)));
    }
    if let Some(sleep_fut) = delay_sleep.as_mut().as_pin_mut()
      && sleep_fut.poll(cx).is_ready()
    {
      dl.cancel();
      return Poll::Ready(Ok(()));
    }
    Poll::Pending
  })
  .await
}
