//! Fully jittered exponential backoff for compare-and-swap retry loops.
//!
//! Every attempt draws a delay in `1..=ceiling` instead of sleeping for a fixed
//! period, so competing stateless nodes spread their retries instead of waking
//! in lockstep. The delay is clamped to the caller's remaining budget, which
//! keeps a near-deadline retry from overshooting its statement timeout.

use core::time::Duration;
use std::time::Instant;

use hio::{Either, select, sync::AbortToken, time::sleep};

use crate::{
  error::{Error, Result},
  timeout::{TimeoutBudget, TimeoutKind},
};

/// Delay ceiling of attempt zero in microseconds.
pub const CAS_BACKOFF_BASE_US: u64 = 1_000;
/// Largest delay one retry may draw, in microseconds.
pub const CAS_BACKOFF_CAP_US: u64 = 16_000;

/// Exponential backoff policy shared by every retry loop.
///
/// The ceiling doubles per attempt from `base_us` up to `cap_us`, and the
/// actual delay is drawn uniformly from `1..=ceiling`. Independent nodes
/// therefore spread their retries instead of waking in lockstep.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExpBackoff {
  base_us: u64,
  cap_us: u64,
  max_shift: u32,
}

impl ExpBackoff {
  /// Builds a policy, clamping the cap up to the base and the shift to 63.
  #[inline]
  pub const fn new(base_us: u64, cap_us: u64, max_shift: u32) -> Self {
    Self {
      base_us,
      cap_us: if cap_us < base_us { base_us } else { cap_us },
      max_shift: if max_shift > 63 { 63 } else { max_shift },
    }
  }

  /// Policy matching the compare-and-swap retry constants.
  #[inline]
  pub const fn cas() -> Self {
    Self::new(CAS_BACKOFF_BASE_US, CAS_BACKOFF_CAP_US, 4)
  }

  /// Delay ceiling of attempt zero.
  #[inline]
  pub const fn base_us(self) -> u64 {
    self.base_us
  }

  /// Largest delay this policy ever draws.
  #[inline]
  pub const fn cap_us(self) -> u64 {
    self.cap_us
  }

  /// Largest shift applied to the base delay.
  #[inline]
  pub const fn max_shift(self) -> u32 {
    self.max_shift
  }

  /// Draws one fully jittered delay for `attempt`.
  #[inline]
  pub fn delay(self, attempt: u32) -> Duration {
    Duration::from_micros(1 + jitter_us(self, attempt))
  }

  /// Starts a stateful retry sequence under this policy.
  #[inline]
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
  let shift_len = attempt.min(cfg.max_shift);
  let ceiling = cfg
    .base_us
    .checked_shl(shift_len)
    .unwrap_or(cfg.cap_us)
    .min(cfg.cap_us)
    .max(1);
  fastrand::u64(0..ceiling)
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
  pub const fn new(cfg: ExpBackoff) -> Self {
    Self { cfg, attempt: 0 }
  }

  /// Number of delays already handed out.
  #[inline]
  pub const fn attempt(self) -> u32 {
    self.attempt
  }

  /// Policy in force.
  #[inline]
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

  /// Returns to attempt zero after a success.
  #[inline]
  pub const fn reset(&mut self) {
    self.attempt = 0;
  }
}

/// Retry loop that races every delay against a deadline and an abort token.
///
/// The deadline is clamped before sleeping, so the last attempt never overshoots
/// the statement budget, and an abort during the sleep returns immediately with
/// [`Error::Canceled`].
#[derive(Debug)]
pub struct AbortableBackoff<'a> {
  state: BackoffState,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

impl<'a> AbortableBackoff<'a> {
  /// Binds a policy to the statement budget and cooperative abort token.
  #[inline]
  pub const fn new(cfg: ExpBackoff, budget: TimeoutBudget, abort: &'a AbortToken) -> Self {
    Self {
      state: cfg.state(),
      budget,
      abort,
    }
  }

  /// Number of completed attempts.
  #[inline]
  pub const fn attempt(&self) -> u32 {
    self.state.attempt()
  }

  /// Returns to attempt zero after a success.
  #[inline]
  pub const fn reset(&mut self) {
    self.state.reset();
  }

  /// Waits one clamped retry delay and returns the delay actually slept.
  pub async fn wait(&mut self) -> Result<Duration> {
    if self.abort.is_aborted() {
      return Err(Error::Canceled);
    }
    self.budget.check(Instant::now())?;
    let mut delay = self.state.next_delay();
    let mut clamped = false;
    if let Some(remaining) = self.budget.remaining_dur(Instant::now())
      && delay >= remaining
    {
      delay = remaining;
      clamped = true;
    }
    if delay.is_zero() {
      return Ok(delay);
    }
    match select(self.abort.aborted(), sleep(delay)).await {
      Either::Left(()) => Err(Error::Canceled),
      Either::Right(()) => {
        if clamped {
          // The budget cut the delay short, so the deadline is the reason the
          // sleep ended even when a virtual test clock has not advanced the
          // caller's `Instant` yet.
          let kind = self
            .budget
            .earliest_deadline_kind()
            .map(|(_, kind)| kind)
            .unwrap_or(TimeoutKind::Statement);
          Err(Error::Timeout(kind))
        } else {
          self.budget.check(Instant::now())?;
          Ok(delay)
        }
      }
    }
  }
}

/// Draws one bounded, fully jittered delay for retry `attempt`.
///
/// `attempt` zero already carries sub-millisecond jitter. A zero remaining
/// budget yields a zero delay so the caller can check the budget and stop.
pub fn cas_backoff_dur(attempt: u32, remaining: Option<Duration>) -> Duration {
  // Delegate the ceiling and jitter to the shared policy so this compatibility
  // entry point cannot drift from `ExpBackoff::cas`.
  let mut delay = ExpBackoff::cas().delay(attempt);
  if let Some(remaining) = remaining {
    delay = delay.min(remaining);
  }
  delay
}

/// Sleeps for one bounded retry delay, honouring `budget`.
///
/// Returns [`Error::Timeout`] when the budget already expired before or after
/// the sleep, matching the storage retry contract.
pub async fn cas_backoff_wait(attempt: u32, budget: TimeoutBudget) -> Result<()> {
  check_budget(budget)?;
  let delay = cas_backoff_dur(attempt, budget.remaining_dur(Instant::now()));
  if !delay.is_zero() {
    sleep(delay).await;
  }
  check_budget(budget)
}

/// Rejects an already expired budget.
#[inline]
fn check_budget(budget: TimeoutBudget) -> Result<()> {
  match budget.expired_kind(Instant::now()) {
    Some(kind) => Err(Error::Timeout(kind)),
    None => Ok(()),
  }
}
