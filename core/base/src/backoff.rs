//! Fully jittered exponential backoff for compare-and-swap retry loops.
//!
//! Every attempt draws a delay in `1..=ceiling` instead of sleeping for a fixed
//! period, so competing stateless nodes spread their retries instead of waking
//! in lockstep. The delay is clamped to the caller's remaining budget, which
//! keeps a near-deadline retry from overshooting its statement timeout.

use core::time::Duration;
use std::time::Instant;

use hio::time::sleep;

use crate::{
  crypto::random_fill,
  error::{Error, Result},
  timeout::TimeoutBudget,
};

/// Delay ceiling of attempt zero in microseconds.
pub const CAS_BACKOFF_BASE_US: u64 = 1_000;
/// Largest delay one retry may draw, in microseconds.
pub const CAS_BACKOFF_CAP_US: u64 = 16_000;

/// Draws one bounded, fully jittered delay for retry `attempt`.
///
/// `attempt` zero already carries sub-millisecond jitter. A zero remaining
/// budget yields a zero delay so the caller can check the budget and stop.
pub fn cas_backoff_dur(attempt: u32, remaining: Option<Duration>) -> Duration {
  let shift = attempt.min(4);
  let ceiling = CAS_BACKOFF_BASE_US
    .checked_shl(shift)
    .unwrap_or(CAS_BACKOFF_CAP_US)
    .min(CAS_BACKOFF_CAP_US);
  let mut raw = [0_u8; 8];
  let jitter = if random_fill(&mut raw) {
    u64::from_le_bytes(raw) % ceiling
  } else {
    u64::from(attempt) % ceiling
  };
  let mut delay = Duration::from_micros(1 + jitter);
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
