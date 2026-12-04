//! Platform-agnostic retry classification, jittered exponential backoff and a
//! budget-aware retry loop.
//!
//! The classification deliberately names no TiKV protocol type: the storage
//! layer maps a concrete error to a [`RetryClass`] before handing it here, so
//! this module stays reusable and testable without code generation.

use core::{future::Future, time::Duration};
use std::time::Instant;

use anydb_base::{TimeoutBudget, TimeoutKind};
use hio::{Either, sync::AbortToken, time::sleep};

use crate::error::FlowError;

/// Maximum exponent applied to the base delay, which keeps the shift in range.
const MAX_SHIFT: u32 = 20;
/// Percentage points per whole unit, used for jitter arithmetic.
const PERCENT: u128 = 100;

/// Why an operation failed and whether retrying it is meaningful.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryClass {
  /// The region moved or its epoch is stale; refresh metadata and retry.
  RegionStale,
  /// The region leader changed; refresh the routing entry and retry.
  LeaderChanged,
  /// The store reported `StoreBusy` or a TiKV `HealthFeedback` slowdown.
  StoreBusy,
  /// The store is busy; honor the server-provided wait before backing off.
  ServerIsBusy {
    /// Estimated wait reported by TiKV in milliseconds; zero means unknown.
    backoff_ms: u64,
  },
  /// The replica has not caught up with the max timestamp yet.
  MaxTimestampNotSynced,
  /// The read index is not ready yet on the routed peer.
  ReadIndexNotReady,
  /// The follower has not applied enough data; fall back to the leader.
  DataIsNotReady,
  /// A pessimistic lock conflict; retry with backoff.
  LockConflict,
  /// The target store is full; cleanup and rollback RPCs may still proceed.
  DiskFull {
    /// Whether the request is allowed to run when the store is almost full.
    allowed_on_almost_full: bool,
  },
  /// The write outcome is unknown; verify the transaction status first.
  UndeterminedResult,
  /// A transient transport failure such as a reset connection.
  TransientIo,
  /// The failure is permanent and must be surfaced immediately.
  Fatal,
}

impl RetryClass {
  /// Whether a failure of this class may be retried.
  ///
  /// [`RetryClass::UndeterminedResult`] is retryable only through a
  /// `CheckTxnStatus` verification round, never by blindly repeating a write;
  /// see [`RetryClass::needs_txn_status_check`].
  #[inline]
  pub const fn is_retryable(self) -> bool {
    !matches!(self, Self::Fatal)
  }

  /// Whether the caller must verify the transaction status before retrying.
  #[inline]
  pub const fn needs_txn_status_check(self) -> bool {
    matches!(self, Self::UndeterminedResult)
  }

  /// Whether a follower or stale read must fall back to the region leader.
  #[inline]
  pub const fn requires_leader(self) -> bool {
    matches!(self, Self::DataIsNotReady | Self::ReadIndexNotReady)
  }

  /// Fixed server-provided wait, when the class carries one.
  #[inline]
  pub const fn server_delay(self) -> Option<Duration> {
    match self {
      Self::ServerIsBusy { backoff_ms } if backoff_ms > 0 => {
        Some(Duration::from_millis(backoff_ms))
      }
      _ => None,
    }
  }
}

/// Retry policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryCfg {
  /// Delay before the first retry.
  pub base_delay: Duration,
  /// Upper bound of one backoff sleep.
  pub max_delay: Duration,
  /// Maximum number of attempts, including the first.
  pub max_attempt: u32,
  /// Random extra delay as a percentage of the exponential step.
  pub jitter_pct: u32,
}

impl RetryCfg {
  /// Creates a policy with the given bounds.
  #[inline]
  pub const fn new(base_delay: Duration, max_delay: Duration, max_attempt: u32) -> Self {
    Self {
      base_delay,
      max_delay,
      max_attempt,
      jitter_pct: 20,
    }
  }
}

impl Default for RetryCfg {
  #[inline]
  fn default() -> Self {
    Self::new(Duration::from_millis(10), Duration::from_secs(1), 8)
  }
}

/// Jittered exponential backoff bounded by the caller's remaining budget.
#[derive(Debug, Clone, Copy)]
pub struct RetryBackoff {
  cfg: RetryCfg,
}

impl RetryBackoff {
  /// Creates a backoff generator for `cfg`.
  #[inline]
  pub const fn new(cfg: RetryCfg) -> Self {
    Self { cfg }
  }

  /// Policy this generator applies.
  #[inline]
  pub const fn cfg(&self) -> RetryCfg {
    self.cfg
  }

  /// Delay before retry number `attempt` (one-based).
  ///
  /// Returns `None` when the class is not retryable or the remaining budget is
  /// already zero. Otherwise the returned delay never exceeds `remain`, so a
  /// caller can sleep it without overshooting the statement, transaction or
  /// lock deadline.
  pub fn delay(
    &self,
    class: RetryClass,
    attempt: u32,
    remain: Option<Duration>,
  ) -> Option<Duration> {
    if !class.is_retryable() {
      return None;
    }
    let rem = match remain {
      Some(rem) if rem.is_zero() => return None,
      other => other,
    };
    // A store that reports its own wait must be honored before the local
    // exponential schedule is applied; otherwise a short local base retries a
    // congested store far too early.
    let step = match class.server_delay() {
      Some(fixed) => fixed.min(self.cfg.max_delay),
      None => {
        let base = self
          .cfg
          .base_delay
          .as_nanos()
          .saturating_mul(1u128 << attempt.saturating_sub(1).min(MAX_SHIFT));
        Duration::from_nanos(u64::try_from(base).unwrap_or(u64::MAX)).min(self.cfg.max_delay)
      }
    };
    let jitter_max = step
      .as_nanos()
      .saturating_mul(u128::from(self.cfg.jitter_pct))
      / PERCENT;
    let jitter = if jitter_max == 0 {
      Duration::ZERO
    } else {
      let hi = u64::try_from(jitter_max).unwrap_or(u64::MAX);
      Duration::from_nanos(fastrand::u64(0..=hi))
    };
    let delay = step.saturating_add(jitter).min(self.cfg.max_delay);
    Some(match rem {
      Some(rem) => delay.min(rem),
      None => delay,
    })
  }
}

/// One failed attempt together with its retry classification.
#[derive(Debug)]
pub struct RetryFailure {
  /// Which retry policy applies.
  pub class: RetryClass,
  /// Error reported if retrying stops.
  ///
  /// [`run_with_retry`] returns it unchanged for [`RetryClass::Fatal`]. For a
  /// retryable class it is discarded once the attempt limit or deadline is
  /// reached, and [`FlowError::RetryExhausted`] or [`FlowError::Timeout`] is
  /// returned instead.
  pub error: FlowError,
}

impl RetryFailure {
  /// Wraps `error` under `class`.
  #[inline]
  pub const fn new(class: RetryClass, error: FlowError) -> Self {
    Self { class, error }
  }
}

/// Rejects an expired budget or an already-aborted token.
pub(crate) fn precheck(
  budget: TimeoutBudget,
  now: Instant,
  abort: Option<&AbortToken>,
) -> Result<(), FlowError> {
  if abort.is_some_and(AbortToken::is_aborted) {
    return Err(FlowError::Canceled);
  }
  match budget.expired_kind(now) {
    Some(kind) => Err(FlowError::Timeout(kind)),
    None => Ok(()),
  }
}

/// Timeout kind reported once an effective deadline has fired.
///
/// The runtime timer may fire from a virtual clock that runs ahead of
/// `Instant::now`, so when the wall clock has not caught up yet the earliest
/// configured deadline still identifies the exact kind.
pub(crate) fn budget_timeout_kind(budget: TimeoutBudget) -> TimeoutKind {
  budget
    .expired_kind(Instant::now())
    .or_else(|| {
      budget
        .effective_deadline()
        .and_then(|d| budget.expired_kind(d))
    })
    .unwrap_or(TimeoutKind::Statement)
}

/// Runs `op` until it succeeds, a fatal class is returned, the attempt limit is
/// reached, the budget expires or `abort` fires.
///
/// `now` supplies the current instant so tests can drive a simulated clock
/// independently of [`Instant::now`]. The backoff sleep is clamped to the
/// remaining budget and raced against `abort`, so neither a retry nor a
/// cancellation can outlive the caller's deadline.
pub async fn run_with_retry<T, O, Fut, N>(
  cfg: RetryCfg,
  budget: TimeoutBudget,
  abort: &AbortToken,
  now: N,
  mut op: O,
) -> Result<T, FlowError>
where
  O: FnMut() -> Fut,
  Fut: Future<Output = Result<T, RetryFailure>>,
  N: Fn() -> Instant,
{
  let backoff = RetryBackoff::new(cfg);
  let mut attempt = 0u32;
  loop {
    precheck(budget, now(), Some(abort))?;
    match op().await {
      Ok(value) => return Ok(value),
      Err(fail) if fail.class.is_retryable() => {
        attempt = attempt.saturating_add(1);
        if attempt >= cfg.max_attempt {
          return Err(FlowError::RetryExhausted);
        }
        let at = now();
        if let Some(kind) = budget.expired_kind(at) {
          return Err(FlowError::Timeout(kind));
        }
        let Some(delay) = backoff.delay(fail.class, attempt, budget.remaining_dur(at)) else {
          return Err(FlowError::RetryExhausted);
        };
        match hio::select(sleep(delay), abort.aborted()).await {
          Either::Left(()) => {}
          Either::Right(()) => return Err(FlowError::Canceled),
        }
      }
      Err(fail) => return Err(fail.error),
    }
  }
}
