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

use crate::{error::FlowError, stream::with_budget};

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
  /// Whether a failure of this class may be replayed blindly.
  ///
  /// [`RetryClass::UndeterminedResult`] never may: the write may already have
  /// committed, so the caller has to run `CheckTxnStatus` first. A
  /// [`RetryClass::DiskFull`] failure is only replayable when TiKV declared the
  /// request safe on an almost full store.
  #[inline]
  pub const fn is_retryable(self) -> bool {
    match self {
      Self::Fatal | Self::UndeterminedResult => false,
      Self::DiskFull {
        allowed_on_almost_full,
      } => allowed_on_almost_full,
      _ => true,
    }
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
  /// already zero. Jitter is subtracted from the exponential step, so the
  /// spread survives the `max_delay` ceiling instead of collapsing into one
  /// deterministic period that would synchronize every stateless node.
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
    let raw = match class.server_delay() {
      Some(fixed) => fixed,
      None => {
        let base = self
          .cfg
          .base_delay
          .as_nanos()
          .saturating_mul(1u128 << attempt.saturating_sub(1).min(MAX_SHIFT));
        Duration::from_nanos(u64::try_from(base).unwrap_or(u64::MAX))
      }
    };
    let step = raw.min(self.cfg.max_delay);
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
    let delay = step.saturating_sub(jitter);
    Some(match rem {
      Some(rem) => delay.min(rem),
      None => delay,
    })
  }
}

/// One failed attempt together with its retry classification.
#[derive(Debug)]
pub struct RetryFailure<E = FlowError> {
  /// Which retry policy applies.
  pub class: RetryClass,
  /// Error reported if retrying stops.
  pub error: E,
}

impl<E> RetryFailure<E> {
  /// Wraps `error` under `class`.
  #[inline]
  pub const fn new(class: RetryClass, error: E) -> Self {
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

/// Runs `op` until it succeeds, a non-replayable class is returned, the attempt
/// limit is reached, the budget expires or `abort` fires.
///
/// Every attempt is raced against the budget and the abort token, so a blocking
/// step inside `op` cannot outlive the caller's deadline. The last failure is
/// returned unchanged once retrying stops, which keeps the root cause available
/// to the caller.
pub async fn run_with_retry<T, O, Fut, N, E>(
  cfg: RetryCfg,
  budget: TimeoutBudget,
  abort: &AbortToken,
  now: N,
  mut op: O,
) -> Result<T, FlowError>
where
  O: FnMut() -> Fut,
  Fut: Future<Output = Result<T, RetryFailure<E>>>,
  N: Fn() -> Instant,
  E: Into<FlowError>,
{
  if cfg.max_attempt == 0 {
    return Err(FlowError::RetryExhausted);
  }
  let backoff = RetryBackoff::new(cfg);
  let mut attempt = 0u32;
  loop {
    precheck(budget, now(), Some(abort))?;
    let outcome = with_budget(op(), budget, now(), Some(abort)).await?;
    let fail = match outcome {
      Ok(value) => return Ok(value),
      Err(fail) => fail,
    };
    let error = fail.error.into();
    let class = fail.class;
    if !class.is_retryable() {
      return Err(error);
    }
    if abort.is_aborted() {
      return Err(FlowError::Canceled);
    }
    let at = now();
    if let Some(kind) = budget.expired_kind(at) {
      return Err(FlowError::Timeout(kind));
    }
    attempt = attempt.saturating_add(1);
    if attempt >= cfg.max_attempt {
      return Err(error);
    }
    let rem = budget.remaining_dur(at);
    let Some(delay) = backoff.delay(class, attempt, rem) else {
      return Err(FlowError::RetryExhausted);
    };
    if let Some(rem) = rem
      && delay >= rem
    {
      // Sleeping for the whole remaining budget only to time out afterwards
      // wastes the window; surface the deadline now.
      let kind = budget
        .expired_kind(at + rem)
        .unwrap_or(TimeoutKind::Statement);
      return Err(FlowError::Timeout(kind));
    }
    match hio::select(sleep(delay), abort.aborted()).await {
      Either::Left(()) => {}
      Either::Right(()) => return Err(FlowError::Canceled),
    }
  }
}
