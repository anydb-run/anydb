//! TiKV retry classification, jittered exponential backoff and a budget-aware
//! retry loop.
//!
//! The classification names the concrete TiKV server errors so the storage
//! layer maps a decoded error to a [`RetryClass`] once and reuses the loop for
//! every read, write and coprocessor path.

use core::{future::Future, time::Duration};
use std::time::Instant;

use anydb_base::{ExpBackoff, FlowError, TimeoutBudget, precheck, with_budget};
use hio::{Either, sync::AbortToken, time::sleep};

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
  /// The store is busy; honor the server-provided wait before backing off.
  ServerIsBusy {
    /// Estimated wait reported by TiKV in milliseconds; zero means unknown.
    backoff_ms: u64,
  },
  /// The replica has not caught up with the max timestamp yet.
  MaxTimestampNotSynced,
  /// The read index is not ready yet on the routed peer.
  ReadIndexNotReady,
  /// The follower has not applied enough data; surface the failure unchanged.
  DataIsNotReady,
  /// The target store is full; cleanup and rollback RPCs may still proceed.
  DiskFull {
    /// Whether the request is allowed to run when the store is almost full.
    allowed_on_almost_full: bool,
  },
  /// The write outcome is unknown; retrying blindly is unsafe.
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
  /// committed, so the caller has to run `CheckTxnStatus` first.
  /// [`RetryClass::DataIsNotReady`] never may either: the client keeps the
  /// caller's routing mode and never downgrades an unready replica to a leader
  /// read, and replaying the same timestamp against the same replica cannot
  /// make progress. A [`RetryClass::DiskFull`] failure is only replayable when
  /// TiKV declared the request safe on an almost full store.
  #[inline]
  pub const fn is_retryable(self) -> bool {
    match self {
      Self::Fatal | Self::UndeterminedResult | Self::DataIsNotReady => false,
      Self::DiskFull {
        allowed_on_almost_full,
      } => allowed_on_almost_full,
      _ => true,
    }
  }

  /// Fixed server-provided wait, when the class carries one.
  #[inline]
  pub(crate) const fn server_delay(self) -> Option<Duration> {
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

impl Default for RetryCfg {
  #[inline]
  fn default() -> Self {
    Self {
      base_delay: Duration::from_millis(10),
      max_delay: Duration::from_secs(1),
      max_attempt: 8,
      jitter_pct: 20,
    }
  }
}

/// Delay before retry number `attempt` (one-based).
///
/// Returns `None` when the class is not retryable or the remaining budget is
/// already zero. The exponential step is drawn locally because it honours a
/// server-reported wait and the configured jitter percentage, while the jitter
/// itself comes from the shared [`ExpBackoff`] policy so every retry loop uses
/// one fully jittered source. Jitter is subtracted from the step, so the spread
/// survives the `max_delay` ceiling instead of collapsing into one deterministic
/// period that would synchronize every stateless node.
pub fn retry_delay(
  cfg: RetryCfg,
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
      let base = cfg
        .base_delay
        .as_nanos()
        .saturating_mul(1u128 << attempt.saturating_sub(1).min(MAX_SHIFT));
      Duration::from_nanos(u64::try_from(base).unwrap_or(u64::MAX))
    }
  };
  let step = raw.min(cfg.max_delay);
  let jitter_max =
    u64::try_from(step.as_micros().saturating_mul(u128::from(cfg.jitter_pct)) / PERCENT)
      .unwrap_or(u64::MAX);
  let delay = if jitter_max == 0 {
    step
  } else {
    let jitter = ExpBackoff::new(jitter_max, jitter_max, 0).delay(0);
    step.saturating_sub(jitter.min(step))
  };
  Some(match rem {
    Some(rem) => delay.min(rem),
    None => delay,
  })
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

/// Runs `op` until it succeeds, a non-replayable class is returned, the attempt
/// limit is reached, the budget expires or `abort` fires.
///
/// Every attempt is raced against the budget and the optional abort token, so a
/// blocking step inside `op` cannot outlive the caller's deadline. The last
/// failure is returned unchanged once retrying stops, which keeps the root
/// cause available to the caller; only a genuinely expired deadline becomes a
/// timeout.
pub async fn run_with_retry<T, O, Fut, N, E>(
  cfg: RetryCfg,
  budget: TimeoutBudget,
  abort: Option<&AbortToken>,
  now: N,
  mut op: O,
) -> Result<T, E>
where
  O: FnMut() -> Fut,
  Fut: Future<Output = Result<T, RetryFailure<E>>>,
  N: Fn() -> Instant,
  E: From<FlowError>,
{
  if cfg.max_attempt == 0 {
    return Err(FlowError::RetryExhausted.into());
  }
  let mut attempt = 0u32;
  loop {
    let at = now();
    precheck(budget, at, abort).map_err(E::from)?;
    let outcome = with_budget(op(), budget, at, abort)
      .await
      .map_err(E::from)?;
    let fail = match outcome {
      Ok(value) => return Ok(value),
      Err(fail) => fail,
    };
    let error = fail.error;
    let class = fail.class;
    if !class.is_retryable() {
      return Err(error);
    }
    if abort.is_some_and(AbortToken::is_aborted) {
      return Err(FlowError::Canceled.into());
    }
    let at = now();
    if let Some(kind) = budget.expired_kind(at) {
      return Err(FlowError::Timeout(kind).into());
    }
    attempt = attempt.saturating_add(1);
    if attempt >= cfg.max_attempt {
      return Err(error);
    }
    let rem = budget.remaining_dur(at);
    let Some(delay) = retry_delay(cfg, class, attempt, rem) else {
      return Err(error);
    };
    if let Some(rem) = rem
      && delay >= rem
    {
      // The next step would only burn the remaining window and then time out;
      // surface the real failure rather than a timeout that has not happened.
      return Err(error);
    }
    match abort {
      Some(token) => match hio::select(sleep(delay), token.aborted()).await {
        Either::Left(()) => {}
        Either::Right(()) => return Err(FlowError::Canceled.into()),
      },
      None => sleep(delay).await,
    }
  }
}
