//! Cooperative flow control shared by scans, coprocessor paging and the
//! executor: deadline-aware combinators, cancellation-aware budgets, failure
//! classification and an adaptive in-flight window.
//!
//! Every primitive is single-core: concurrency accounting uses
//! [`hio::sync::Semaphore`], cancellation uses [`hio::sync::AbortToken`] and
//! deadlines use [`hio::time::timeout_at`]. No second synchronization
//! primitive or hand-rolled waiter list exists here.

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};
use std::{cell::Cell, time::Instant};

use hio::{
  sync::{AbortFut, AbortToken, MAX_PERMIT, Semaphore, SemaphorePermit},
  time::{Sleep, sleep_until},
};
use thiserror::Error;

use crate::{
  Error as BaseError, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_PROTOCOL_VIOLATION,
  SQLSTATE_QUERY_CANCELED, TimeoutBudget, TimeoutKind,
};

/// Failures raised by the cooperative flow layer.
///
/// Lower layers keep their own rich errors; this type only carries what the
/// flow control path must distinguish: which deadline fired, whether the work
/// was cancelled or the peer closed, and whether retrying is still allowed.
#[derive(Debug, Error)]
pub enum FlowError {
  /// A statement, transaction or lock deadline expired.
  #[error("{0}")]
  Timeout(TimeoutKind),
  /// Cooperative cancellation fired through [`hio::sync::AbortToken`].
  #[error("flow operation canceled")]
  Canceled,
  /// The peer closed the stream or one-shot channel.
  #[error("flow stream closed")]
  Closed,
  /// Every retry attempt and the configured attempt limit were used up.
  #[error("flow retry attempts exhausted")]
  RetryExhausted,
}

impl FlowError {
  /// Timeout kind carried by this error, if any.
  #[inline]
  pub const fn timeout_kind(&self) -> Option<TimeoutKind> {
    match self {
      Self::Timeout(kind) => Some(*kind),
      _ => None,
    }
  }

  /// PostgreSQL SQLSTATE this failure maps to.
  ///
  /// This is the single authoritative mapping every engine reuses instead of
  /// keeping its own copy.
  #[inline]
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::Timeout(kind) => kind.sqlstate(),
      Self::Canceled => SQLSTATE_QUERY_CANCELED,
      Self::Closed => SQLSTATE_PROTOCOL_VIOLATION,
      Self::RetryExhausted => SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    }
  }

  /// Whether the same operation may be replayed after this failure.
  ///
  /// A cancellation is final and an exhausted retry budget needs a fresh
  /// policy. A timeout is also final: the deadline already fired, so replaying
  /// the same work under the same budget cannot make progress, matching
  /// [`crate::Error::Timeout`] which callers never retry in place. Only a
  /// transiently closed stream may be reopened.
  #[inline]
  pub const fn is_retryable(&self) -> bool {
    matches!(self, Self::Closed)
  }
}

impl From<FlowError> for BaseError {
  fn from(err: FlowError) -> Self {
    match err {
      FlowError::Timeout(kind) => BaseError::Timeout(kind),
      // A cancellation is not a statement timeout: engines such as MariaDB map
      // the two to different error codes.
      FlowError::Canceled => BaseError::Canceled,
      FlowError::Closed => BaseError::Protocol("flow stream closed"),
      FlowError::RetryExhausted => BaseError::LimitExceeded("flow retry attempts exhausted"),
    }
  }
}

/// Polls `fut` once under `budget` and `abort` without triplicating `F` across `hio::select`.
///
/// The deadline kind is resolved when the future is built, so a timer that
/// fires from a clock ahead of `now` still reports a transaction or lock
/// timeout instead of degrading to a statement timeout.
struct BudgetFut<'a, F> {
  fut: F,
  timer: Option<(Sleep, TimeoutKind)>,
  abort: Option<AbortFut<'a>>,
  precheck_err: Option<FlowError>,
}

impl<F: Future> Future for BudgetFut<'_, F> {
  type Output = Result<F::Output, FlowError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: Structural pin projection; none of the pinned fields (`fut`, `timer`, `abort`)
    // are ever moved out or overwritten while this future is pinned.
    let me = unsafe { self.get_unchecked_mut() };
    if let Some(err) = me.precheck_err.take() {
      return Poll::Ready(Err(err));
    }
    // SAFETY: `me.fut` stays pinned for the lifetime of `self`.
    if let Poll::Ready(out) = unsafe { Pin::new_unchecked(&mut me.fut) }.poll(cx) {
      return Poll::Ready(Ok(out));
    }
    if let Some(abort) = me.abort.as_mut() {
      // SAFETY: `abort` stays pinned inside `me.abort` and is never replaced after creation.
      if unsafe { Pin::new_unchecked(abort) }.poll(cx).is_ready() {
        return Poll::Ready(Err(FlowError::Canceled));
      }
    }
    if let Some((timer, kind)) = me.timer.as_mut() {
      // SAFETY: `timer` stays pinned inside `me.timer` and is never replaced after creation.
      if unsafe { Pin::new_unchecked(timer) }.poll(cx).is_ready() {
        return Poll::Ready(Err(FlowError::Timeout(*kind)));
      }
    }
    Poll::Pending
  }
}

/// Rejects an expired budget or an already-aborted token.
pub fn precheck(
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

/// Waits for `fut` under `budget` and races it against cooperative abort.
pub fn with_budget<'a, F: Future + 'a>(
  fut: F,
  budget: TimeoutBudget,
  now: Instant,
  abort: Option<&'a AbortToken>,
) -> impl Future<Output = Result<F::Output, FlowError>> + 'a {
  let precheck_err = precheck(budget, now, abort).err();
  let (timer, abort_fut) = if precheck_err.is_none() {
    (
      budget
        .earliest_deadline_kind()
        .map(|(deadline, kind)| (sleep_until(deadline), kind)),
      abort.map(AbortToken::aborted),
    )
  } else {
    (None, None)
  };
  BudgetFut {
    fut,
    timer,
    abort: abort_fut,
    precheck_err,
  }
}

/// Slowest score still considered healthy.
const HEALTHY_SLOW_SCORE: u32 = 1;
/// Smallest score that triggers a throttle.
const THROTTLE_SLOW_SCORE: u32 = 2;
/// Highest score the store reports.
const MAX_SLOW_SCORE: u32 = 100;
/// Percentage of the window removed at the smallest throttling score.
const MIN_SHRINK_PCT: u32 = 50;
/// Percentage of the window removed at the highest score.
const MAX_SHRINK_PCT: u32 = 90;
/// Score used when only the measured RTT crosses its ceiling.
const RTT_SLOW_SCORE: u32 = 2;
/// Default transport layer load ceiling; loads above it throttle the window.
const DEFAULT_TRANSPORT_LOAD_CEILING: u64 = 75;

/// Adapts the in-flight window and paging size to store health.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowCfg {
  /// Initial congestion window.
  pub init_cwnd: u32,
  /// Lower bound of the congestion window.
  pub min_cwnd: u32,
  /// Upper bound of the congestion window.
  pub max_cwnd: u32,
  /// Initial number of rows requested per page.
  pub init_paging_size: u32,
  /// Lower bound of the paging size.
  pub min_paging_size: u32,
  /// Upper bound of the paging size.
  pub max_paging_size: u32,
  /// Additive increment of the window per healthy sample.
  pub increase_step: u32,
  /// Additive increment of the paging size per healthy sample.
  pub paging_step: u32,
  /// RTT above which a sample counts as throttled; zero disables the check.
  pub rtt_ceiling_us: u64,
  /// Transport layer load above which a sample counts as throttled.
  pub transport_load_ceiling: u64,
}

impl WindowCfg {
  /// Balanced defaults for a coprocessor paging stream.
  #[inline]
  pub const fn new() -> Self {
    Self {
      init_cwnd: 8,
      min_cwnd: 1,
      max_cwnd: 256,
      init_paging_size: 256,
      min_paging_size: 16,
      max_paging_size: 4096,
      increase_step: 1,
      paging_step: 16,
      rtt_ceiling_us: 0,
      transport_load_ceiling: DEFAULT_TRANSPORT_LOAD_CEILING,
    }
  }
}

impl Default for WindowCfg {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Congestion window and paging size for one store.
pub struct AdaptiveWindow {
  sem: Semaphore,
  cfg: WindowCfg,
  cwnd: Cell<u32>,
  paging_size: Cell<u32>,
  ssthresh: Cell<u32>,
  last_feedback_seq: Cell<u64>,
}

impl AdaptiveWindow {
  /// Creates a window whose semaphore starts at the configured initial size.
  pub fn new(cfg: WindowCfg) -> Self {
    // Normalize once so every later arithmetic step stays inside the bounds.
    let min_cwnd = cfg.min_cwnd.max(1);
    let max_cwnd = cfg
      .max_cwnd
      .max(min_cwnd)
      .min(u32::try_from(MAX_PERMIT).unwrap_or(u32::MAX));
    let init_cwnd = cfg.init_cwnd.clamp(min_cwnd, max_cwnd);
    let min_paging_size = cfg.min_paging_size.max(1);
    let max_paging_size = cfg.max_paging_size.max(min_paging_size);
    let init_paging_size = cfg.init_paging_size.clamp(min_paging_size, max_paging_size);
    let cfg = WindowCfg {
      init_cwnd,
      min_cwnd,
      max_cwnd,
      init_paging_size,
      min_paging_size,
      max_paging_size,
      increase_step: cfg.increase_step.max(1),
      paging_step: cfg.paging_step.max(1),
      rtt_ceiling_us: cfg.rtt_ceiling_us,
      transport_load_ceiling: cfg.transport_load_ceiling.max(1),
    };
    Self {
      sem: Semaphore::new(init_cwnd as usize),
      cfg,
      cwnd: Cell::new(init_cwnd),
      paging_size: Cell::new(init_paging_size),
      ssthresh: Cell::new(max_cwnd),
      last_feedback_seq: Cell::new(0),
    }
  }

  /// Current page size in rows.
  #[inline]
  pub fn paging_size(&self) -> u32 {
    self.paging_size.get()
  }

  /// Capacity of the underlying semaphore.
  #[inline]
  pub fn limit(&self) -> usize {
    self.sem.limit()
  }

  /// Applies one health sample, optionally deduplicated by its monotonic
  /// `HealthFeedback.feedback_seq_no`.
  ///
  /// A repeated or stale snapshot is ignored. The score maps to a bounded
  /// multiplicative decrease instead of a raw divisor, and a healthy sample
  /// doubles the window during slow start or grows it additively once
  /// `ssthresh` is reached.
  pub fn record_feedback(&self, feedback_seq_no: Option<u64>, slow_score: u32, rtt_us: u64) {
    self.record_sample(feedback_seq_no, Some(slow_score), rtt_us, None);
  }

  /// Applies one store health sample together with its transport layer load.
  ///
  /// The health score keeps its sequence deduplication while the per-frame
  /// transport load is always folded into the effective throttling score.
  pub fn record_feedback_with_load(
    &self,
    feedback_seq_no: Option<u64>,
    slow_score: u32,
    rtt_us: u64,
    transport_layer_load: u64,
  ) {
    self.record_sample(
      feedback_seq_no,
      Some(slow_score),
      rtt_us,
      Some(transport_layer_load),
    );
  }

  /// Applies a transport layer load sample without a health feedback snapshot.
  pub fn record_transport_load(&self, transport_layer_load: u64) {
    self.record_sample(None, None, 0, Some(transport_layer_load));
  }

  fn record_sample(
    &self,
    feedback_seq_no: Option<u64>,
    slow_score: Option<u32>,
    rtt_us: u64,
    transport_layer_load: Option<u64>,
  ) {
    let health_score = match feedback_seq_no {
      Some(seq) => {
        if seq <= self.last_feedback_seq.get() {
          None
        } else {
          self.last_feedback_seq.set(seq);
          slow_score
        }
      }
      None => slow_score,
    };
    let load_score = transport_layer_load
      .map(|load| transport_load_score(load, self.cfg.transport_load_ceiling));
    let Some(score) = (match (health_score, load_score) {
      (Some(health), Some(load)) => Some(health.max(load)),
      (Some(health), None) => Some(health),
      (None, Some(load)) => Some(load),
      (None, None) => None,
    }) else {
      return;
    };
    let over_rtt = self.cfg.rtt_ceiling_us != 0 && rtt_us > self.cfg.rtt_ceiling_us;
    if score > HEALTHY_SLOW_SCORE || over_rtt {
      self.on_throttled(score.max(RTT_SLOW_SCORE));
    } else {
      self.on_healthy();
    }
  }

  /// Slow-start doubling below `ssthresh`, additive increase above it.
  fn on_healthy(&self) {
    let cur = self.cwnd.get();
    let next = if cur < self.ssthresh.get() {
      cur.saturating_mul(2).min(self.ssthresh.get())
    } else {
      cur.saturating_add(self.cfg.increase_step)
    }
    .min(self.cfg.max_cwnd);
    self.cwnd.set(next);
    self.sem.update_limit(next as usize);
    let page = self.paging_size.get();
    let next_page = page
      .saturating_add(self.cfg.paging_step)
      .min(self.cfg.max_paging_size);
    self.paging_size.set(next_page);
  }

  /// Multiplicative decrease bounded by the store slowdown score.
  fn on_throttled(&self, slow_score: u32) {
    let score = slow_score.clamp(THROTTLE_SLOW_SCORE, MAX_SLOW_SCORE);
    let span = u64::from(MAX_SHRINK_PCT - MIN_SHRINK_PCT);
    let over = u64::from(score - THROTTLE_SLOW_SCORE);
    let den = u64::from(MAX_SLOW_SCORE - THROTTLE_SLOW_SCORE);
    let pct = u64::from(MIN_SHRINK_PCT) + over.saturating_mul(span) / den;
    let cur = u64::from(self.cwnd.get());
    let next = (cur - cur.saturating_mul(pct) / 100).max(u64::from(self.cfg.min_cwnd)) as u32;
    self.ssthresh.set(next);
    self.cwnd.set(next);
    self.sem.update_limit(next as usize);
    let page = u64::from(self.paging_size.get());
    let next_page =
      (page - page.saturating_mul(pct) / 100).max(u64::from(self.cfg.min_paging_size)) as u32;
    self.paging_size.set(next_page);
  }

  /// Acquires one in-flight permit bounded by `budget` and `abort`.
  ///
  /// Returns [`FlowError::Canceled`] as soon as the token fires and
  /// [`FlowError::Timeout`] with the exact deadline kind once the budget is
  /// exhausted.
  pub async fn acquire_permit(
    &self,
    budget: TimeoutBudget,
    now: Instant,
    abort: Option<&AbortToken>,
  ) -> Result<SemaphorePermit<'_>, FlowError> {
    with_budget(self.sem.acquire(1), budget, now, abort)
      .await?
      .map_err(|_| FlowError::Closed)
  }
}

/// Maps a transport layer load sample into the bounded slowdown score range.
#[inline]
fn transport_load_score(load: u64, ceiling: u64) -> u32 {
  if load <= ceiling {
    return HEALTHY_SLOW_SCORE;
  }
  let over = (load - ceiling).min(ceiling);
  let span = u128::from(MAX_SLOW_SCORE - THROTTLE_SLOW_SCORE);
  // `over <= ceiling` bounds the addition to `span`, so it fits in `u32`.
  let add = (u128::from(over) * span / u128::from(ceiling)) as u32;
  THROTTLE_SLOW_SCORE + add
}
