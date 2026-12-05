//! Adaptive concurrency window driven by TiKV `HealthFeedback`.
//!
//! The window owns a single-core [`Semaphore`] whose capacity is the congestion
//! window `cwnd`. Increasing or decreasing the window is one
//! [`Semaphore::update_limit`] call, so no second synchronization primitive and
//! no hand-rolled waiter list exists here.

use core::cell::Cell;
use std::time::Instant;

use anydb_base::TimeoutBudget;
use hio::sync::{AbortToken, Semaphore, SemaphorePermit};

use crate::{error::FlowError, stream::with_budget};

/// Slowest score still considered healthy.
const HEALTHY_SLOW_SCORE: u32 = 1;
/// Smallest TiKV score that triggers a throttle.
const THROTTLE_SLOW_SCORE: u32 = 2;
/// Highest score TiKV reports.
const MAX_SLOW_SCORE: u32 = 100;
/// Percentage of the window removed at the smallest throttling score.
const MIN_SHRINK_PCT: u32 = 50;
/// Percentage of the window removed at the highest score.
const MAX_SHRINK_PCT: u32 = 90;
/// Score used when only the measured RTT crosses its ceiling.
const RTT_SLOW_SCORE: u32 = 2;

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
    }
  }
}

impl Default for WindowCfg {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Health verdict of one store response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthSignal {
  /// The store is keeping up.
  Healthy,
  /// The store reported a TiKV `slow_score` above one.
  Throttled {
    /// Reported slowdown score; larger values shrink the window more.
    slow_score: u32,
  },
}

impl HealthSignal {
  /// Classifies a raw `HealthFeedback.slow_score`.
  #[inline]
  pub const fn from_slow_score(slow_score: u32) -> Self {
    if slow_score > HEALTHY_SLOW_SCORE {
      Self::Throttled { slow_score }
    } else {
      Self::Healthy
    }
  }
}

/// Congestion window and paging size for one store.
pub struct AdaptiveWindow {
  sem: Semaphore,
  cfg: WindowCfg,
  cwnd: Cell<u32>,
  paging_size: Cell<u32>,
  ssthresh: Cell<u32>,
  last_rtt_us: Cell<u64>,
  last_feedback_seq: Cell<u64>,
}

impl AdaptiveWindow {
  /// Creates a window whose semaphore starts at the configured initial size.
  pub fn new(cfg: WindowCfg) -> Self {
    // Normalize once so every later arithmetic step stays inside the bounds.
    let min_cwnd = cfg.min_cwnd.max(1);
    let max_cwnd = cfg.max_cwnd.max(min_cwnd);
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
    };
    Self {
      sem: Semaphore::new(init_cwnd as usize),
      cfg,
      cwnd: Cell::new(init_cwnd),
      paging_size: Cell::new(init_paging_size),
      ssthresh: Cell::new(max_cwnd),
      last_rtt_us: Cell::new(0),
      last_feedback_seq: Cell::new(0),
    }
  }

  /// Normalized policy applied by this window.
  #[inline]
  pub const fn cfg(&self) -> WindowCfg {
    self.cfg
  }

  /// Current congestion window.
  #[inline]
  pub fn cwnd(&self) -> u32 {
    self.cwnd.get()
  }

  /// Current page size in rows.
  #[inline]
  pub fn paging_size(&self) -> u32 {
    self.paging_size.get()
  }

  /// Window value below which the last throttle set the slow-start threshold.
  #[inline]
  pub fn ssthresh(&self) -> u32 {
    self.ssthresh.get()
  }

  /// Most recent round-trip time in microseconds.
  #[inline]
  pub fn last_rtt_us(&self) -> u64 {
    self.last_rtt_us.get()
  }

  /// Capacity of the underlying semaphore.
  #[inline]
  pub fn limit(&self) -> usize {
    self.sem.limit()
  }

  /// Permits available right now.
  #[inline]
  pub fn available_permit(&self) -> usize {
    self.sem.available_permit()
  }

  /// Applies one raw health sample without sequence de-duplication.
  ///
  /// Callers that can observe `HealthFeedback.feedback_seq_no` should prefer
  /// [`Self::record_feedback_seq`] so a cached snapshot returned on every RPC
  /// does not shrink the window repeatedly.
  pub fn record_feedback(&self, slow_score: u32, rtt_us: u64) {
    self.record_feedback_seq(0, slow_score, rtt_us);
  }

  /// Applies one health sample identified by its monotonic sequence number.
  ///
  /// A repeated or stale snapshot is ignored. The score maps to a bounded
  /// multiplicative decrease instead of a raw divisor, and a healthy sample
  /// doubles the window during slow start or grows it additively once
  /// `ssthresh` is reached.
  pub fn record_feedback_seq(&self, feedback_seq_no: u64, slow_score: u32, rtt_us: u64) {
    if feedback_seq_no != 0 {
      if feedback_seq_no <= self.last_feedback_seq.get() {
        return;
      }
      self.last_feedback_seq.set(feedback_seq_no);
    }
    self.last_rtt_us.set(rtt_us);
    let mut signal = HealthSignal::from_slow_score(slow_score);
    if self.cfg.rtt_ceiling_us != 0 && rtt_us > self.cfg.rtt_ceiling_us {
      let score = match signal {
        HealthSignal::Healthy => RTT_SLOW_SCORE,
        HealthSignal::Throttled { slow_score } => slow_score,
      };
      signal = HealthSignal::Throttled {
        slow_score: score.max(RTT_SLOW_SCORE),
      };
    }
    self.record(signal);
  }

  /// Applies an already-classified health sample.
  pub fn record(&self, signal: HealthSignal) {
    match signal {
      HealthSignal::Healthy => self.on_healthy(),
      HealthSignal::Throttled { slow_score } => self.on_throttled(slow_score),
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

  /// Multiplicative decrease bounded by the TiKV slowdown score.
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
