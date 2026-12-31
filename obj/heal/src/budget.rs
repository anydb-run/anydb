//! Shared per-pass byte/time budget, adaptive rate pacer, and foreground I/O pressure hooks.

use core::{cell::Cell, future::Future, time::Duration};
use std::rc::Rc;

use hio_exec::{now_ns as hio_now_ns, sleep, yield_now};
use hio_trait::Clock;

const NANOS_PER_SEC: u128 = 1_000_000_000;
const BPS_SCALE: u16 = 10_000;
const DEFAULT_MAX_BYTE_PER_PASS: u64 = 64 * 1024 * 1024;
const DEFAULT_MIN_THROTTLE_SCALE_BPS: u16 = 1_000;

/// Async sleep extension for [`hio_trait::Clock`] used by [`HealBudget`].
pub trait BudgetClock: Clock {
  /// Sleeps for `dur` (or completes immediately if zero).
  fn sleep(&self, dur: Duration) -> impl Future<Output = ()>;
}

/// Default [`BudgetClock`] backed by the active `hio` executor clock.
#[derive(Debug, Clone, Copy, Default)]
pub struct HioClock;

impl HioClock {
  /// Creates a new `hio` executor-backed clock.
  #[must_use]
  pub const fn new() -> Self {
    Self
  }
}

impl Clock for HioClock {
  #[inline]
  fn now_ns(&self) -> u64 {
    hio_now_ns()
  }
}

impl BudgetClock for HioClock {
  async fn sleep(&self, dur: Duration) {
    if !dur.is_zero() {
      sleep(dur).await;
    }
  }
}

/// Snapshot of foreground I/O load observed by background heal throttling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ForegroundLoad {
  /// Currently active or in-flight foreground I/O budget cost.
  pub inflight_cost: u64,
  /// Configured total I/O budget capacity (`0` disables utilization ratio scaling).
  pub max_cost: u64,
  /// Number of foreground requests currently queued behind the scheduler.
  pub queued_cnt: usize,
}

impl ForegroundLoad {
  /// Computes foreground pressure in basis points (`0` = idle, `10_000` = saturated).
  #[must_use]
  pub fn pressure_bps(&self) -> u16 {
    let load_bps = if self.max_cost > 0 {
      let scaled =
        (u128::from(self.inflight_cost) * u128::from(BPS_SCALE)) / u128::from(self.max_cost);
      u16::try_from(scaled.min(u128::from(BPS_SCALE))).unwrap_or(BPS_SCALE)
    } else {
      0
    };
    let queue_bps = if self.queued_cnt > 0 {
      let extra = u16::try_from(self.queued_cnt.min(5) * 1_000).unwrap_or(5_000);
      5_000_u16.saturating_add(extra).min(BPS_SCALE)
    } else {
      0
    };
    load_bps.max(queue_bps)
  }
}

/// `!Send` single-core cooperation hook allowing background healing to yield or throttle under foreground pressure.
pub trait IoPressureHook {
  /// Returns current foreground pressure in basis points (`0` = idle, `10_000` = saturated).
  fn pressure_bps(&self) -> u16;

  /// Cooperative admission hook invoked before pacing or issuing background I/O.
  fn wait_ready(&self) -> impl Future<Output = ()> {
    async {}
  }
}

impl<T: IoPressureHook + ?Sized> IoPressureHook for &T {
  fn pressure_bps(&self) -> u16 {
    (*self).pressure_bps()
  }

  fn wait_ready(&self) -> impl Future<Output = ()> {
    (*self).wait_ready()
  }
}

impl<T: IoPressureHook + ?Sized> IoPressureHook for Rc<T> {
  fn pressure_bps(&self) -> u16 {
    self.as_ref().pressure_bps()
  }

  fn wait_ready(&self) -> impl Future<Output = ()> {
    self.as_ref().wait_ready()
  }
}

/// No-op [`IoPressureHook`] reporting zero foreground contention.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopIoPressure;

impl IoPressureHook for NoopIoPressure {
  fn pressure_bps(&self) -> u16 {
    0
  }
}

#[derive(Debug, Clone, Copy, Default)]
struct SharedIoState {
  load: ForegroundLoad,
  override_bps: Option<u16>,
}

/// `!Send` shared foreground/background I/O pressure handle backed by `Rc<Cell<...>>`.
///
/// Foreground request paths increment or update load without locks or atomics, and background
/// healers scale down their pacing rate proportionally while yielding on contention.
#[derive(Debug, Clone)]
pub struct SharedIoBudget {
  state: Rc<Cell<SharedIoState>>,
}

impl SharedIoBudget {
  /// Creates a shared I/O pressure handle with total capacity `max_cost`.
  #[must_use]
  pub fn new(max_cost: u64) -> Self {
    Self {
      state: Rc::new(Cell::new(SharedIoState {
        load: ForegroundLoad {
          inflight_cost: 0,
          max_cost,
          queued_cnt: 0,
        },
        override_bps: None,
      })),
    }
  }

  fn update(&self, f: impl FnOnce(&mut SharedIoState)) {
    let mut cur = self.state.get();
    f(&mut cur);
    self.state.set(cur);
  }

  /// Configured total I/O capacity.
  #[must_use]
  pub fn max_cost(&self) -> u64 {
    self.state.get().load.max_cost
  }

  /// Current active foreground cost.
  #[must_use]
  pub fn foreground_cost(&self) -> u64 {
    self.state.get().load.inflight_cost
  }

  /// Adds `cost` to active foreground I/O budget consumption.
  pub fn add_foreground_cost(&self, cost: u64) {
    self.update(|s| s.load.inflight_cost = s.load.inflight_cost.saturating_add(cost));
  }

  /// Enters a scoped foreground I/O charge released automatically on drop.
  #[must_use]
  pub fn enter_foreground(&self, cost: u64) -> ForegroundIoGuard {
    self.add_foreground_cost(cost);
    ForegroundIoGuard {
      state: Rc::clone(&self.state),
      cost,
    }
  }
}

impl IoPressureHook for SharedIoBudget {
  fn pressure_bps(&self) -> u16 {
    let cur = self.state.get();
    cur
      .override_bps
      .unwrap_or_else(|| cur.load.pressure_bps())
      .min(BPS_SCALE)
  }

  async fn wait_ready(&self) {
    if self.pressure_bps() > 0 {
      yield_now().await;
    }
  }
}

/// RAII guard that releases foreground I/O cost from [`SharedIoBudget`] when dropped.
pub struct ForegroundIoGuard {
  state: Rc<Cell<SharedIoState>>,
  cost: u64,
}

impl Drop for ForegroundIoGuard {
  fn drop(&mut self) {
    let mut cur = self.state.get();
    cur.load.inflight_cost = cur.load.inflight_cost.saturating_sub(self.cost);
    self.state.set(cur);
  }
}

/// Reason a healing pass paused or stopped early.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetExhausted {
  /// Rebuilt (or combined) byte limit `max_byte_per_pass` was reached.
  ByteLimit,
  /// Verification scan byte limit `max_scan_byte_per_pass` was reached.
  ScanByteLimit,
  /// Wall/runtime pass duration limit `max_dur_per_pass` elapsed.
  TimeLimit,
  /// Maximum object count per pass `max_obj_per_pass` was reached.
  ObjLimit,
}

/// Configuration for a shared per-pass [`HealBudget`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HealBudgetCfg {
  /// Maximum reconstructed/rebuilt bytes allowed per pass (or total bytes if `count_scan_in_byte_budget`).
  pub max_byte_per_pass: u64,
  /// Optional hard cap on verification scan bytes read per pass.
  pub max_scan_byte_per_pass: Option<u64>,
  /// Optional elapsed duration limit per healing pass.
  pub max_dur_per_pass: Option<Duration>,
  /// Optional maximum completed objects per pass.
  pub max_obj_per_pass: Option<usize>,
  /// Optional steady-state byte/sec rate target for adaptive background pacing.
  pub rate_byte_per_sec: Option<u64>,
  /// Optional initial token-bucket burst allowance in bytes (`None` defaults to 1 second of `rate_byte_per_sec`).
  pub burst_byte: Option<u64>,
  /// Upper bound on any single pacing sleep interval.
  pub max_pace_wait: Duration,
  /// Minimum background rate scale floor in basis points (`0..=10_000`) under 100% foreground pressure.
  pub min_throttle_scale_bps: u16,
  /// When `true`, scan reads also consume `max_byte_per_pass` alongside rebuild writes.
  pub count_scan_in_byte_budget: bool,
  /// When `true`, background steps cooperatively yield while foreground pressure is non-zero.
  pub yield_on_pressure: bool,
}

impl Default for HealBudgetCfg {
  fn default() -> Self {
    Self {
      max_byte_per_pass: DEFAULT_MAX_BYTE_PER_PASS,
      max_scan_byte_per_pass: None,
      max_dur_per_pass: None,
      max_obj_per_pass: None,
      rate_byte_per_sec: None,
      burst_byte: None,
      max_pace_wait: Duration::from_secs(1),
      min_throttle_scale_bps: DEFAULT_MIN_THROTTLE_SCALE_BPS,
      count_scan_in_byte_budget: false,
      yield_on_pressure: true,
    }
  }
}

/// Point-in-time summary of a [`HealBudget`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HealBudgetSnapshot {
  /// Reconstructed/written bytes consumed in the active pass.
  pub rebuilt_byte: u64,
  /// Verification scan bytes consumed in the active pass.
  pub scanned_byte: u64,
  /// Remaining rebuild byte budget for the active pass.
  pub remaining_byte: u64,
  /// Remaining scan byte budget if capped.
  pub scan_remaining_byte: Option<u64>,
  /// Completed objects counted in the active pass.
  pub obj_cnt: usize,
  /// Elapsed time since the current pass started.
  pub elapsed: Duration,
  /// Remaining pass time budget if capped.
  pub remaining_time: Option<Duration>,
  /// Cumulative pacing sleep time waited in the active pass.
  pub pace_wait_total: Duration,
  /// Number of pacing sleeps performed in the active pass.
  pub pace_wait_cnt: u64,
  /// Most recently sampled foreground pressure in basis points.
  pub last_pressure_bps: u16,
  /// Current effective background byte/sec pace after foreground scaling.
  pub effective_rate_byte_per_sec: Option<u64>,
  /// Exhaustion reason if any limit has been reached.
  pub exhausted: Option<BudgetExhausted>,
}

/// Shared cross-object, cross-chunk per-pass byte/time budget and adaptive rate pacer.
#[derive(Debug)]
pub struct HealBudget<P = NoopIoPressure, C = HioClock> {
  cfg: HealBudgetCfg,
  pressure: P,
  clock: C,
  pass_start_ns: u64,
  last_refill_ns: u64,
  tokens_nano: i128,
  rebuilt_byte: u64,
  scanned_byte: u64,
  obj_cnt: usize,
  pace_wait_total: Duration,
  pace_wait_cnt: u64,
  last_pressure_bps: u16,
  exhausted: Option<BudgetExhausted>,
}

impl HealBudget<NoopIoPressure, HioClock> {
  /// Creates a per-pass budget using [`NoopIoPressure`] and [`HioClock`].
  #[must_use]
  pub fn new(cfg: HealBudgetCfg) -> Self {
    Self::with_pressure_and_clock(cfg, NoopIoPressure, HioClock::new())
  }
}

impl<P: IoPressureHook> HealBudget<P, HioClock> {
  /// Creates a per-pass budget wired to a foreground [`IoPressureHook`] and [`HioClock`].
  #[must_use]
  pub fn with_pressure(cfg: HealBudgetCfg, pressure: P) -> Self {
    Self::with_pressure_and_clock(cfg, pressure, HioClock::new())
  }
}

impl<P: IoPressureHook, C: BudgetClock> HealBudget<P, C> {
  /// Creates a per-pass budget with explicit pressure hook and monotonic clock.
  #[must_use]
  pub fn with_pressure_and_clock(cfg: HealBudgetCfg, pressure: P, clock: C) -> Self {
    let now_ns = clock.now_ns();
    let tokens_nano = initial_tokens_nano(&cfg);
    let last_pressure_bps = pressure.pressure_bps().min(BPS_SCALE);
    Self {
      cfg,
      pressure,
      clock,
      pass_start_ns: now_ns,
      last_refill_ns: now_ns,
      tokens_nano,
      rebuilt_byte: 0,
      scanned_byte: 0,
      obj_cnt: 0,
      pace_wait_total: Duration::ZERO,
      pace_wait_cnt: 0,
      last_pressure_bps,
      exhausted: None,
    }
  }

  /// Borrows the active budget configuration.
  #[must_use]
  pub fn cfg(&self) -> &HealBudgetCfg {
    &self.cfg
  }

  /// Configured maximum rebuild (or combined) bytes per pass.
  #[must_use]
  pub fn max_byte_per_pass(&self) -> u64 {
    self.cfg.max_byte_per_pass
  }

  /// Rebuilt bytes consumed so far in the current pass.
  #[must_use]
  pub fn rebuilt_byte(&self) -> u64 {
    self.rebuilt_byte
  }

  /// Completed object count recorded in the current pass.
  #[must_use]
  pub fn obj_cnt(&self) -> usize {
    self.obj_cnt
  }

  /// Resets all per-pass counters and starts a fresh pass window.
  pub fn reset_pass(&mut self) {
    let now_ns = self.clock.now_ns();
    self.pass_start_ns = now_ns;
    self.last_refill_ns = now_ns;
    self.tokens_nano = initial_tokens_nano(&self.cfg);
    self.rebuilt_byte = 0;
    self.scanned_byte = 0;
    self.obj_cnt = 0;
    self.pace_wait_total = Duration::ZERO;
    self.pace_wait_cnt = 0;
    self.last_pressure_bps = self.pressure.pressure_bps().min(BPS_SCALE);
    self.exhausted = None;
  }

  /// Remaining rebuild byte allowance in the current pass.
  #[must_use]
  pub fn remaining_rebuild_byte(&self) -> u64 {
    let used = if self.cfg.count_scan_in_byte_budget {
      self.rebuilt_byte.saturating_add(self.scanned_byte)
    } else {
      self.rebuilt_byte
    };
    self.cfg.max_byte_per_pass.saturating_sub(used)
  }

  /// Remaining scan byte allowance if scan bytes are bounded.
  #[must_use]
  pub fn remaining_scan_byte(&self) -> Option<u64> {
    let explicit = self
      .cfg
      .max_scan_byte_per_pass
      .map(|lim| lim.saturating_sub(self.scanned_byte));
    if self.cfg.count_scan_in_byte_budget {
      let shared = self.remaining_rebuild_byte();
      Some(explicit.map_or(shared, |v| v.min(shared)))
    } else {
      explicit
    }
  }

  /// Remaining object count allowance if `max_obj_per_pass` is configured.
  #[must_use]
  pub fn remaining_obj(&self) -> Option<usize> {
    self
      .cfg
      .max_obj_per_pass
      .map(|l| l.saturating_sub(self.obj_cnt))
  }

  /// Elapsed duration since the current pass began.
  #[must_use]
  pub fn elapsed(&self) -> Duration {
    self.elapsed_at(self.clock.now_ns())
  }

  fn elapsed_at(&self, now_ns: u64) -> Duration {
    Duration::from_nanos(now_ns.saturating_sub(self.pass_start_ns))
  }

  /// Remaining duration before `max_dur_per_pass` expires, if configured.
  #[must_use]
  pub fn remaining_time(&self) -> Option<Duration> {
    self
      .cfg
      .max_dur_per_pass
      .map(|l| l.saturating_sub(self.elapsed()))
  }

  /// Current effective background pace in bytes/sec after applying foreground pressure scaling.
  #[must_use]
  pub fn effective_rate_byte_per_sec(&self) -> Option<u64> {
    self.current_effective_rate(self.pressure.pressure_bps().min(BPS_SCALE))
  }

  fn current_effective_rate(&self, pressure_bps: u16) -> Option<u64> {
    let base = self.cfg.rate_byte_per_sec?;
    if base == 0 {
      return Some(0);
    }
    let floor = self.cfg.min_throttle_scale_bps.min(BPS_SCALE);
    let scale_bps = BPS_SCALE.saturating_sub(pressure_bps).max(floor);
    if scale_bps == 0 {
      return Some(0);
    }
    let scaled = (u128::from(base) * u128::from(scale_bps)) / u128::from(BPS_SCALE);
    Some(u64::try_from(scaled).unwrap_or(u64::MAX).max(1))
  }

  fn refill_tokens_at(&mut self, now_ns: u64, rate: u64) {
    let elapsed_ns = now_ns.saturating_sub(self.last_refill_ns);
    self.last_refill_ns = now_ns;
    let Some(base_rate) = self.cfg.rate_byte_per_sec else {
      return;
    };
    let cap_bytes = self.cfg.burst_byte.unwrap_or(base_rate);
    let cap_nano = i128::from(cap_bytes).saturating_mul(NANOS_PER_SEC as i128);
    if rate > 0 && elapsed_ns > 0 {
      let refill = i128::from(elapsed_ns).saturating_mul(i128::from(rate));
      self.tokens_nano = self.tokens_nano.saturating_add(refill).min(cap_nano);
    }
  }

  /// Evaluates pass limits applicable to the rebuild phase (ignoring scan-only limits).
  #[must_use]
  pub fn check_rebuild_exhausted(&self) -> Option<BudgetExhausted> {
    if self.cfg.max_obj_per_pass.is_some_and(|l| self.obj_cnt >= l) {
      return Some(BudgetExhausted::ObjLimit);
    }
    if self
      .cfg
      .max_dur_per_pass
      .is_some_and(|l| self.elapsed() >= l)
    {
      return Some(BudgetExhausted::TimeLimit);
    }
    (self.remaining_rebuild_byte() == 0).then_some(BudgetExhausted::ByteLimit)
  }

  /// Evaluates all pass budgets and caches the first exhaustion condition encountered.
  pub fn check_exhausted(&mut self) -> Option<BudgetExhausted> {
    if self.exhausted.is_some() {
      return self.exhausted;
    }
    let reason = self.check_rebuild_exhausted().or_else(|| {
      (self.remaining_scan_byte() == Some(0)).then_some(BudgetExhausted::ScanByteLimit)
    });
    self.exhausted = reason;
    reason
  }

  /// Returns `true` once any pass limit has been reached.
  pub fn is_exhausted(&mut self) -> bool {
    self.check_exhausted().is_some()
  }

  /// Returns `true` when scan bytes or pass duration/object limits are exhausted.
  pub fn is_scan_exhausted(&mut self) -> bool {
    if matches!(
      self.check_exhausted(),
      Some(BudgetExhausted::ScanByteLimit | BudgetExhausted::TimeLimit | BudgetExhausted::ObjLimit)
    ) {
      return true;
    }
    self.cfg.count_scan_in_byte_budget && self.remaining_rebuild_byte() == 0
  }

  /// Returns the cached or newly detected exhaustion reason, if any.
  pub fn exhausted_reason(&mut self) -> Option<BudgetExhausted> {
    self.check_exhausted()
  }

  /// Charges `bytes` against the rebuild byte budget.
  pub fn consume_rebuild(&mut self, bytes: u64) {
    self.rebuilt_byte = self.rebuilt_byte.saturating_add(bytes);
    if self.remaining_rebuild_byte() == 0 && self.exhausted.is_none() {
      self.exhausted = Some(BudgetExhausted::ByteLimit);
    }
  }

  /// Charges `bytes` against the scan byte budget (and shared pass budget if configured).
  pub fn consume_scan(&mut self, bytes: u64) {
    self.scanned_byte = self.scanned_byte.saturating_add(bytes);
    if self.exhausted.is_none() {
      if self.remaining_rebuild_byte() == 0 {
        self.exhausted = Some(BudgetExhausted::ByteLimit);
      } else if self.remaining_scan_byte() == Some(0) {
        self.exhausted = Some(BudgetExhausted::ScanByteLimit);
      }
    }
  }

  /// Increments the completed object count for the current pass.
  pub fn record_obj_done(&mut self) {
    self.obj_cnt = self.obj_cnt.saturating_add(1);
    if self.exhausted.is_none() && self.cfg.max_obj_per_pass.is_some_and(|l| self.obj_cnt >= l) {
      self.exhausted = Some(BudgetExhausted::ObjLimit);
    }
  }

  /// Estimates the maximum bytes that can be paced within the remaining pass duration.
  #[must_use]
  pub fn max_byte_fitting_time(&self) -> Option<u64> {
    let limit = self.cfg.max_dur_per_pass?;
    let rate = self.effective_rate_byte_per_sec()?;
    if rate == 0 {
      return Some(0);
    }
    let rem_ns = limit.saturating_sub(self.elapsed()).as_nanos();
    let avail_nano = u128::try_from(self.tokens_nano.max(0)).unwrap_or(0)
      + rem_ns.saturating_mul(u128::from(rate));
    Some(u64::try_from(avail_nano / NANOS_PER_SEC).unwrap_or(u64::MAX))
  }

  /// Returns `true` if pacing `bytes` at the current effective rate would exceed `max_dur_per_pass`.
  #[must_use]
  pub fn would_exceed_time_for(&self, bytes: u64) -> bool {
    let (Some(limit), Some(rate)) = (
      self.cfg.max_dur_per_pass,
      self.effective_rate_byte_per_sec(),
    ) else {
      return false;
    };
    let rem_ns = limit.saturating_sub(self.elapsed()).as_nanos();
    if rem_ns == 0 || rate == 0 {
      return bytes > 0;
    }
    let need_nano = i128::from(bytes) * (NANOS_PER_SEC as i128);
    if self.tokens_nano >= need_nano {
      return false;
    }
    let deficit_nano = u128::try_from(need_nano - self.tokens_nano).unwrap_or(u128::MAX);
    deficit_nano.div_ceil(u128::from(rate)) > rem_ns
  }

  fn charge_pace_inner(&mut self, bytes: u64) -> (Duration, u64) {
    let now_ns = self.clock.now_ns();
    let pressure_bps = self.pressure.pressure_bps().min(BPS_SCALE);
    self.last_pressure_bps = pressure_bps;

    let Some(base_rate) = self.cfg.rate_byte_per_sec else {
      return (Duration::ZERO, 0);
    };
    let rate = self.current_effective_rate(pressure_bps).unwrap_or(0);
    self.refill_tokens_at(now_ns, rate);

    if rate == 0 {
      if bytes == 0 {
        return (Duration::ZERO, 0);
      }
      let max_wait = self.cfg.max_pace_wait;
      let clamped = self.cfg.max_dur_per_pass.map_or(max_wait, |lim| {
        max_wait.min(lim.saturating_sub(self.elapsed_at(now_ns)))
      });
      return (clamped, 0);
    }

    let cap_nano =
      i128::from(self.cfg.burst_byte.unwrap_or(base_rate)).saturating_mul(NANOS_PER_SEC as i128);
    let spend = i128::from(bytes).saturating_mul(NANOS_PER_SEC as i128);
    self.tokens_nano = self.tokens_nano.saturating_sub(spend);

    if self.tokens_nano >= 0 {
      return (Duration::ZERO, rate);
    }

    let deficit_nano = u128::try_from(-self.tokens_nano).unwrap_or(u128::MAX);
    let raw_wait_ns = deficit_nano.div_ceil(u128::from(rate));
    let max_wait_ns = self.cfg.max_pace_wait.as_nanos();
    let mut wait_ns = raw_wait_ns.min(max_wait_ns);
    let max_debt_nano = cap_nano.saturating_add(
      i128::from(rate).saturating_mul(i128::try_from(max_wait_ns).unwrap_or(i128::MAX)),
    );
    self.tokens_nano = self.tokens_nano.max(-max_debt_nano);

    if let Some(limit) = self.cfg.max_dur_per_pass {
      let rem_ns = limit.saturating_sub(self.elapsed_at(now_ns)).as_nanos();
      wait_ns = wait_ns.min(rem_ns);
    }

    (
      Duration::from_nanos(u64::try_from(wait_ns).unwrap_or(u64::MAX)),
      rate,
    )
  }

  /// Cooperatively yields under foreground pressure and awaits any token-bucket pacing delay.
  pub async fn pace_io(&mut self, bytes: u64) -> Duration {
    self.pressure.wait_ready().await;
    if self.cfg.yield_on_pressure && self.pressure.pressure_bps() > 0 {
      yield_now().await;
    }
    let (wait, rate) = self.charge_pace_inner(bytes);
    if !wait.is_zero() {
      self.clock.sleep(wait).await;
      let after_ns = self.clock.now_ns();
      self.refill_tokens_at(after_ns, rate);
      self.pace_wait_total = self.pace_wait_total.saturating_add(wait);
      self.pace_wait_cnt = self.pace_wait_cnt.saturating_add(1);
    }
    if self.exhausted.is_none()
      && self
        .cfg
        .max_dur_per_pass
        .is_some_and(|l| self.elapsed() >= l)
    {
      self.exhausted = Some(BudgetExhausted::TimeLimit);
    }
    wait
  }

  /// Paces a larger completed transfer in `step_byte` increments so `max_pace_wait` and `max_dur_per_pass` stay accurate.
  pub async fn pace_io_chunked(&mut self, mut bytes: u64, step_byte: u64) -> Duration {
    if bytes == 0 || self.cfg.rate_byte_per_sec.is_none() {
      return self.pace_io(bytes).await;
    }
    let step = step_byte.max(1);
    let mut total_wait = Duration::ZERO;
    while bytes > 0 {
      let take = bytes.min(step);
      total_wait = total_wait.saturating_add(self.pace_io(take).await);
      bytes -= take;
      if self
        .cfg
        .max_dur_per_pass
        .is_some_and(|l| self.elapsed() >= l)
      {
        break;
      }
    }
    total_wait
  }

  /// Returns a complete point-in-time snapshot of pass consumption and pacing status.
  #[must_use]
  pub fn snapshot(&mut self) -> HealBudgetSnapshot {
    let exhausted = self.check_exhausted();
    let elapsed = self.elapsed();
    let remaining_time = self.cfg.max_dur_per_pass.map(|l| l.saturating_sub(elapsed));
    HealBudgetSnapshot {
      rebuilt_byte: self.rebuilt_byte,
      scanned_byte: self.scanned_byte,
      remaining_byte: self.remaining_rebuild_byte(),
      scan_remaining_byte: self.remaining_scan_byte(),
      obj_cnt: self.obj_cnt,
      elapsed,
      remaining_time,
      pace_wait_total: self.pace_wait_total,
      pace_wait_cnt: self.pace_wait_cnt,
      last_pressure_bps: self.pressure.pressure_bps().min(BPS_SCALE),
      effective_rate_byte_per_sec: self.effective_rate_byte_per_sec(),
      exhausted,
    }
  }
}

fn initial_tokens_nano(cfg: &HealBudgetCfg) -> i128 {
  let Some(rate) = cfg.rate_byte_per_sec else {
    return 0;
  };
  let burst = cfg.burst_byte.unwrap_or(rate);
  i128::from(burst).saturating_mul(NANOS_PER_SEC as i128)
}
