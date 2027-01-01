//! Per-drive latency window, slow-response tracking, and consecutive-fault circuit breaker.

use std::time::{Duration, Instant};

const ADAPTIVE_WINDOW_LEN: usize = 64;
const MIN_ADAPTIVE_SAMPLES: usize = 8;

/// Bounded per-drive latency tracker computing a P95-derived adaptive delay.
#[derive(Debug, Clone)]
pub(crate) struct AdaptiveHedgeWindow {
  samples_ns: [u64; ADAPTIVE_WINDOW_LEN],
  cursor: usize,
  len: usize,
}

impl Default for AdaptiveHedgeWindow {
  fn default() -> Self {
    Self::new()
  }
}

impl AdaptiveHedgeWindow {
  pub(crate) const fn new() -> Self {
    Self {
      samples_ns: [0; ADAPTIVE_WINDOW_LEN],
      cursor: 0,
      len: 0,
    }
  }

  pub(crate) fn record_ok(&mut self, elapsed: Duration) {
    let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
    self.samples_ns[self.cursor] = ns;
    self.cursor = (self.cursor + 1) % ADAPTIVE_WINDOW_LEN;
    if self.len < ADAPTIVE_WINDOW_LEN {
      self.len += 1;
    }
  }

  pub(crate) fn p95_ns(&self) -> Option<u64> {
    if self.len < MIN_ADAPTIVE_SAMPLES {
      return None;
    }
    let mut scratch = self.samples_ns;
    let valid = &mut scratch[..self.len];
    let idx = (valid.len() * 95) / 100;
    let pos = idx.min(valid.len() - 1);
    let (_, val, _) = valid.select_nth_unstable(pos);
    Some(*val)
  }
}

/// Health state tracked per drive endpoint inside an erasure set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DriveHealth {
  /// Drive responds promptly with no recent faults.
  #[default]
  Healthy,
  /// Drive experienced transient faults or slow responses below trip threshold.
  Degraded,
  /// Drive is circuit-broken and skipped until cooldown elapses.
  CircuitOpen,
}

/// Default per-drive latency threshold above which a completed or hedged I/O counts as slow.
pub(crate) const DEFAULT_SLOW_THRESHOLD: Duration = Duration::from_millis(25);

/// Tuning knobs for per-drive health evaluation and circuit breaking.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HealthCfg {
  /// Latency at or above this threshold counts as a slow response.
  pub slow_threshold: Duration,
  /// Consecutive slow responses or faults before entering [`DriveHealth::Degraded`].
  pub degraded_threshold: u32,
  /// Consecutive slow responses or faults before opening the circuit.
  pub trip_threshold: u32,
  /// Minimum interval before retrying a circuit-broken drive.
  pub cooldown: Duration,
}

impl Default for HealthCfg {
  fn default() -> Self {
    Self {
      slow_threshold: DEFAULT_SLOW_THRESHOLD,
      degraded_threshold: 3,
      trip_threshold: 6,
      cooldown: Duration::from_secs(5),
    }
  }
}

/// Mutable health counters stored per drive (single-core `!Send`).
#[derive(Debug, Clone, Default)]
pub(crate) struct DriveHealthTracker {
  health: DriveHealth,
  corrupt: bool,
  consecutive_faults: u32,
  consecutive_slow: u32,
  opened_at: Option<Instant>,
  skipped_cnt: u64,
  latency_window: AdaptiveHedgeWindow,
}

impl DriveHealthTracker {
  /// Current health classification of the drive.
  #[inline]
  pub(crate) const fn health(&self) -> DriveHealth {
    self.health
  }

  /// Returns `true` when the drive was degraded by proven silent data corruption.
  #[inline]
  pub(crate) const fn is_corrupt_degraded(&self) -> bool {
    matches!(self.health, DriveHealth::Degraded) && self.corrupt
  }

  /// Total number of I/O attempts skipped while the circuit was open.
  #[inline]
  pub(crate) const fn skipped_cnt(&self) -> u64 {
    self.skipped_cnt
  }

  /// Returns the bounded P95 latency in nanoseconds once enough samples are recorded.
  #[inline]
  pub(crate) fn p95_ns(&self) -> Option<u64> {
    self.latency_window.p95_ns()
  }

  /// Returns `true` while the circuit breaker is open and cooldown has not elapsed yet.
  pub(crate) fn is_circuit_open(&self, now: Instant, cfg: &HealthCfg) -> bool {
    self.health == DriveHealth::CircuitOpen
      && self
        .opened_at
        .is_some_and(|opened| now.saturating_duration_since(opened) < cfg.cooldown)
  }

  /// Returns `true` when the drive should be bypassed right now.
  ///
  /// When cooldown expires the drive transitions back to [`DriveHealth::Degraded`]
  /// for a single probe attempt.
  pub(crate) fn should_skip(&mut self, now: Instant, cfg: &HealthCfg) -> bool {
    if self.health != DriveHealth::CircuitOpen {
      return false;
    }
    if self.is_circuit_open(now, cfg) {
      self.skipped_cnt = self.skipped_cnt.saturating_add(1);
      return true;
    }
    // Cooldown elapsed: allow a half-open probe with clean fault counters.
    self.health = DriveHealth::Degraded;
    self.corrupt = false;
    self.consecutive_faults = 0;
    self.consecutive_slow = 0;
    self.opened_at = None;
    false
  }

  /// Records a completed I/O with its elapsed duration and returns `true` when health recovers to `Healthy`.
  pub(crate) fn record_ok(&mut self, elapsed: Duration, now: Instant, cfg: &HealthCfg) -> bool {
    self.latency_window.record_ok(elapsed);
    if elapsed >= cfg.slow_threshold {
      self.consecutive_slow = self.consecutive_slow.saturating_add(1);
      let pressure = self.consecutive_slow.max(self.consecutive_faults);
      self.update_state(pressure, now, cfg);
      false
    } else {
      let recovered = self.health != DriveHealth::Healthy;
      self.corrupt = false;
      self.consecutive_faults = 0;
      self.consecutive_slow = 0;
      self.health = DriveHealth::Healthy;
      self.opened_at = None;
      recovered
    }
  }

  /// Forces the drive into [`DriveHealth::CircuitOpen`] starting at `now`.
  pub(crate) fn mark_circuit_open(&mut self, now: Instant) {
    self.health = DriveHealth::CircuitOpen;
    self.opened_at = Some(now);
  }

  /// Records a failed I/O attempt.
  pub(crate) fn record_err(&mut self, now: Instant, cfg: &HealthCfg) {
    self.consecutive_faults = self.consecutive_faults.saturating_add(1);
    let pressure = self.consecutive_faults.max(self.consecutive_slow);
    self.update_state(pressure, now, cfg);
  }

  /// Records proven silent data corruption, moving `Healthy` drives directly to `Degraded`.
  pub(crate) fn record_corrupt(&mut self, now: Instant, cfg: &HealthCfg) {
    let min_degraded = cfg.degraded_threshold.max(1);
    self.corrupt = true;
    self.consecutive_faults = self.consecutive_faults.saturating_add(1).max(min_degraded);
    let pressure = self.consecutive_faults.max(self.consecutive_slow);
    self.update_state(pressure, now, cfg);
  }

  /// Records a slow or hedged-out I/O attempt.
  pub(crate) fn record_slow(&mut self, now: Instant, cfg: &HealthCfg) {
    self.consecutive_slow = self.consecutive_slow.saturating_add(1);
    let pressure = self.consecutive_slow.max(self.consecutive_faults);
    self.update_state(pressure, now, cfg);
  }

  fn update_state(&mut self, pressure: u32, now: Instant, cfg: &HealthCfg) {
    if pressure >= cfg.trip_threshold.max(1) {
      self.health = DriveHealth::CircuitOpen;
      self.opened_at = Some(now);
    } else if pressure >= cfg.degraded_threshold.max(1) {
      self.health = DriveHealth::Degraded;
    }
  }
}
