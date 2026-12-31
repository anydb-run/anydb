//! Per-drive slow-response and consecutive-fault circuit breaker.

use std::time::{Duration, Instant};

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
  consecutive_faults: u32,
  consecutive_slow: u32,
  opened_at: Option<Instant>,
  skipped_cnt: u64,
}

impl DriveHealthTracker {
  /// Current health classification of the drive.
  #[inline]
  pub(crate) const fn health(&self) -> DriveHealth {
    self.health
  }

  /// Total number of I/O attempts skipped while the circuit was open.
  #[inline]
  pub(crate) const fn skipped_cnt(&self) -> u64 {
    self.skipped_cnt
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
    self.consecutive_faults = 0;
    self.consecutive_slow = 0;
    self.opened_at = None;
    false
  }

  /// Records a completed I/O with its elapsed duration and returns `true` when health recovers to `Healthy`.
  pub(crate) fn record_ok(&mut self, elapsed: Duration, now: Instant, cfg: &HealthCfg) -> bool {
    if elapsed >= cfg.slow_threshold {
      self.consecutive_slow = self.consecutive_slow.saturating_add(1);
      let pressure = self.consecutive_slow.max(self.consecutive_faults);
      self.update_state(pressure, now, cfg);
      false
    } else {
      let recovered = self.health != DriveHealth::Healthy;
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
