//! Per-drive latency window, four-state health machine, read cost tiering, and circuit breaker.

use core::cell::Cell;
use std::time::{Duration, Instant};

use anydb_spi_obj::ObjErr;

const ADAPTIVE_WINDOW_LEN: usize = 64;
const MIN_ADAPTIVE_SAMPLES: usize = 8;
/// Consecutive fast probes required to graduate from [`DriveHealth::Returning`] to `Healthy`.
pub(crate) const DEFAULT_RETURNING_SUCCESS_THRESHOLD: u32 = 3;
const OFFLINE_SHORT_MAX: Duration = Duration::from_secs(30);
const OFFLINE_LONG_MIN: Duration = Duration::from_secs(600);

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
  Suspect,
  /// Drive is circuit-broken and skipped until cooldown elapses.
  CircuitOpen,
  /// Drive exited circuit-open cooldown and must pass consecutive fast probes before recovery.
  Returning,
}

/// Classification of how long a drive remained circuit-broken before recovery probing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DriveRecoveryClass {
  /// Transient outage window; targeted repair suffices.
  Short,
  /// Extended offline duration; warrants targeted recovery sweep.
  Medium,
  /// Prolonged outage; warrants priority full recovery sweep.
  Long,
}

/// Static locality-derived read cost tier used to break ties among healthy shard candidates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ShardReadCost {
  /// Backing drive is mounted locally inside this storage node.
  Local,
  /// Backing drive sits on the same physical host / rack domain.
  SameNode,
  /// Backing drive requires remote / cross-domain network traversal.
  Remote,
  /// Read locality cost has not been explicitly classified yet.
  #[default]
  Unknown,
}

impl ShardReadCost {
  /// Ascending preference rank (lower rank means cheaper read).
  #[inline]
  #[must_use]
  pub const fn rank(self) -> u8 {
    match self {
      Self::Local => 0,
      Self::SameNode => 1,
      Self::Unknown => 2,
      Self::Remote => 3,
    }
  }
}

/// Sticky per-read corruption/missing accumulator (`!Send` `Cell<u8>`, zero atomics).
///
/// Ensures a fast healthy reconstruction never votes away minority shard corruption or missingness.
#[derive(Debug, Default)]
pub(crate) struct ShardReadRepair {
  flags: Cell<u8>,
}

impl ShardReadRepair {
  const CORRUPT: u8 = 1;
  const MISSING: u8 = 2;

  #[inline]
  pub(crate) fn observe_err(&self, err: &ObjErr) {
    let bit = match err {
      ObjErr::Corrupt { .. } => Self::CORRUPT,
      ObjErr::NotFound => Self::MISSING,
      _ => 0,
    };
    if bit != 0 {
      self.flags.set(self.flags.get() | bit);
    }
  }

  #[inline]
  pub(crate) fn needed(&self, allow_missing: bool) -> bool {
    let mask = if allow_missing {
      Self::CORRUPT | Self::MISSING
    } else {
      Self::CORRUPT
    };
    (self.flags.get() & mask) != 0
  }
}

const fn classify_offline_duration(duration: Duration) -> DriveRecoveryClass {
  if duration.as_nanos() <= OFFLINE_SHORT_MAX.as_nanos() {
    DriveRecoveryClass::Short
  } else if duration.as_nanos() >= OFFLINE_LONG_MIN.as_nanos() {
    DriveRecoveryClass::Long
  } else {
    DriveRecoveryClass::Medium
  }
}

/// Default per-drive latency threshold above which a completed or hedged I/O counts as slow.
pub(crate) const DEFAULT_SLOW_THRESHOLD: Duration = Duration::from_millis(25);

/// Tuning knobs for per-drive health evaluation and circuit breaking.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HealthCfg {
  /// Latency at or above this threshold counts as a slow response.
  pub slow_threshold: Duration,
  /// Consecutive slow responses or faults before entering [`DriveHealth::Suspect`].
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
  returning_ok_streak: u32,
  opened_at: Option<Instant>,
  offline_since: Option<Instant>,
  last_recovery_class: Option<DriveRecoveryClass>,
  skipped_cnt: u64,
  latency_window: AdaptiveHedgeWindow,
}

impl DriveHealthTracker {
  /// Current health classification of the drive.
  #[inline]
  pub(crate) const fn health(&self) -> DriveHealth {
    self.health
  }

  /// Returns `true` when the drive was marked suspect due to proven silent data corruption.
  #[inline]
  pub(crate) const fn is_corrupt_suspect(&self) -> bool {
    matches!(self.health, DriveHealth::Suspect) && self.corrupt
  }

  /// Number of consecutive fast probes succeeded since entering [`DriveHealth::Returning`].
  #[inline]
  pub(crate) const fn returning_ok_streak(&self) -> u32 {
    self.returning_ok_streak
  }

  /// Recovery duration classification recorded when leaving [`DriveHealth::CircuitOpen`].
  #[inline]
  pub(crate) const fn last_recovery_class(&self) -> Option<DriveRecoveryClass> {
    self.last_recovery_class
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
  /// When cooldown expires the drive transitions to [`DriveHealth::Returning`]
  /// for gated recovery probing.
  pub(crate) fn should_skip(&mut self, now: Instant, cfg: &HealthCfg) -> bool {
    if self.health != DriveHealth::CircuitOpen {
      return false;
    }
    if self.is_circuit_open(now, cfg) {
      self.skipped_cnt = self.skipped_cnt.saturating_add(1);
      return true;
    }
    let dur = self
      .offline_since
      .map_or(Duration::ZERO, |since| now.saturating_duration_since(since));
    self.last_recovery_class = Some(classify_offline_duration(dur));
    self.health = DriveHealth::Returning;
    self.corrupt = false;
    self.consecutive_faults = 0;
    self.consecutive_slow = 0;
    self.returning_ok_streak = 0;
    self.opened_at = None;
    false
  }

  /// Records a completed I/O with its elapsed duration and returns `true` when health reaches `Healthy`.
  pub(crate) fn record_ok(&mut self, elapsed: Duration, now: Instant, cfg: &HealthCfg) -> bool {
    self.latency_window.record_ok(elapsed);
    if elapsed >= cfg.slow_threshold {
      self.consecutive_slow = self.consecutive_slow.saturating_add(1);
      self.returning_ok_streak = 0;
      let pressure = self.consecutive_slow.max(self.consecutive_faults);
      self.update_state(pressure, now, cfg);
      return false;
    }
    self.corrupt = false;
    self.consecutive_faults = 0;
    self.consecutive_slow = 0;
    self.opened_at = None;
    match self.health {
      DriveHealth::Healthy => false,
      DriveHealth::Suspect => {
        self.returning_ok_streak = 0;
        self.offline_since = None;
        self.health = DriveHealth::Healthy;
        true
      }
      DriveHealth::CircuitOpen => {
        let dur = self
          .offline_since
          .map_or(Duration::ZERO, |since| now.saturating_duration_since(since));
        self.last_recovery_class = Some(classify_offline_duration(dur));
        if DEFAULT_RETURNING_SUCCESS_THRESHOLD <= 1 {
          self.returning_ok_streak = 0;
          self.offline_since = None;
          self.health = DriveHealth::Healthy;
          true
        } else {
          self.health = DriveHealth::Returning;
          self.returning_ok_streak = 1;
          false
        }
      }
      DriveHealth::Returning => {
        self.returning_ok_streak = self.returning_ok_streak.saturating_add(1);
        if self.returning_ok_streak >= DEFAULT_RETURNING_SUCCESS_THRESHOLD {
          self.returning_ok_streak = 0;
          self.offline_since = None;
          self.health = DriveHealth::Healthy;
          true
        } else {
          false
        }
      }
    }
  }

  /// Forces the drive into [`DriveHealth::CircuitOpen`] starting at `now`.
  pub(crate) fn mark_circuit_open(&mut self, now: Instant) {
    if self.health != DriveHealth::CircuitOpen {
      self.offline_since.get_or_insert(now);
    }
    self.health = DriveHealth::CircuitOpen;
    self.opened_at = Some(now);
    self.returning_ok_streak = 0;
  }

  /// Records a failed I/O attempt.
  pub(crate) fn record_err(&mut self, now: Instant, cfg: &HealthCfg) {
    self.consecutive_faults = self.consecutive_faults.saturating_add(1);
    self.returning_ok_streak = 0;
    let pressure = self.consecutive_faults.max(self.consecutive_slow);
    self.update_state(pressure, now, cfg);
  }

  /// Records proven silent data corruption, moving drives at least to [`DriveHealth::Suspect`].
  pub(crate) fn record_corrupt(&mut self, now: Instant, cfg: &HealthCfg) {
    let min_suspect = cfg.degraded_threshold.max(1);
    self.corrupt = true;
    self.returning_ok_streak = 0;
    self.consecutive_faults = self.consecutive_faults.saturating_add(1).max(min_suspect);
    let pressure = self.consecutive_faults.max(self.consecutive_slow);
    self.update_state(pressure, now, cfg);
  }

  /// Records a slow or hedged-out I/O attempt.
  pub(crate) fn record_slow(&mut self, now: Instant, cfg: &HealthCfg) {
    self.consecutive_slow = self.consecutive_slow.saturating_add(1);
    self.returning_ok_streak = 0;
    let pressure = self.consecutive_slow.max(self.consecutive_faults);
    self.update_state(pressure, now, cfg);
  }

  fn update_state(&mut self, pressure: u32, now: Instant, cfg: &HealthCfg) {
    if pressure >= cfg.trip_threshold.max(1) {
      self.mark_circuit_open(now);
    } else if pressure >= cfg.degraded_threshold.max(1) || self.health == DriveHealth::Returning {
      self.health = DriveHealth::Suspect;
    }
  }
}
