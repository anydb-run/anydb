//! Per-core `!Send` monotonic hybrid logical clock with drift bounding and pacing backoff guard.

use core::cell::Cell;
#[cfg(feature = "std")]
use std::time::{SystemTime, UNIX_EPOCH};

use crate::{
  error::{HlcErr, HlcResult},
  ts::HlcTs,
};

/// Default maximum allowed physical drift between nodes in milliseconds.
pub const DEFAULT_MAX_DRIFT_MS: u64 = 500;

/// Default logical high-water threshold triggering 1 ms pacing backoff hints (`~93.75%` of `u32::MAX`).
pub const DEFAULT_LOGICAL_HIGH_WATER: u32 = 0xF000_0000;

/// Wall-clock source yielding Unix epoch milliseconds.
pub trait WallClock {
  /// Reads the current physical wall-clock time in milliseconds.
  fn now_ms(&self) -> u64;
}

/// System wall clock backed by `SystemTime::now`.
#[cfg(feature = "std")]
#[derive(Debug, Clone, Copy, Default)]
pub struct SysWallClock;

#[cfg(feature = "std")]
impl WallClock for SysWallClock {
  #[inline]
  fn now_ms(&self) -> u64 {
    if let Ok(d) = SystemTime::now().duration_since(UNIX_EPOCH) {
      d.as_millis().min(u128::from(u64::MAX)) as u64
    } else {
      0
    }
  }
}

/// Timestamp paired with a non-blocking pacing backoff hint when logical clock crosses high-water.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HlcStamp {
  /// Generated monotonic 80-bit HLC timestamp.
  pub ts: HlcTs,
  /// Suggested non-blocking reactor backoff in milliseconds (`0` normally, `1` above high-water).
  pub backoff_ms: u64,
}

#[cold]
#[inline(never)]
const fn drift_err(remote_ms: u64, local_ms: u64, max_drift_ms: u64) -> HlcErr {
  HlcErr::ClockDriftExceeded {
    remote_ms,
    local_ms,
    max_drift_ms,
  }
}

#[cold]
#[inline(never)]
const fn pacing_err(physical_ms: u64, logical: u32, limit: u32) -> HlcErr {
  HlcErr::LogicalPacingBackoff {
    physical_ms,
    logical,
    limit,
  }
}

/// Per-core `!Send` monotonic hybrid logical clock with drift bounding and pacing guard.
#[derive(Debug)]
pub struct HlcClock<C: WallClock> {
  clock: C,
  last: Cell<HlcTs>,
  max_drift_ms: u64,
  logical_high_water: u32,
  hard_logical_limit: u32,
}

#[cfg(feature = "std")]
impl HlcClock<SysWallClock> {
  /// Creates an HLC backed by the system wall clock.
  #[inline]
  pub fn system(max_drift_ms: u64) -> HlcResult<Self> {
    Self::new(SysWallClock, max_drift_ms)
  }
}

impl<C: WallClock> HlcClock<C> {
  /// Creates an HLC over `clock` rejecting remote timestamps drifting beyond `max_drift_ms`.
  #[inline]
  pub fn new(clock: C, max_drift_ms: u64) -> HlcResult<Self> {
    Self::with_pacing(clock, max_drift_ms, DEFAULT_LOGICAL_HIGH_WATER, u32::MAX)
  }

  /// Creates an HLC with explicit logical high-water pacing threshold and hard logical cap.
  #[inline]
  pub fn with_pacing(
    clock: C,
    max_drift_ms: u64,
    logical_high_water: u32,
    hard_logical_limit: u32,
  ) -> HlcResult<Self> {
    if max_drift_ms == 0 {
      return Err(HlcErr::InvalidMaxDrift);
    }
    if logical_high_water == 0 || logical_high_water > hard_logical_limit {
      return Err(HlcErr::InvalidPacingThreshold);
    }
    Ok(Self {
      clock,
      last: Cell::new(HlcTs::ZERO),
      max_drift_ms,
      logical_high_water,
      hard_logical_limit,
    })
  }

  /// Returns the last timestamp produced or observed by this clock.
  #[inline]
  pub fn last(&self) -> HlcTs {
    self.last.get()
  }

  /// Returns the configured maximum physical drift in milliseconds.
  #[inline]
  pub const fn max_drift_ms(&self) -> u64 {
    self.max_drift_ms
  }

  /// Returns the configured logical counter high-water pacing threshold.
  #[inline]
  pub const fn logical_high_water(&self) -> u32 {
    self.logical_high_water
  }

  /// Returns the configured hard logical counter limit.
  #[inline]
  pub const fn hard_logical_limit(&self) -> u32 {
    self.hard_logical_limit
  }

  /// Reports whether the latest logical counter has reached or exceeded `logical_high_water`.
  #[inline]
  pub fn is_high_water(&self) -> bool {
    self.last.get().logical >= self.logical_high_water
  }

  /// Returns `1` ms backoff hint when `is_high_water()` is true, or `0` otherwise.
  #[inline]
  pub fn pacing_delay_ms(&self) -> u64 {
    if self.is_high_water() { 1 } else { 0 }
  }

  /// Generates a new timestamp strictly greater than the previous local timestamp.
  #[inline]
  pub fn now(&self) -> HlcResult<HlcTs> {
    self.now_paced().map(|stamp| stamp.ts)
  }

  /// Generates a new timestamp along with a non-blocking pacing backoff hint.
  #[inline]
  pub fn now_paced(&self) -> HlcResult<HlcStamp> {
    let pt = self.clock.now_ms();
    let mut ts = self.last.get();
    let next = ts.tick(pt)?;
    if next.logical > self.hard_logical_limit {
      return Err(pacing_err(
        next.physical_ms,
        next.logical,
        self.hard_logical_limit,
      ));
    }
    self.last.set(next);
    Ok(HlcStamp {
      ts: next,
      backoff_ms: if next.logical >= self.logical_high_water {
        1
      } else {
        0
      },
    })
  }

  /// Merges `remote` with local state and wall clock, enforcing `max_drift_ms`.
  ///
  /// When rejected due to drift, physical/logical overflow, or hard pacing limit, local state
  /// is left unchanged.
  #[inline]
  pub fn observe(&self, remote: HlcTs) -> HlcResult<HlcTs> {
    self.observe_paced(remote).map(|stamp| stamp.ts)
  }

  /// Merges `remote` with local state and wall clock, returning timestamp and pacing hint.
  #[inline]
  pub fn observe_paced(&self, remote: HlcTs) -> HlcResult<HlcStamp> {
    let pt = self.clock.now_ms();
    if remote.physical_ms.saturating_sub(pt) > self.max_drift_ms {
      return Err(drift_err(remote.physical_ms, pt, self.max_drift_ms));
    }
    let mut ts = self.last.get();
    let next = ts.merge(remote, pt)?;
    if next.logical > self.hard_logical_limit {
      return Err(pacing_err(
        next.physical_ms,
        next.logical,
        self.hard_logical_limit,
      ));
    }
    self.last.set(next);
    Ok(HlcStamp {
      ts: next,
      backoff_ms: if next.logical >= self.logical_high_water {
        1
      } else {
        0
      },
    })
  }
}
