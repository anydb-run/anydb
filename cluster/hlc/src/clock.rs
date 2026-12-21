//! Per-core `!Send` monotonic hybrid logical clock.

use core::cell::Cell;
use std::time::{SystemTime, UNIX_EPOCH};

use anydb_kv_spi::HlcTs;

use crate::error::{HlcErr, HlcResult};

/// Default maximum allowed physical drift between nodes in milliseconds.
pub const DEFAULT_MAX_DRIFT_MS: u64 = 500;

/// Wall-clock source yielding Unix epoch milliseconds.
pub trait WallClock {
  /// Reads the current physical wall-clock time in milliseconds.
  fn now_ms(&self) -> u64;
}

/// System wall clock backed by `SystemTime::now`.
#[derive(Debug, Clone, Copy, Default)]
pub struct SysWallClock;

impl WallClock for SysWallClock {
  #[inline]
  fn now_ms(&self) -> u64 {
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
  }
}

/// Deterministic wall clock for unit and simulation tests.
#[derive(Debug)]
pub struct MockWallClock {
  now_ms: Cell<u64>,
}

impl MockWallClock {
  /// Creates a mock clock initialized to `init_ms`.
  #[inline]
  pub const fn new(init_ms: u64) -> Self {
    Self {
      now_ms: Cell::new(init_ms),
    }
  }

  /// Overwrites the current wall-clock reading.
  #[inline]
  pub fn set_ms(&self, ms: u64) {
    self.now_ms.set(ms);
  }

  /// Moves the wall clock forward by `delta_ms` (saturating).
  #[inline]
  pub fn advance_ms(&self, delta_ms: u64) {
    self.now_ms.set(self.now_ms.get().saturating_add(delta_ms));
  }

  /// Moves the wall clock backward by `delta_ms` (saturating at 0).
  #[inline]
  pub fn rewind_ms(&self, delta_ms: u64) {
    self.now_ms.set(self.now_ms.get().saturating_sub(delta_ms));
  }
}

impl WallClock for MockWallClock {
  #[inline]
  fn now_ms(&self) -> u64 {
    self.now_ms.get()
  }
}

/// Per-core `!Send` monotonic hybrid logical clock with drift bounding.
#[derive(Debug)]
pub struct HlcClock<C: WallClock = SysWallClock> {
  clock: C,
  last: Cell<HlcTs>,
  max_drift_ms: u64,
}

impl HlcClock<SysWallClock> {
  /// Creates an HLC backed by the system wall clock.
  pub fn system(max_drift_ms: u64) -> HlcResult<Self> {
    Self::new(SysWallClock, max_drift_ms)
  }
}

impl<C: WallClock> HlcClock<C> {
  /// Creates an HLC over `clock` rejecting remote timestamps drifting beyond `max_drift_ms`.
  pub fn new(clock: C, max_drift_ms: u64) -> HlcResult<Self> {
    if max_drift_ms == 0 {
      return Err(HlcErr::InvalidMaxDrift);
    }
    Ok(Self {
      clock,
      last: Cell::new(HlcTs::ZERO),
      max_drift_ms,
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

  /// Generates a new timestamp strictly greater than the previous local timestamp.
  pub fn now(&self) -> HlcResult<HlcTs> {
    let pt = self.clock.now_ms();
    let prev = self.last.get();
    let next = if pt > prev.physical_ms {
      HlcTs::new(pt, 0)
    } else {
      let logical = prev
        .logical
        .checked_add(1)
        .ok_or(HlcErr::LogicalOverflow {
          physical_ms: prev.physical_ms,
        })?;
      HlcTs::new(prev.physical_ms, logical)
    };
    self.last.set(next);
    Ok(next)
  }

  /// Merges `remote` with local state and wall clock, enforcing `max_drift_ms`.
  ///
  /// When rejected due to drift or logical overflow, local clock state is left unchanged.
  pub fn observe(&self, remote: HlcTs) -> HlcResult<HlcTs> {
    let pt = self.clock.now_ms();
    if remote.physical_ms > pt && remote.physical_ms - pt > self.max_drift_ms {
      return Err(HlcErr::ClockDriftExceeded {
        remote_ms: remote.physical_ms,
        local_ms: pt,
        max_drift_ms: self.max_drift_ms,
      });
    }
    let prev = self.last.get();
    let max_ms = prev.physical_ms.max(remote.physical_ms).max(pt);
    let next = if max_ms == prev.physical_ms && max_ms == remote.physical_ms {
      let logical = prev
        .logical
        .max(remote.logical)
        .checked_add(1)
        .ok_or(HlcErr::LogicalOverflow {
          physical_ms: max_ms,
        })?;
      HlcTs::new(max_ms, logical)
    } else if max_ms == prev.physical_ms {
      let logical = prev
        .logical
        .checked_add(1)
        .ok_or(HlcErr::LogicalOverflow {
          physical_ms: max_ms,
        })?;
      HlcTs::new(max_ms, logical)
    } else if max_ms == remote.physical_ms {
      let logical = remote
        .logical
        .checked_add(1)
        .ok_or(HlcErr::LogicalOverflow {
          physical_ms: max_ms,
        })?;
      HlcTs::new(max_ms, logical)
    } else {
      HlcTs::new(max_ms, 0)
    };
    self.last.set(next);
    Ok(next)
  }
}
