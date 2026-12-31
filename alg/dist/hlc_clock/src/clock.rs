//! Per-core `!Send` monotonic hybrid logical clock.

use core::cell::Cell;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::{
  error::{HlcErr, HlcResult},
  ts::HlcTs,
};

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

#[cold]
#[inline(never)]
const fn drift_err(remote_ms: u64, local_ms: u64, max_drift_ms: u64) -> HlcErr {
  HlcErr::ClockDriftExceeded {
    remote_ms,
    local_ms,
    max_drift_ms,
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
  #[inline]
  pub fn system(max_drift_ms: u64) -> HlcResult<Self> {
    Self::new(SysWallClock, max_drift_ms)
  }
}

impl<C: WallClock> HlcClock<C> {
  /// Creates an HLC over `clock` rejecting remote timestamps drifting beyond `max_drift_ms`.
  #[inline]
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
  #[inline]
  pub fn now(&self) -> HlcResult<HlcTs> {
    let pt = self.clock.now_ms();
    let mut ts = self.last.get();
    let next = ts.tick(pt)?;
    self.last.set(next);
    Ok(next)
  }

  /// Merges `remote` with local state and wall clock, enforcing `max_drift_ms`.
  ///
  /// When rejected due to drift or logical overflow, local clock state is left unchanged.
  #[inline]
  pub fn observe(&self, remote: HlcTs) -> HlcResult<HlcTs> {
    let pt = self.clock.now_ms();
    if remote.physical_ms.saturating_sub(pt) > self.max_drift_ms {
      return Err(drift_err(remote.physical_ms, pt, self.max_drift_ms));
    }
    let mut ts = self.last.get();
    let next = ts.merge(remote, pt)?;
    self.last.set(next);
    Ok(next)
  }
}
