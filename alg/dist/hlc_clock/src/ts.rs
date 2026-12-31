//! Hybrid logical clock (HLC) timestamp for causal MVCC ordering.

use crate::error::{HlcResult, overflow_err};

/// Monotonic hybrid logical clock timestamp.
///
/// Ordered lexicographically by `(physical_ms, logical)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct HlcTs {
  /// Physical wall-clock component in milliseconds.
  pub physical_ms: u64,
  /// Logical counter breaking ties within the same millisecond.
  pub logical: u32,
}

impl HlcTs {
  /// Zero timestamp representing the start of time.
  pub const ZERO: Self = Self {
    physical_ms: 0,
    logical: 0,
  };

  /// Constructs an HLC timestamp from physical milliseconds and logical counter.
  #[inline]
  pub const fn new(physical_ms: u64, logical: u32) -> Self {
    Self {
      physical_ms,
      logical,
    }
  }

  /// Advances this clock using a caller-supplied wall-clock reading `now_ms`.
  ///
  /// When the logical counter overflows `u32::MAX`, `self` is left unchanged.
  #[inline]
  pub fn tick(&mut self, now_ms: u64) -> HlcResult<Self> {
    let next = if now_ms > self.physical_ms {
      Self::new(now_ms, 0)
    } else {
      let Some(logical) = self.logical.checked_add(1) else {
        return Err(overflow_err(self.physical_ms));
      };
      Self::new(self.physical_ms, logical)
    };
    *self = next;
    Ok(next)
  }

  /// Merges a remote timestamp with local state and wall-clock reading `now_ms`.
  ///
  /// When the logical counter overflows `u32::MAX`, `self` is left unchanged.
  #[inline]
  pub fn merge(&mut self, remote: Self, now_ms: u64) -> HlcResult<Self> {
    let max_ms = self.physical_ms.max(remote.physical_ms).max(now_ms);
    let prev_eq = max_ms == self.physical_ms;
    let rem_eq = max_ms == remote.physical_ms;
    let logical = if prev_eq || rem_eq {
      let base = match (prev_eq, rem_eq) {
        (true, true) => self.logical.max(remote.logical),
        (true, false) => self.logical,
        (false, true) => remote.logical,
        (false, false) => 0,
      };
      let Some(v) = base.checked_add(1) else {
        return Err(overflow_err(max_ms));
      };
      v
    } else {
      0
    };
    let next = Self::new(max_ms, logical);
    *self = next;
    Ok(next)
  }
}
