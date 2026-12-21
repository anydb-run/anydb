//! Hybrid logical clock (HLC) timestamp for causal MVCC ordering.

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
  #[inline]
  pub fn tick(&mut self, now_ms: u64) -> Self {
    if now_ms > self.physical_ms {
      self.physical_ms = now_ms;
      self.logical = 0;
    } else {
      self.logical = self.logical.saturating_add(1);
    }
    *self
  }

  /// Merges a remote timestamp with local state and wall-clock reading `now_ms`.
  #[inline]
  pub fn merge(&mut self, remote: Self, now_ms: u64) -> Self {
    let max_ms = self.physical_ms.max(remote.physical_ms).max(now_ms);
    if max_ms == self.physical_ms && max_ms == remote.physical_ms {
      self.logical = self.logical.max(remote.logical).saturating_add(1);
    } else if max_ms == self.physical_ms {
      self.logical = self.logical.saturating_add(1);
    } else if max_ms == remote.physical_ms {
      self.physical_ms = remote.physical_ms;
      self.logical = remote.logical.saturating_add(1);
    } else {
      self.physical_ms = max_ms;
      self.logical = 0;
    }
    *self
  }
}
