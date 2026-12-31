//! Error types for hybrid logical clock operations.

use thiserror::Error;

/// Error returned by [`crate::HlcClock`] and [`crate::HlcTs`].
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum HlcErr {
  /// Remote timestamp exceeds the allowed physical clock drift limit.
  #[error("remote clock {remote_ms}ms exceeds local {local_ms}ms by more than {max_drift_ms}ms")]
  ClockDriftExceeded {
    /// Physical component carried by the remote timestamp.
    remote_ms: u64,
    /// Local wall-clock reading in milliseconds.
    local_ms: u64,
    /// Configured maximum allowed drift in milliseconds.
    max_drift_ms: u64,
  },
  /// Logical counter exhausted `u32::MAX` within a single physical millisecond.
  #[error("logical counter overflow at {physical_ms}ms")]
  LogicalOverflow {
    /// Physical millisecond at which the counter overflowed.
    physical_ms: u64,
  },
  /// Maximum drift limit must be strictly positive.
  #[error("max_drift_ms must be greater than zero")]
  InvalidMaxDrift,
}

/// Result alias for HLC clock operations.
pub type HlcResult<T> = Result<T, HlcErr>;

#[cold]
#[inline(never)]
pub(crate) const fn overflow_err(physical_ms: u64) -> HlcErr {
  HlcErr::LogicalOverflow { physical_ms }
}
