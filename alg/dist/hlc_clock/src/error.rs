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
  /// Physical millisecond component exceeds the canonical 48-bit HLC limit.
  #[error("physical clock {physical_ms}ms exceeds 48-bit HLC limit")]
  PhysicalOverflow {
    /// Out-of-range physical millisecond value.
    physical_ms: u64,
  },
  /// Logical counter reached the configured pacing hard limit requiring wall-clock backoff.
  #[error("logical counter {logical} at {physical_ms}ms reached pacing limit {limit}")]
  LogicalPacingBackoff {
    /// Physical millisecond at which pacing triggered.
    physical_ms: u64,
    /// Candidate logical counter value that hit the limit.
    logical: u32,
    /// Configured hard logical limit.
    limit: u32,
  },
  /// Maximum drift limit must be strictly positive.
  #[error("max_drift_ms must be greater than zero")]
  InvalidMaxDrift,
  /// Logical pacing thresholds are invalid (`high_water == 0` or `high_water > hard_limit`).
  #[error("invalid logical pacing threshold configuration")]
  InvalidPacingThreshold,
}

/// Result alias for HLC clock operations.
pub type HlcResult<T> = Result<T, HlcErr>;

#[cold]
#[inline(never)]
pub(crate) const fn overflow_err(physical_ms: u64) -> HlcErr {
  HlcErr::LogicalOverflow { physical_ms }
}

#[cold]
#[inline(never)]
pub(crate) const fn physical_overflow_err(physical_ms: u64) -> HlcErr {
  HlcErr::PhysicalOverflow { physical_ms }
}
