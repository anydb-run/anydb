//! Error definitions for PostgreSQL temporal text parsing and binary wire
//! encoding/decoding.

use core::result;

use thiserror::Error;

/// Failures produced when parsing PostgreSQL temporal text or decoding/encoding
/// fixed-width binary wire values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum Error {
  /// Input text has invalid `date` syntax or an out-of-calendar date.
  #[error("invalid date")]
  InvalidDate,
  /// Input text has invalid `time` syntax or an out-of-range time of day.
  #[error("invalid time")]
  InvalidTime,
  /// Input text has invalid `timetz` syntax or timezone offset.
  #[error("invalid time with time zone")]
  InvalidTimeTz,
  /// Input text has invalid `timestamp` syntax.
  #[error("invalid timestamp")]
  InvalidTimestamp,
  /// Input text has invalid `timestamptz` syntax or timezone offset.
  #[error("invalid timestamp with time zone")]
  InvalidTimestampTz,
  /// Input text has invalid `interval` syntax or units.
  #[error("invalid interval")]
  InvalidInterval,
  /// Input text has an invalid UTC timezone offset.
  #[error("invalid time zone offset")]
  InvalidTimeZoneOffset,
  /// Value overflows target bounds or collides with a PostgreSQL infinity
  /// sentinel.
  #[error("temporal value out of range")]
  OutOfRange,
  /// Binary wire payload length does not match the expected fixed byte width.
  #[error("invalid binary length: expected {expected}, got {actual}")]
  InvalidBinaryLength {
    /// Expected byte length for the wire type.
    expected: usize,
    /// Actual byte length provided.
    actual: usize,
  },
}

/// Convenience result alias for temporal wire operations.
pub type Result<T> = result::Result<T, Error>;
