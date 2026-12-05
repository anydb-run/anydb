//! Integer operation failures.

use core::{error::Error as CoreError, fmt};

/// Failure of an integer operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExtIntError {
  /// Text is not a valid decimal integer literal.
  InvalidInput,
  /// A value or result does not fit the requested width.
  OutOfRange,
  /// The divisor is zero.
  DivisionByZero,
  /// The shift count is not smaller than the bit width.
  InvalidShift,
  /// The destination buffer cannot hold the encoded value.
  BufferTooSmall,
}

impl fmt::Display for ExtIntError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::InvalidInput => "invalid integer text",
      Self::OutOfRange => "integer out of range",
      Self::DivisionByZero => "division by zero",
      Self::InvalidShift => "invalid shift count",
      Self::BufferTooSmall => "integer buffer too small",
    })
  }
}

impl CoreError for ExtIntError {}
