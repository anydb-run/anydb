use core::{error, fmt};

/// Errors returned by strict canonical key decoding or prefix bound calculation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  /// Input ended before the expected fixed width or byte terminator.
  Truncated,
  /// Encountered a non-canonical escape sequence inside a byte field.
  InvalidEscape,
  /// Encountered a byte outside `{0x00, 0x01}` when decoding a `bool`.
  InvalidBool,
  /// Unconsumed trailing bytes remained when finishing a tuple cursor.
  TrailingBytes,
  /// Encountered an invalid digit or Base-100 pair while encoding a numeric key.
  InvalidNumeric,
  /// Numeric key exponent overflowed the signed 64-bit key range.
  NumericExponent,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let msg = match self {
      Self::Truncated => "encoded key is truncated",
      Self::InvalidEscape => "invalid escape sequence in encoded bytes",
      Self::InvalidBool => "invalid boolean byte in encoded key",
      Self::TrailingBytes => "unexpected trailing bytes in encoded key",
      Self::InvalidNumeric => "invalid numeric digit in order key",
      Self::NumericExponent => "numeric order key exponent overflow",
    };
    f.write_str(msg)
  }
}

impl error::Error for Error {}
