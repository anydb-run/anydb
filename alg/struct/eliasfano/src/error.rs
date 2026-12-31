use core::{error, fmt};

/// Errors returned when building or decoding an Elias-Fano sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  /// Input values are not non-decreasing.
  NotSorted,
  /// Header magic, version, or reserved field is invalid.
  InvalidFormat,
  /// Input buffer is shorter than required by the header or layout.
  Truncated,
  /// Internal counts, trailing bytes, padding bits, or invariants are invalid.
  InvalidLayout,
  /// Caller-supplied buffer length does not match expected length.
  LengthMismatch,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let msg = match self {
      Self::NotSorted => "input sequence is not non-decreasing",
      Self::InvalidFormat => "invalid elias-fano header format or version",
      Self::Truncated => "input buffer is truncated",
      Self::InvalidLayout => "invalid elias-fano layout or corrupted data",
      Self::LengthMismatch => "buffer length mismatch",
    };
    f.write_str(msg)
  }
}

impl error::Error for Error {}
