use core::{error, fmt};

/// Errors returned when building, validating, or decoding a prefix block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  /// Input key is equal to or less than the previously pushed key.
  NotSorted,
  /// Footer magic, version, or reserved field is invalid.
  InvalidFormat,
  /// Input buffer is shorter than required by the footer or layout.
  Truncated,
  /// Block sizes, counts, restart interval, or restart table invariants are invalid.
  InvalidLayout,
  /// An entry varint, shared prefix length, or slice bound is corrupted.
  CorruptEntry,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let msg = match self {
      Self::NotSorted => "input key is not strictly increasing",
      Self::InvalidFormat => "invalid prefix block footer format or version",
      Self::Truncated => "input buffer is truncated",
      Self::InvalidLayout => "invalid prefix block layout or restart table",
      Self::CorruptEntry => "corrupted prefix block entry",
    };
    f.write_str(msg)
  }
}

impl error::Error for Error {}
