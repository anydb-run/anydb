use core::{error, fmt};

/// Errors produced when building or decoding a [`BurrMap`](crate::BurrMap).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  /// Input contains duplicate key hashes.
  DuplicateKey,
  /// Value bit width is outside `1..=64`.
  InvalidBits,
  /// Wire magic, version, flags, or trailing bytes are invalid.
  InvalidFormat,
  /// Wire buffer ended before the declared payload completed.
  Truncated,
  /// Header, layer, bump, or fallback layout constraints are violated.
  InvalidLayout,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let msg = match self {
      Self::DuplicateKey => "duplicate key hash",
      Self::InvalidBits => "value width must be in 1..=64",
      Self::InvalidFormat => "invalid burr map wire format",
      Self::Truncated => "truncated burr map wire data",
      Self::InvalidLayout => "invalid burr map layout",
    };
    f.write_str(msg)
  }
}

impl error::Error for Error {}
