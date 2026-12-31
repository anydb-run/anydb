use core::{error, fmt};

/// Errors returned when building or decoding a PtrHash minimal perfect hash table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  /// Input contains duplicate keys or duplicate hashes.
  DuplicateKey,
  /// Failed to find valid pilots within the retry and eviction budget.
  BuildFailed,
  /// Header magic, version, or reserved field is invalid.
  InvalidFormat,
  /// Input buffer is shorter than required by the header or embedded remap table.
  Truncated,
  /// Internal counts, trailing bytes, or remap bounds are invalid.
  InvalidLayout,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let msg = match self {
      Self::DuplicateKey => "input contains duplicate key hash",
      Self::BuildFailed => "failed to construct minimal perfect hash table",
      Self::InvalidFormat => "invalid ptr_mph header format or version",
      Self::Truncated => "input buffer is truncated",
      Self::InvalidLayout => "invalid ptr_mph layout or corrupted data",
    };
    f.write_str(msg)
  }
}

impl error::Error for Error {}
