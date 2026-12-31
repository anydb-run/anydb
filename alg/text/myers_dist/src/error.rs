use core::{error, fmt};

/// Errors returned by edit distance and weighted Levenshtein operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  /// One or more edit operation costs are negative.
  NegativeCost,
  /// Stripped input exceeds stack capacity while the `alloc` feature is disabled.
  InputTooLong,
  /// Intermediate or final distance arithmetic overflowed `u64`.
  Overflow,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let msg = match self {
      Self::NegativeCost => "edit distance costs cannot be negative",
      Self::InputTooLong => "input exceeds stack capacity without alloc feature",
      Self::Overflow => "edit distance overflowed u64",
    };
    f.write_str(msg)
  }
}

impl error::Error for Error {}
