use core::{error, fmt};

/// Errors returned when constructing or mutating a [`crate::WSieve`] cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  /// Either `max_entry` or `max_weight` is zero.
  ZeroLimit,
  /// Entry weight exceeds the configured `max_weight`.
  WeightExceedsMax,
  /// Adding or subtracting entry weight would overflow `usize`.
  WeightOverflow,
  /// Entry limit or slot arena capacity exceeds the `u32` index range.
  CapacityOverflow,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let msg = match self {
      Self::ZeroLimit => "cache max_entry and max_weight must be greater than zero",
      Self::WeightExceedsMax => "entry weight exceeds cache max_weight",
      Self::WeightOverflow => "cache weight arithmetic overflow",
      Self::CapacityOverflow => "cache entry capacity exceeds u32 index range",
    };
    f.write_str(msg)
  }
}

impl error::Error for Error {}
