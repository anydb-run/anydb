use core::{error, fmt};

/// Errors returned when a flat hash table exceeds its 32-bit index capacity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  /// Row count exceeded `u32::MAX - 1`.
  RowLimitExceeded,
  /// Distinct group count exceeded `u32::MAX - 1`.
  GroupLimitExceeded,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::RowLimitExceeded => f.write_str("flat hash table row count exceeded u32 limit"),
      Self::GroupLimitExceeded => f.write_str("flat hash table group count exceeded u32 limit"),
    }
  }
}

impl error::Error for Error {}
