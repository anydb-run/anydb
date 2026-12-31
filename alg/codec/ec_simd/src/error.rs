//! Error types for Reed-Solomon erasure coding.

use core::result;

use thiserror::Error;

/// Errors returned by [`crate::Codec`] construction, encoding, and reconstruction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum Error {
  /// Data or parity count is zero, or `data_cnt + parity_cnt` exceeds 255.
  #[error("invalid erasure profile: data_cnt and parity_cnt must be >= 1 and sum <= 255")]
  InvalidProfile,
  /// Supplied shard slice count does not match the codec configuration.
  #[error("shard count mismatch: expected {expected}, actual {actual}")]
  ShardCountMismatch {
    /// Expected number of shards.
    expected: usize,
    /// Actual number of shards supplied.
    actual: usize,
  },
  /// Shards do not share an identical byte length.
  #[error("shard length mismatch: expected {expected}, actual {actual}")]
  ShardLenMismatch {
    /// Expected byte length derived from the first participating shard.
    expected: usize,
    /// Actual byte length found.
    actual: usize,
  },
  /// More shards are missing than `parity_cnt` can recover.
  #[error("too many missing shards: missing {missing}, max_parity {max_parity}")]
  TooManyMissing {
    /// Number of absent shards reported in `present_li`.
    missing: usize,
    /// Maximum recoverable missing shards (`parity_cnt`).
    max_parity: usize,
  },
}

/// Convenience result alias using [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;
