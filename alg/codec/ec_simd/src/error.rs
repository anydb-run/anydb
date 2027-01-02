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

/// Failures produced by striped Reed-Solomon encoding, reconstruction, and range mapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum EcErr {
  /// Erasure profile counts or stripe size were invalid.
  #[error("invalid erasure profile")]
  InvalidProfile,
  /// Supplied shard slice count did not match `data_cnt + parity_cnt`.
  #[error("shard count mismatch")]
  ShardCountMismatch,
  /// Present shards did not share an equal byte length.
  #[error("shard length mismatch")]
  ShardLenMismatch,
  /// More than `parity_cnt` shards were missing during reconstruction.
  #[error("too many missing shards: missing {missing}, max parity {max_parity}")]
  TooManyMissing {
    /// Count of absent shards.
    missing: usize,
    /// Maximum recoverable missing shard count.
    max_parity: usize,
  },
  /// Requested byte range was empty or exceeded the object size.
  #[error("invalid byte range for erasure stripe plan")]
  InvalidRange,
}

impl From<Error> for EcErr {
  #[inline]
  fn from(err: Error) -> Self {
    match err {
      Error::InvalidProfile => Self::InvalidProfile,
      Error::ShardCountMismatch { .. } => Self::ShardCountMismatch,
      Error::ShardLenMismatch { .. } => Self::ShardLenMismatch,
      Error::TooManyMissing {
        missing,
        max_parity,
      } => Self::TooManyMissing {
        missing,
        max_parity,
      },
    }
  }
}

/// Convenience result alias for striped erasure coding operations.
pub type EcResult<T> = result::Result<T, EcErr>;
