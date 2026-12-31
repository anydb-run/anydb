//! Error definitions for erasure coding and range stripe planning.

use core::result;

use thiserror::Error;

/// Failures produced by Reed-Solomon encoding, reconstruction, and range mapping.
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

/// Convenience result alias for erasure coding operations.
pub type EcResult<T> = result::Result<T, EcErr>;
