//! Error types for the block cache SPI contract.

use core::mem::size_of;

use thiserror::Error;

/// Failures produced by block cache keys, admission, reads, or writes.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum CacheErr {
  /// Block length is zero or exceeds [`crate::MAX_BLOCK_BYTE`].
  #[error("block byte length out of bounds: {byte_len}")]
  BlockTooLarge {
    /// Rejected block byte length.
    byte_len: u32,
  },
  /// Encoded block key or payload length did not match contract rules.
  #[error("invalid block key")]
  InvalidKey,
  /// Cached block failed checksum verification.
  #[error("corrupt block checksum")]
  CorruptChecksum,
  /// Disk cache region cannot accept additional bytes.
  #[error("cache disk region full")]
  RegionFull,
  /// Admission or write path is temporarily backpressured.
  #[error("cache throttled: retry after {retry_ms} ms")]
  Throttled {
    /// Suggested retry delay in milliseconds.
    retry_ms: u64,
  },
  /// Upstream origin loader failed or was unreachable.
  #[error("cache origin unavailable: {0}")]
  OriginUnavailable(Box<str>),
  /// Unexpected cache implementation failure.
  #[error("cache internal error: {0}")]
  Internal(Box<str>),
}

/// Convenience result alias for block cache operations.
pub type CacheResult<T> = Result<T, CacheErr>;

const _: () = assert!(size_of::<CacheErr>() <= 24);
