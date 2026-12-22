//! Structured error types for storage-agnostic KV operations.

use core::mem::size_of;

use anydb_spi_type::Epoch;
use thiserror::Error;

/// Structured KV error kept within `<= 24` bytes for low-overhead return paths.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum KvErr {
  /// Write-write or snapshot conflict requiring caller retry.
  #[error("transaction conflict")]
  Conflict,
  /// Lock acquisition or deadline expired before completion.
  #[error("lock timeout")]
  LockTimeout,
  /// Caller route or write epoch is behind the authoritative shard epoch.
  #[error("stale epoch: expected >= {expected}, actual {actual}")]
  StaleEpoch {
    /// Minimum epoch required by the caller condition.
    expected: Epoch,
    /// Current authoritative epoch observed by the store.
    actual: Epoch,
  },
  /// Conditional `IfAbsent` write matched an existing key.
  #[error("key already exists")]
  AlreadyExists,
  /// Conditional `IfPresent` write found no live value for the key.
  #[error("key not found")]
  KeyNotFound,
  /// Target key is held by a conflicting lock (`NoWait` policy).
  #[error("key locked")]
  KeyLocked,
  /// Key length exceeded the backend limit.
  #[error("key too large")]
  KeyTooLarge,
  /// Range bounds or parameters are invalid.
  #[error("invalid range")]
  InvalidRange,
  /// Storage backend is temporarily unreachable or overloaded.
  #[error("storage unavailable: {0}")]
  Unavailable(Box<str>),
  /// Unexpected internal backend failure.
  #[error("internal storage error: {0}")]
  Internal(Box<str>),
}

/// Convenience result alias for KV SPI calls.
pub type KvResult<T> = Result<T, KvErr>;

const _: () = assert!(size_of::<KvErr>() <= 24);
