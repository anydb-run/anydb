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

impl KvErr {
  /// ISO SQLSTATE classification shared across relational and engine layers.
  #[inline]
  #[must_use]
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::Conflict | Self::KeyNotFound => "40001",
      Self::KeyLocked | Self::LockTimeout => "55P03",
      Self::AlreadyExists => "23505",
      Self::KeyTooLarge | Self::InvalidRange => "22023",
      Self::StaleEpoch { .. } | Self::Unavailable(_) => "58030",
      Self::Internal(_) => "XX000",
    }
  }

  /// Whether retrying the enclosing transaction may succeed.
  #[inline]
  #[must_use]
  pub const fn is_retryable(&self) -> bool {
    matches!(
      self,
      Self::Conflict
        | Self::KeyLocked
        | Self::KeyNotFound
        | Self::StaleEpoch { .. }
        | Self::Unavailable(_)
    )
  }
}

/// Convenience result alias for KV SPI calls.
pub type KvResult<T> = Result<T, KvErr>;

const _: () = assert!(size_of::<KvErr>() <= 24);
