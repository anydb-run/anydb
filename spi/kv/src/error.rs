//! Structured error types for storage-agnostic KV operations.

use core::mem::size_of;

use anydb_spi_type::{Epoch, NodeId};
use thiserror::Error;

use crate::CdcCursor;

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
  /// Caller shard authorization epoch does not match the authoritative shard epoch.
  #[error("stale epoch: expected {expected}, actual {actual}")]
  StaleEpoch {
    /// Authoritative epoch held by the store.
    expected: Epoch,
    /// Stale or mismatched epoch presented by the caller.
    actual: Epoch,
  },
  /// Caller shard authorization owner does not match the authoritative shard owner.
  #[error("not shard owner: expected {expected}, actual {actual}")]
  NotOwner {
    /// Authoritative owner node holding the shard.
    expected: NodeId,
    /// Mismatched owner node presented by the caller.
    actual: NodeId,
  },
  /// Conditional `IfAbsent` write matched an existing key.
  #[error("key already exists")]
  AlreadyExists,
  /// Conditional `IfPresent` write found no live value for the key.
  #[error("key not found")]
  KeyNotFound,
  /// Conditional `IfVersion` write observed a different or missing key version.
  #[error("key version mismatch")]
  VersionMismatch,
  /// Target key is held by a conflicting lock (`NoWait` policy).
  #[error("key locked")]
  KeyLocked,
  /// Key length exceeded the backend limit.
  #[error("key too large")]
  KeyTooLarge,
  /// Single scanned entry exceeded the caller batch byte capacity.
  #[error("row exceeds batch byte limit")]
  RowTooLarge,
  /// Range bounds or parameters are invalid.
  #[error("invalid range")]
  InvalidRange,
  /// Storage backend is temporarily unreachable or overloaded.
  #[error("storage unavailable: {0}")]
  Unavailable(Box<str>),
  /// Unexpected internal backend failure.
  #[error("internal storage error: {0}")]
  Internal(Box<str>),
  /// Stored payload is structurally malformed.
  #[error("corrupt stored payload")]
  Corrupt,
  /// Requested CDC cursor precedes the shard's retained WAL window.
  #[error("cdc cursor expired before retained WAL window: {earliest:?}")]
  CdcCursorExpired {
    /// Earliest cursor still accepted by the shard.
    earliest: Box<CdcCursor>,
  },
  /// The snapshot is outside retained history. Discard the whole view.
  #[error("snapshot too old for retained history")]
  SnapshotTooOld,
  /// Commit may have succeeded. Never replay the operation or reclaim its data.
  #[error("transaction outcome undetermined")]
  Undetermined,
}

impl KvErr {
  /// ISO SQLSTATE classification shared across relational and engine layers.
  #[inline]
  #[must_use]
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::Conflict
      | Self::KeyNotFound
      | Self::VersionMismatch
      | Self::CdcCursorExpired { .. }
      | Self::SnapshotTooOld => "40001",
      Self::Undetermined => "08007",
      Self::KeyLocked | Self::LockTimeout => "55P03",
      Self::AlreadyExists => "23505",
      Self::KeyTooLarge | Self::RowTooLarge | Self::InvalidRange => "22023",
      Self::StaleEpoch { .. } | Self::NotOwner { .. } | Self::Unavailable(_) => "58030",
      Self::Internal(_) => "XX000",
      Self::Corrupt => "XX001",
    }
  }

  /// Whether retrying the enclosing transaction may succeed.
  /// Expired history requires an explicit new snapshot, never automatic replay.
  #[inline]
  #[must_use]
  pub const fn is_retryable(&self) -> bool {
    matches!(
      self,
      Self::Conflict
        | Self::KeyLocked
        | Self::KeyNotFound
        | Self::VersionMismatch
        | Self::StaleEpoch { .. }
        | Self::NotOwner { .. }
        | Self::Unavailable(_)
    )
  }
}

/// ISO SQLSTATE classification for an [`KvErr`].
#[inline]
#[must_use]
pub const fn kv_err_sqlstate(err: &KvErr) -> &'static str {
  err.sqlstate()
}

/// Convenience result alias for KV SPI calls.
pub type KvResult<T> = Result<T, KvErr>;

const _: () = assert!(size_of::<KvErr>() <= 24);
