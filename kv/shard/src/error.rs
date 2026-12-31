//! Error types for shard ownership lease and takeover management.

use core::mem::size_of;

use anydb_kv_lsm::LsmErr;
use anydb_spi_type::{Epoch, HlcTs, ShardId};
use thiserror::Error;

/// Structured category for [`ShardErr::ReadProtection`] failures.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReadProtectionKind {
  /// Transient publication race, unconfirmed write receipt, concurrent roster
  /// change, or retryable object-store failure (`KvRpcErr::Unavailable`).
  Transient,
  /// Terminal reader lease state (retired, released, superseded, inactive, or
  /// removed from roster) (`KvRpcErr::SnapshotTooOld`).
  TerminalLease,
  /// Malformed caller argument, overflow, or corrupt/mismatched record
  /// (`KvRpcErr::Internal`).
  Invalid,
  /// Explicit fencing conflict (`KvRpcErr::StaleEpoch` when held, else
  /// `KvRpcErr::NotHeld`).
  Fenced,
}

/// Compact shard manager error (`<= 96` bytes).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ShardErr {
  /// Target shard is not currently owned by this node.
  #[error("shard {0} is not held locally")]
  ShardNotHeld(ShardId),
  /// Shard is gracefully draining and rejects new operations.
  #[error("shard {0} is draining")]
  Draining(ShardId),
  /// Local shard lease expired before renewal.
  #[error("lease expired for {0}")]
  LeaseExpired(ShardId),
  /// Another owner fenced this shard with a strictly higher epoch.
  #[error("shard {shard} fenced: expected >= {expected}, actual {actual}")]
  Fenced {
    /// Target shard identifier.
    shard: ShardId,
    /// Minimum epoch accepted by object storage.
    expected: Epoch,
    /// Stale epoch held locally.
    actual: Epoch,
  },
  /// A requested snapshot predates the durable admission floor.
  #[error("snapshot {read_ts:?} on shard {shard} is older than {floor:?}")]
  SnapshotTooOld {
    /// Target shard identifier.
    shard: ShardId,
    /// Requested snapshot.
    read_ts: HlcTs,
    /// First readable snapshot, inclusive.
    floor: HlcTs,
  },
  /// The shard read protection record could not be recovered or fenced.
  #[error("shard {shard} read protection failed: {reason}")]
  ReadProtection {
    /// Target shard identifier.
    shard: ShardId,
    /// Structured read-protection failure category.
    kind: ReadProtectionKind,
    /// Storage or format detail.
    reason: Box<str>,
  },
  /// Underlying LSM error.
  #[error(transparent)]
  Lsm(#[from] LsmErr),
  /// Invalid manager or hot-tracker configuration.
  #[error("invalid shard config: {0}")]
  InvalidCfg(Box<str>),
}

const _: () = assert!(size_of::<ShardErr>() <= 96);

/// Convenience result alias for shard management operations.
pub type ShardResult<T> = Result<T, ShardErr>;
