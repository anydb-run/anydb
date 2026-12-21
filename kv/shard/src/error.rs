//! Error types for shard ownership lease and takeover management.

use anydb_cluster_hash::ShardId;
use anydb_kv_lsm::LsmErr;
use anydb_obj_api::Epoch;
use thiserror::Error;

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
  /// Underlying LSM error.
  #[error(transparent)]
  Lsm(#[from] LsmErr),
  /// Invalid manager or hot-tracker configuration.
  #[error("invalid shard config: {0}")]
  InvalidCfg(Box<str>),
}

/// Convenience result alias for shard management operations.
pub type ShardResult<T> = Result<T, ShardErr>;
