//! Errors returned by erasure-coded storage pool management and I/O.

use anydb_obj_api::{ObjErr, PoolId};
use anydb_obj_ec::EcErr;
use thiserror::Error;

/// Failures produced by pool validation, online expansion, or EC object I/O.
#[derive(Debug, Error)]
pub enum PoolErr {
  /// Cluster has no active pools registered yet.
  #[error("no active storage pool")]
  NoActivePool,
  /// Pool ID is already registered in the cluster.
  #[error("duplicate pool id: {}", .0.0)]
  DuplicatePool(PoolId),
  /// Referenced pool ID does not exist in the cluster.
  #[error("unknown pool id: {}", .0.0)]
  UnknownPool(PoolId),
  /// Pool contains no erasure sets or a set has zero drives.
  #[error("pool configuration cannot be empty")]
  EmptyConfig,
  /// Write weight must be non-zero for a newly added pool.
  #[error("pool write weight must be positive")]
  ZeroWeight,
  /// Total active write weight across all pools is zero.
  #[error("no writable pool with positive weight")]
  NoWritablePool,
  /// Drive count in an erasure set does not equal `data_cnt + parity_cnt`.
  #[error("drive count mismatch: expected {expected}, actual {actual}")]
  DriveCountMismatch {
    /// Required drive count from the erasure coding profile.
    expected: usize,
    /// Number of drives supplied in the set.
    actual: usize,
  },
  /// Duplicate drive endpoint detected inside candidate or against existing pools.
  #[error("duplicate drive endpoint: {0}")]
  DuplicateEndpoint(Box<str>),
  /// At least one drive in the candidate pool is offline during preflight.
  #[error("offline drive during preflight: {0}")]
  DriveOffline(Box<str>),
  /// Candidate pool erasure profile differs from the active cluster profile.
  #[error("erasure profile mismatch")]
  ProfileMismatch,
  /// Expand ticket was already consumed or does not match current cluster epoch.
  #[error("stale expand ticket")]
  StaleTicket,
  /// Too few drives accepted the shard write to reach the durability quorum.
  #[error("write quorum failed: needed {needed}, succeeded {succeeded}")]
  WriteQuorumFailed {
    /// Minimum shard acknowledgements required.
    needed: usize,
    /// Number of shards successfully stored.
    succeeded: usize,
  },
  /// Erasure coding operation failed.
  #[error("erasure coding error: {0}")]
  Ec(#[from] EcErr),
  /// Underlying object store failure.
  #[error("object store error: {0}")]
  Obj(#[from] ObjErr),
}

/// Convenience result alias for pool operations.
pub type PoolResult<T> = Result<T, PoolErr>;
