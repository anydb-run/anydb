//! Errors returned by erasure-coded storage pool management and I/O.

use anydb_obj_ec::EcErr;
use anydb_spi_obj::ObjErr;
use anydb_spi_type::PoolId;
use thiserror::Error;

use crate::types::PoolState;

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
  /// No active writable pool matched the requested storage tier.
  #[error("no writable pool matching tier: {0}")]
  NoMatchingTier(Box<str>),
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
  /// Candidate pool erasure profile failed validation rules.
  #[error("invalid pool erasure profile: {0}")]
  InvalidProfile(Box<str>),
  /// Restarted node attempted to change the locked `K+M` profile of an existing pool.
  #[error(
    "pool {} profile tampered: expected {expected_k}+{expected_m}, actual {actual_k}+{actual_m}",
    .pool_id.0
  )]
  PoolProfileTampered {
    /// Pool whose immutable layout differed from persisted catalog.
    pool_id: PoolId,
    /// Persisted data shard count.
    expected_k: u8,
    /// Persisted parity shard count.
    expected_m: u8,
    /// Local config data shard count.
    actual_k: u8,
    /// Local config parity shard count.
    actual_m: u8,
  },
  /// Candidate pool erasure profile differs from the active cluster profile.
  #[error("erasure profile mismatch")]
  ProfileMismatch,
  /// Expand ticket was already consumed or does not match current cluster epoch.
  #[error("stale expand ticket")]
  StaleTicket,
  /// Optimistic compare-and-swap version check failed.
  #[error("version conflict: expected {expected}, actual {actual}")]
  VersionConflict {
    /// Version precondition expected by caller.
    expected: u64,
    /// Latest committed version found in catalog.
    actual: u64,
  },
  /// Requested pool lifecycle transition is not allowed.
  #[error("invalid pool {} state transition: {from} -> {to}", .pool_id.0)]
  InvalidStateTransition {
    /// Target pool identifier.
    pool_id: PoolId,
    /// Current lifecycle state.
    from: PoolState,
    /// Requested destination state.
    to: PoolState,
  },
  /// Referenced pool has already been decommissioned.
  #[error("pool {} is decommissioned", .0.0)]
  PoolDecommissioned(PoolId),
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

impl From<PoolErr> for ObjErr {
  fn from(err: PoolErr) -> Self {
    match err {
      PoolErr::Obj(inner) => inner,
      PoolErr::VersionConflict { expected, actual } => Self::VersionConflict { expected, actual },
      other => Self::Backend(other.to_string().into()),
    }
  }
}
