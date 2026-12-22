//! Configuration, placement metadata, and preflight ticket types for EC pools.

use anydb_obj_api::{Checksum, Epoch, PoolId, SetId};
use anydb_obj_ec::EcProfile;

/// Single storage drive participating in an erasure set.
#[derive(Debug, Clone)]
pub struct DriveSpec<B> {
  /// Stable unique endpoint identifier for this drive.
  pub endpoint: Box<str>,
  /// Whether this drive is currently reachable.
  pub online: bool,
  /// Backing per-core object store handle.
  pub store: B,
}

impl<B> DriveSpec<B> {
  /// Constructs a healthy drive descriptor.
  pub fn new(endpoint: impl Into<Box<str>>, store: B) -> Self {
    Self {
      endpoint: endpoint.into(),
      online: true,
      store,
    }
  }
}

/// Fixed-width erasure set holding exactly `data_cnt + parity_cnt` drives.
#[derive(Debug, Clone)]
pub struct ErasureSetCfg<B> {
  /// Identifier unique within its owning pool.
  pub set_id: SetId,
  /// Ordered drives backing data shards `0..data_cnt` and parity shards `data_cnt..total`.
  pub drive_li: Vec<DriveSpec<B>>,
}

/// Immutable erasure-coded storage pool descriptor.
#[derive(Debug, Clone)]
pub struct PoolCfg<B> {
  /// Unique identifier for this pool.
  pub pool_id: PoolId,
  /// Erasure coding layout fixed for the lifetime of this pool.
  pub profile: EcProfile,
  /// Relative write weight used when routing new objects (`0` drains writes).
  pub weight: u32,
  /// Erasure sets owned by this pool.
  pub set_li: Vec<ErasureSetCfg<B>>,
}

/// Placement metadata enabling in-place reads after online pool expansion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObjLocator {
  /// Pool where the object shards live.
  pub pool_id: PoolId,
  /// Erasure set inside `pool_id` where the object shards live.
  pub set_id: SetId,
  /// Original unpadded payload length in bytes.
  pub orig_len: u64,
  /// Algorithm-tagged checksum over the full original payload.
  pub checksum: Checksum,
  /// Fencing epoch recorded with the write.
  pub epoch: Epoch,
  /// Monotonic object version assigned by the pool cluster.
  pub version: u64,
}

/// Validated candidate pool waiting for atomic routing table swap.
#[derive(Debug)]
pub struct ExpandTicket<B> {
  pub(crate) expected_gen: u64,
  pub(crate) cfg: PoolCfg<B>,
}
