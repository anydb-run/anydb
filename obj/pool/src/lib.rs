//! Immutable erasure-coded storage pools with persistent version catalog and hot expansion.

#![forbid(unsafe_code)]

mod catalog;
mod cluster;
mod error;
mod health;
mod hedged;
mod io;
mod ops;
mod pack;
mod read;
mod stream;
mod types;

pub use cluster::PoolCluster;
pub use error::{PoolErr, PoolResult};
pub use health::{DriveHealth, HealthCfg};
pub use io::PutEcOpts;
pub use pack::{
  DEFAULT_PACK_TARGET_BYTES, MAX_PACK_TARGET_BYTES, MAX_PACKED_ITEM_BYTES, MIN_PACKED_ITEM_BYTES,
  PackAccumulator, PackIndexCache,
};
pub use types::{
  ChunkMeta, ClusterCfg, DEFAULT_COLD_CHUNK_BYTE, DEFAULT_HOT_CHUNK_BYTE, DEFAULT_MAX_EC_WIDTH,
  DEFAULT_POOL_TIER, DriveSpec, ErasureSetCfg, ExpandTicket, HARD_MAX_EC_WIDTH, ObjLocator,
  PoolCfg, PoolState, PoolStorageStats, host_interleaved_set, interleave_host_drives,
  single_drive_profile,
};
