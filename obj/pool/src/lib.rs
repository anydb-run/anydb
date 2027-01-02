//! Immutable erasure-coded storage pools with persistent version catalog and hot expansion.

#![forbid(unsafe_code)]

mod catalog;
mod cluster;
mod commit;
mod error;
mod gc;
mod heal_signal;
mod health;
mod hedged;
mod io;
mod ops;
mod pack;
mod read;
mod stats;
mod stream;
mod types;

pub use anydb_obj_common::{ExtentId, ExtentKeyCodec};
pub use catalog::{DriveLocator, TopoDriveDesc, TopoPoolDesc, TopoSetDesc};
pub use cluster::{DriveOnlineChange, PoolCluster, TopoPoolResolver, TopoSyncReport};
pub use error::{PoolErr, PoolResult};
pub use gc::{ExtentPinGuard, GcBoundedOutcome, GcPassBudget, GcPassStats};
pub use heal_signal::{DEFAULT_REPAIR_MRF_CAP, DEFAULT_REPAIR_QUEUE_CAP};
pub use health::{DriveHealth, DriveRecoveryClass, HealthCfg, ShardReadCost};
pub use io::{LocalShardPool, PutEcOpts, ShardSlab};
pub use ops::ListPageStep;
pub use pack::{
  DEFAULT_PACK_TARGET_BYTES, MAX_PACK_TARGET_BYTES, MAX_PACKED_ITEM_BYTES, MIN_PACKED_ITEM_BYTES,
  PackedNeedleRef, PackedSealMeta,
};
pub use types::{
  ChunkMeta, ClusterCfg, DEFAULT_COLD_CHUNK_BYTE, DEFAULT_CORE_READ_BUDGET_BYTES,
  DEFAULT_HOT_CHUNK_BYTE, DEFAULT_MAX_EC_WIDTH, DEFAULT_MAX_UNARY_READ_BYTES, DEFAULT_POOL_TIER,
  DriveSpec, EcChunkHealSpec, EcObjHealPlan, ErasureSetCfg, ExpandTicket, HARD_MAX_EC_WIDTH,
  LrcLayoutHint, MAX_INLINE_ITEM_BYTES, ObjLocator, ObjStorageTier, POOL_ALG_EC_LRC,
  POOL_ALG_EC_SIMD, POOL_STRIPE_FLAG_ENCRYPTED, PoolCfg, PoolLayout, PoolState, PoolStorageStats,
  SetLayout, adaptive_lrc_stripe_align, chunk_limit_for_profile, classify_obj_tier,
  host_interleaved_set, interleave_host_drives, single_drive_profile,
};
