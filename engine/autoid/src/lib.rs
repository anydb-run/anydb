//! Adaptive zero-waste auto-increment allocation on `SYS_AUTOID`.
//!
//! A sequence reserves an inclusive window from TiKV with one conditional
//! update and serves its rows from memory. The window grows while it drains
//! inside [`AutoIdCfg::ttl_ms`] and shrinks after an idle period, keeping burst
//! writes at O(log step) storage round trips without wasting identifier space.
//! Every core keeps a hard-bounded LRU of windows, so a node serving 100M+
//! tenants never grows its heap with the tenant count.
//!
//! [`BoundedAutoIdCache::try_rollback_last`] reclaims an unconsumed last value,
//! [`BoundedAutoIdCache::rebase`] advances the durable watermark after an
//! explicit identifier was inserted, [`BoundedAutoIdCache::force_rebase_budget`]
//! only raises it, and [`BoundedAutoIdCache::reset_budget`] rewrites it in
//! either direction for `TRUNCATE ... RESTART IDENTITY` and `setval`, so a
//! retried `ON CONFLICT` statement and a reset both stay collision-free.
//! [`SysIdAllocator`] exposes the same windows for every cluster-global
//! identifier domain.

mod cache;
mod error;
mod model;
mod pool;
mod store;
mod sysid;

pub use cache::{AutoIdSlot, BoundedAutoIdCache};
pub use error::{AutoIdErr, Result};
pub use model::{
  AutoIdCfg, AutoIdKey, AutoIdKind, DEFAULT_AUTO_RANDOM_BITS, DEFAULT_SHARD_ROW_ID_BITS,
  GLOBAL_SHARD_BITS, GLOBAL_SHARD_CNT, MAX_SHARD_BITS, PHYS_EXTENT_BAND_END, PHYS_TABLE_BAND_BASE,
  SYS_DOMAIN_FLAG, ShardIdCfg, bounded_sharded_id, global_id, global_split, scatter_seq,
};
pub use pool::{
  AutoIdPoolClient, AutoIdPoolServer, DEFAULT_POOL_CAP, PoolAbandon, pool_channel,
  pool_channel_with_cap,
};
pub use store::{AutoIdStore, FetchReq, TiKvAutoIdStore};
pub use sysid::SysIdAllocator;
