//! Online DDL: a sharded org queue, `O(1)` truncate/drop, zero-rewrite
//! `ADD COLUMN DEFAULT`, tiered flashback, safe-point gated range GC, and
//! materialized-view refresh with its CDC incremental-maintenance lease.
//!
//! Every catalog mutation commits through one storage transaction, so a CDC
//! watcher observes the metadata row at the exact commit timestamp that orders
//! it against concurrent DML. Each mutation also advances `SYS_SCHEMA_VER` and
//! appends `SYS_SCHEMA_DIFF`, then waits for every live `SYS_NODE_LEASE` to
//! report the new version before the next phase starts.

mod cdc_meta;
mod error;
mod executor;
mod gc;
mod job;
mod matview;

pub use cdc_meta::{
  CatalogGcQueue, ControlKeyRange, advance_gc, advance_gc_routed, append_global_name_route_ranges,
  coalesce_batch_invalidation_li, delete_gc_barrier, push_change_invalidation_li, set_gc_barrier,
  sys_control_cfg, sys_meta_cfg, sys_meta_range,
};
pub use error::{BackfillDiag, Error, Result};
pub use executor::{
  AddColumnJobReq, AddColumnReport, BackfillJob, ConvergenceClock, CreateIndexReport, DdlCall,
  DdlExecutor, DropColumnReport, DropIndexReport, FlashbackOutcome, FlashbackTarget,
  GinBackfillHost, GinPage, GinRow, HnswBuildCall, HnswBuildTarget, IndexBuildReq,
  LocalWatermarkSource, NoGinHost, RECOVERY_MAX_JOBS, ResetTableByte, SafePointReq, SchemaEpoch,
  cadence_due, cadence_now, convergence_backoff, load_table,
};
pub use gc::{
  GC_LIFE_TIME_MS, GcAdvance, GcBound, GcDrain, GcLeaseStamp, GcPrefix, GcQueue, GcRange, GcRoute,
  GcRun, GcTarget, GcTask, GcTaskCtx, KvSafePointPlane, SYS_VALKEY_DOMAIN_PREFIX,
  SafePointFloorHook, SafePointPlane, SafePointSet, VALKEY_DB_HEAD_LEN, VALKEY_DEFAULT_ORG_GEN,
  VALKEY_GEN_PREFIX_LEN, VALKEY_META_END_TAG, VALKEY_META_PREFIX_LEN, VALKEY_META_TAG,
  VALKEY_ORG_PREFIX_LEN, VALKEY_PREFIX, VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION,
  VALKEY_VERSION_END_TAG, VALKEY_VERSION_START_LEN, VALKEY_VERSION_TAG, ValkeyDbHead,
  ValkeyDestroyScope, ValkeyDomain, ValkeyKeyBuf, extent_range, is_valkey_db_bounds,
  is_valkey_gen_range, is_valkey_org_bounds, is_valkey_version_bounds, kv_delete_barrier,
  kv_gc_bound, kv_gc_lease_floor, kv_set_barrier, parse_valkey_db_head, parse_valkey_destroy_scope,
  physical_range_li, table_range, validate_range, validate_valkey_destroy_range, valkey_db_end,
  valkey_db_end_stack, valkey_db_head, valkey_db_head_arr, valkey_gen_end, valkey_gen_end_stack,
  valkey_gen_prefix, valkey_gen_prefix_arr, valkey_gen_range, valkey_gen_range_stack,
  valkey_key_domain, valkey_meta_end, valkey_meta_end_arr, valkey_meta_key, valkey_meta_prefix,
  valkey_meta_prefix_arr, valkey_org_bounds, valkey_org_bounds_stack, valkey_org_end,
  valkey_org_end_stack, valkey_org_prefix, valkey_org_prefix_arr, valkey_version_bounds_stack,
  valkey_version_range, valkey_version_start_arr,
};
pub use job::{
  ActiveJobPage, AddColumnJobSpec, AddColumnMode, DEFAULT_DDL_LEASE_MS, DEFAULT_DDL_SHARD_CNT,
  DdlJob, DdlJobState, DdlKind, DdlQueue, JobCheckpoint, JobFence, MAX_DDL_SHARD_CNT, ShardLease,
  TableLease, shard_of, table_lock_key,
};
pub use matview::{
  ConcurrentRefreshOutcome, DiffOutcome, DiffReq, FullRefreshOutcome, MATVIEW_COMMIT_BATCH,
  MATVIEW_SCAN_PAGE, MatView, MatViewHost, SnapshotPage, SnapshotPageReq, SnapshotReq, SnapshotRow,
  SwapPhysReq, UniqueIndex, UniqueIndexSpec, refresh_concurrently, refresh_full,
  validate_concurrent,
};
