//! Online DDL: a sharded tenant queue, `O(1)` truncate/drop, zero-rewrite
//! `ADD COLUMN DEFAULT`, tiered flashback, safe-point gated range GC, and
//! materialized-view refresh with its CDC incremental-maintenance lease.
//!
//! Every catalog mutation commits through one TiKV transaction, so a CDC
//! watcher observes the metadata row at the exact commit timestamp that orders
//! it against concurrent DML. Each mutation also advances `SYS_SCHEMA_VER` and
//! appends `SYS_SCHEMA_DIFF`, then waits for every live `SYS_NODE_LEASE` to
//! report the new version before the next phase starts.

use hipstr::LocalHipStr;

mod error;
mod executor;
mod gc;
mod ivm;
mod job;
mod matview;

pub use error::{Error, Result};
pub use executor::{
  AddColumnReport, BackfillJob, CreateIndexReport, DdlCall, DdlExecutor, DropColumnReport,
  DropIndexReport, FlashbackOutcome, FlashbackTarget, GinBackfillHost, GinPage, GinRow,
  HnswBuildCall, HnswBuildTarget, IndexBuildReq, NoGinHost, RegionFlashbackHook, ResetTableByte,
  ShardedGinHost, load_table,
};
pub use gc::{
  GC_LIFE_TIME_MS, GcAdvance, GcDrain, GcPrefix, GcQueue, GcRange, GcRun, GcTask, ValkeyGcTarget,
  physical_range_li, scope_range_li, table_range, validate_range, valkey_version_range,
};
pub use ivm::{
  AggKind, BaseEvent, IVM_LEASE_FORMAT, IVM_LEASE_LEN, IvmAction, IvmApplyReq, IvmFeature, IvmHost,
  IvmLease, IvmLeaseGuard, IvmMutation, IvmVerdict, JoinShape, LEASE_NO_OWNER, LeaseId,
  LeaseWindow, ViewShape, acquire, action_for, mark_applied, release, renew,
};
pub use job::{
  DEFAULT_DDL_LEASE_MS, DEFAULT_DDL_SHARD_CNT, DdlJob, DdlJobState, DdlKind, DdlQueue,
  JobCheckpoint, MAX_DDL_SHARD_CNT, ShardLease, shard_of,
};
pub use matview::{
  ConcurrentRefreshOutcome, DiffOutcome, DiffReq, FullRefreshOutcome, MATVIEW_COMMIT_BATCH,
  MATVIEW_SCAN_PAGE, MatView, MatViewHost, SnapshotPage, SnapshotPageReq, SnapshotReq, SnapshotRow,
  SwapPhysReq, UniqueIndex, UniqueIndexSpec, refresh_concurrently, refresh_full,
  validate_concurrent,
};

/// Metrics label of one internal DDL request; such work is not billed.
pub(crate) const INTERNAL_DDL_SOURCE: LocalHipStr<'static> = LocalHipStr::borrowed("internal_ddl");

/// Metrics label of the schema convergence scan; not a backfill request.
pub(crate) const INTERNAL_SCHEMA_SOURCE: LocalHipStr<'static> =
  LocalHipStr::borrowed("internal_schema");
