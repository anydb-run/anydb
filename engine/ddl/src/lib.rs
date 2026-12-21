//! Online DDL: a sharded org queue, `O(1)` truncate/drop, zero-rewrite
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
mod job;
mod matview;

pub use error::{BackfillDiag, Error, Result};
pub use executor::{
  AddColumnJobReq, AddColumnReport, BackfillJob, CreateIndexReport, DdlCall, DdlExecutor,
  DropColumnReport, DropIndexReport, FlashbackOutcome, FlashbackTarget, GinBackfillHost, GinPage,
  GinRow, HnswBuildCall, HnswBuildTarget, IndexBuildReq, NoGinHost, RECOVERY_MAX_JOBS,
  ResetTableByte, SafePointReq, SchemaEpoch, handle_col, load_table,
};
pub use gc::{
  GC_LIFE_TIME_MS, GcAdvance, GcDrain, GcPrefix, GcQueue, GcRange, GcRoute, GcRun, GcTarget,
  GcTask, ValkeyGcTarget, extent_range, physical_range_li, scope_range_li, table_range,
  validate_range,
  valkey_gen_range, valkey_version_range,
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

/// Metrics label of one internal DDL request; such work is not billed.
pub(crate) const INTERNAL_DDL_SOURCE: LocalHipStr<'static> = LocalHipStr::borrowed("internal_ddl");

/// Metrics label of the schema convergence scan; not a backfill request.
pub(crate) const INTERNAL_SCHEMA_SOURCE: LocalHipStr<'static> =
  LocalHipStr::borrowed("internal_schema");
