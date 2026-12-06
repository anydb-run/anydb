//! Online DDL: a sharded tenant queue, `O(1)` truncate/drop, zero-rewrite
//! `ADD COLUMN DEFAULT`, tiered flashback and safe-point gated range GC.
//!
//! Every catalog mutation commits through one TiKV transaction, so a CDC
//! watcher observes the metadata row at the exact commit timestamp that orders
//! it against concurrent DML. Each mutation also advances `SYS_SCHEMA_VER` and
//! appends `SYS_SCHEMA_DIFF`, then waits for every live `SYS_NODE_LEASE` to
//! report the new version before the next phase starts.

mod error;
mod executor;
mod gc;
mod job;

pub use error::{Error, Result};
pub use executor::{
  AddColumnReport, BackfillJob, CreateIndexReport, DdlCall, DdlExecutor, DdlOutcome,
  FlashbackOutcome, FlashbackTarget, RegionFlashbackHook, ResetTableByte, SchemaValidator,
  load_table,
};
pub use gc::{
  GcAdvance, GcQueue, GcRange, GcRun, GcTask, persist_gc_task, physical_range_li, scope_range_li,
  table_range, validate_range,
};
use hipstr::LocalHipStr;
pub use job::{
  DEFAULT_DDL_LEASE_MS, DEFAULT_DDL_SHARD_CNT, DdlJob, DdlJobState, DdlKind, DdlQueue,
  MAX_DDL_SHARD_CNT, ShardLease, shard_of,
};

/// Metrics label of one internal DDL request; such work is not billed.
pub(crate) const INTERNAL_DDL_SOURCE: LocalHipStr<'static> = LocalHipStr::borrowed("internal_ddl");

/// Metrics label of the schema convergence scan; not a backfill request.
pub(crate) const INTERNAL_SCHEMA_SOURCE: LocalHipStr<'static> =
  LocalHipStr::borrowed("internal_schema");
