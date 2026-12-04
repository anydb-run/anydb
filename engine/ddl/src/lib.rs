//! Online DDL: a sharded tenant queue, `O(1)` truncate/drop, zero-rewrite
//! `ADD COLUMN DEFAULT`, tiered flashback and safe-point gated range GC.
//!
//! Every catalog mutation commits through one TiKV transaction, so a CDC
//! watcher observes the metadata row at the exact commit timestamp that orders
//! it against concurrent DML.

mod error;
mod executor;
mod gc;
mod job;

pub use error::{Error, Result};
pub use executor::{
  AddColumnReport, BackfillJob, CreateIndexReport, DdlExecutor, DdlOutcome, FlashbackOutcome,
  RegionFlashbackHook, ResetTableByte, load_table,
};
pub use gc::{GcAdvance, GcQueue, GcRange, GcTask, prefix_next, table_range, validate_range};
pub use job::{
  DEFAULT_DDL_SHARD_CNT, DdlJob, DdlJobState, DdlKind, DdlQueue, MAX_DDL_SHARD_CNT, SYS_DDL_JOB,
  ShardLease, shard_of,
};
