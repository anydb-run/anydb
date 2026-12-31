//! Stateless remote compaction execution, `anydb_kv_format` SST streaming merge, and safe GC.

mod gc;
mod gc_tracker;
mod manifest_gc;
mod runner;
mod runner_exec;
mod sst;
mod tier;
mod usage_acc;
mod wal_gc;
mod worker;

/// Single-core `!Send` wakeup signal re-exported from [`hio_sync::Notify`].
pub type LocalNotify = hio_sync::Notify;

pub use gc::{
  GcReport, LiveSstSnapshot, SafeGc, ScopeGcTracker, SweepBatchReport, SweepRound,
  load_live_sst_snapshot_from_obj, sweep_discovered_scopes_round,
};
pub use manifest_gc::{ManifestGcTracker, MetaGcSweepCtx, sweep_periodic_meta_gc_scopes};
pub use runner::{
  GcLoopCfg, LoopCfg, ScopeBatch, ScopeDiscovery, WorkerLoopEvent, discover_scope_li,
  release_worker_scope_li, run_worker_and_gc_loop, run_worker_loop, run_worker_loop_with,
};
pub use runner_exec::StagingDir;
pub use sst::{
  CompactStreamCfg, SST_MAGIC, SST_VER, sst_obj_key, stream_compact_with_tier_and_usage,
};
pub use tier::{TierCompactCfg, TierSstReport, build_sst_builder, resolve_builder_params};
pub use usage_acc::{
  BottommostSpaceAcc, KeyspacePrefixClassifier, ORD_SPACE_HEADER_LEN, OrdSpaceClassifier,
  SpaceEntryKind, SpaceKey, SpaceKeyClassifier, SpaceUsageDelta, USAGE_REPORT_MAGIC,
  USAGE_REPORT_VER, bottommost_usage_key, decode_bottommost_usage_report, decode_ord_space_key,
  encode_bottommost_usage_report, encode_ord_space_key,
};
pub use worker::{CompactionWorker, WorkerCfg, WorkerOutcome};
