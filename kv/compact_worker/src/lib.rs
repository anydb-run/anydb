//! Stateless remote compaction execution, `anydb_kv_format` SST streaming merge, and safe GC.

mod gc;
mod runner;
mod sst;
mod worker;

/// Single-core `!Send` wakeup signal re-exported from [`hio_sync::Notify`].
pub type LocalNotify = hio_sync::Notify;

pub use gc::{GcReport, SafeGc};
pub use runner::{LoopCfg, discover_scope_li, release_worker_scope_li, run_worker_loop};
pub use sd_reload::{DrainFut, DrainGate, DrainGuard};
pub use sst::{SST_MAGIC, SST_VER, SstEntry, decode_sst, encode_sst, merge_sst_li, sst_obj_key};
pub use worker::{CompactionWorker, WorkerCfg, WorkerOutcome};
