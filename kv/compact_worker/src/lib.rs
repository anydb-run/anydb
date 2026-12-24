//! Stateless remote compaction execution, `ASST` v1 merge, and safe GC.

mod drain;
mod gc;
mod runner;
mod sst;
mod worker;

pub use drain::{DrainFut, DrainGate, DrainGuard, LocalNotify};
pub use gc::{GcReport, SafeGc};
pub use runner::{LoopCfg, discover_scope_li, release_worker_scope_li, run_worker_loop};
pub use sst::{SST_MAGIC, SST_VER, SstEntry, decode_sst, encode_sst, merge_sst_li, sst_obj_key};
pub use worker::{CompactionWorker, WorkerCfg, WorkerOutcome};
