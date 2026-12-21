//! Stateless remote compaction execution, `ASST` v1 merge, and safe GC.

mod gc;
mod sst;
mod worker;

pub use gc::{GcReport, SafeGc};
pub use sst::{SST_MAGIC, SST_VER, SstEntry, decode_sst, encode_sst, merge_sst_li, sst_obj_key};
pub use worker::{CompactionWorker, WorkerCfg, WorkerOutcome};
