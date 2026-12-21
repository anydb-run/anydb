//! Cross-core parallel execution support for single-thread-per-core workers.

mod agg;
mod bus;
mod hash_join;
mod plan;
mod shard;
mod wire;

pub use agg::PARALLEL_MIN_ROWS;
pub(crate) use agg::{ChunkStatus, ParallelAggRun};
pub use bus::{PARALLEL_QUEUE_CAP, ParallelClient, ParallelEndpoint, ParallelWorker};
pub(crate) use bus::{ParallelJob, ParallelReply};
pub(crate) use hash_join::{JoinShuffleMode, ParallelJoinDesc, ParallelJoinRun};
pub(crate) use plan::{SendScalar, build_desc, build_predicate, build_scalar};
pub(crate) use shard::shard_row_li;
pub use shard::{ScanRange, shard_scan_ranges};
pub(crate) use wire::{WireChunk, decode_groups, encode_groups};

/// Spawns the request service of one SQL worker on the current core.
pub fn spawn_worker(worker: ParallelWorker) {
  drop(hio::spawn_local(agg::run_worker(worker)));
}
