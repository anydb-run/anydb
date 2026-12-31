//! Cross-core parallel execution support for single-thread-per-core workers.

mod agg;
mod agg_worker;
mod bus;
mod hash_join;
mod plan;
mod shard;
mod wire;
mod worker;

pub use agg::PARALLEL_MIN_ROWS;
pub(crate) use agg::{ChunkStatus, ParallelAggRun};
pub(crate) use bus::{PARALLEL_PIPELINE_DEPTH, ParallelJob, ParallelReply};
pub use bus::{PARALLEL_QUEUE_CAP, ParallelClient, ParallelEndpoint, ParallelWorker};
pub(crate) use hash_join::{JoinShuffleMode, ParallelJoinDesc, ParallelJoinRun};
pub(crate) use plan::{SendScalar, build_desc, build_predicate, build_scalar};
pub(crate) use shard::shard_row_li;
pub(crate) use wire::{SendChunk, decode_groups, encode_groups};

/// Spawns the request service of one SQL worker on the current core.
pub fn spawn_worker(worker: ParallelWorker) {
  drop(hio_exec::spawn_local(worker::run_worker(worker)));
}
