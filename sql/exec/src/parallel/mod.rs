//! Cross-core parallel execution support for single-thread-per-core workers.

mod agg;
mod bus;
mod plan;
mod wire;

pub use agg::PARALLEL_MIN_ROWS;
pub use bus::{PARALLEL_QUEUE_CAP, ParallelClient, ParallelEndpoint, ParallelWorker};

pub(crate) use agg::{ChunkStatus, ParallelAggRun};

/// Spawns the request service of one SQL worker on the current core.
pub fn spawn_worker(worker: ParallelWorker) {
  let _ = hio::spawn_local(agg::run_worker(worker));
}
