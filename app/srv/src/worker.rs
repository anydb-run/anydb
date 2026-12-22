//! Compile-time worker engine wiring for per-core daemon loops.

#[cfg(feature = "worker_workerd")]
pub use anydb_worker_workerd::WorkerdEngine;
#[cfg(feature = "worker_workerd")]
use anydb_worker_spi::{WorkerHost, WorkerResult};

/// Returns whether the offline mock worker engine was compiled in.
#[cfg(feature = "worker_mock")]
pub const fn mock_enabled() -> bool {
  true
}

/// Returns whether the embedded workerd engine was compiled in.
#[cfg(feature = "worker_workerd")]
pub const fn workerd_enabled() -> bool {
  true
}

/// Returns whether the embedded workerd engine was compiled in.
#[cfg(not(feature = "worker_workerd"))]
pub const fn workerd_enabled() -> bool {
  false
}

/// Constructs a per-core embedded workerd engine bound to `host`.
#[cfg(feature = "worker_workerd")]
pub fn new_workerd_engine<H>(host: &H, memory_budget: u64, max_workers: usize) -> WorkerResult<WorkerdEngine<H>>
where
  H: WorkerHost + 'static,
  H::Stream: 'static,
{
  WorkerdEngine::new(host, memory_budget, max_workers)
}
