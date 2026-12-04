//! Failures raised by the shared CDC pipeline.

use std::result;

use hio_mesh::MeshError;
use thiserror::Error;

/// Failure of one CDC pipeline, safe-point or watch operation.
#[derive(Debug, Error)]
pub enum Error {
  /// TiKV CDC transport or keyspace failure.
  #[error(transparent)]
  Kv(#[from] anydb_kv::KvError),
  /// Shared base-layer failure returned by a replication sink.
  #[error(transparent)]
  Base(#[from] anydb_base::Error),
  /// Cross-core mesh queue or wake failure.
  #[error(transparent)]
  Mesh(#[from] MeshError),
  /// The ordered spill buffer cannot hold another uncommitted change.
  #[error("cdc spill buffer reached its {cap}-change capacity")]
  SpillOverflow {
    /// Configured spill capacity.
    cap: usize,
  },
  /// A poll returned a watermark below the previously emitted one.
  #[error("cdc resolved timestamp regressed from {prev} to {next}")]
  ResolvedTsRegressed {
    /// Last emitted resolved timestamp.
    prev: u64,
    /// Regressed watermark returned by the source.
    next: u64,
  },
  /// A service safe point was requested with a negative or zero lease.
  #[error("cdc safe point ttl must be positive")]
  InvalidSafePointTtl,
  /// A service identifier does not carry the expected keyspace namespace.
  #[error("cdc service id is not namespaced by the configured keyspace")]
  InvalidServiceId,
  /// No watch event was queued for the requested core.
  #[error("watch queue is empty")]
  WatchEmpty,
}

/// Result alias shared by the CDC pipeline.
pub type Result<T> = result::Result<T, Error>;
