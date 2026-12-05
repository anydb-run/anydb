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
  /// A poll returned a watermark below the previously emitted one.
  #[error("cdc resolved timestamp regressed from {prev} to {next}")]
  ResolvedTsRegressed {
    /// Last emitted resolved timestamp.
    prev: u64,
    /// Regressed watermark returned by the source.
    next: u64,
  },
  /// The pipeline or its sink cancelled the operation.
  #[error("cdc pipeline was aborted")]
  Aborted,
  /// A service safe point was requested with a negative or zero lease.
  #[error("cdc safe point ttl must be positive")]
  InvalidSafePointTtl,
  /// A safe point lags behind the GC bound and would not pin the history.
  #[error("cdc safe point {requested} is behind the GC bound {min_safe_point}")]
  SafePointBehindGc {
    /// Requested barrier timestamp.
    requested: u64,
    /// Minimum safe point PD already enforces.
    min_safe_point: u64,
  },
  /// A safe point cannot be installed before any change was emitted.
  #[error("cdc safe point cannot be zero")]
  ZeroSafePoint,
  /// A registration does not protect the pipeline's keyspace and slot.
  #[error("cdc safe point registration does not match the pipeline keyspace")]
  SafePointMismatch,
  /// A service identifier does not carry the expected keyspace namespace.
  #[error("cdc service id is not namespaced by the configured keyspace")]
  InvalidServiceId,
}

/// Result alias shared by the CDC pipeline.
pub type Result<T> = result::Result<T, Error>;
