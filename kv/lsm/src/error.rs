//! Error types for the object-store-backed LSM engine.

use anydb_kv_format::FormatErr;
use anydb_obj_api::Epoch;
use thiserror::Error;

/// Compact LSM error (`<= 96` bytes).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum LsmErr {
  /// Write or open rejected because a newer shard owner fenced this epoch.
  #[error("shard fenced: expected >= {expected}, actual {actual}")]
  Fenced {
    /// Minimum epoch accepted by object storage.
    expected: Epoch,
    /// Stale epoch held by this engine instance.
    actual: Epoch,
  },
  /// SST, filter, WAL, or Manifest format error.
  #[error(transparent)]
  Format(#[from] FormatErr),
  /// Underlying object store error.
  #[error("object store error: {0}")]
  Obj(Box<str>),
  /// Underlying hybrid cache error.
  #[error("hybrid cache error: {0}")]
  Cache(Box<str>),
  /// Invalid engine configuration.
  #[error("invalid lsm config: {0}")]
  InvalidCfg(Box<str>),
}

/// Convenience result alias for LSM operations.
pub type LsmResult<T> = Result<T, LsmErr>;
