//! Error types for the object-store-backed LSM engine.

use core::mem::size_of;

use anydb_kv_format::FormatErr;
use anydb_spi_type::Epoch;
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
  /// Scan range bounds are inverted (`start > end`).
  #[error("invalid scan range: start exceeds end")]
  InvalidRange,
  /// Remote manifest version conflicted during CAS publication.
  #[error("manifest conflict at version {version}")]
  ManifestConflict {
    /// Conflicting manifest generation / version identifier.
    version: u64,
  },
  /// WAL replay encountered a gap or out-of-order sequence number.
  #[error("wal sequence mismatch: expected {expected}, actual {actual}")]
  WalSequence {
    /// Next contiguous sequence number expected.
    expected: u64,
    /// Actual sequence number observed in the segment.
    actual: u64,
  },
  /// Engine has been gracefully closed and rejects new writes.
  #[error("lsm engine is closed")]
  Closed,
  /// Engine observed an uncertain durable write state and requires a fenced reopen.
  #[error("lsm engine has uncertain durable state; fenced reopen required")]
  Uncertain,
}

const _: () = assert!(size_of::<LsmErr>() <= 96);

/// Convenience result alias for LSM operations.
pub type LsmResult<T> = Result<T, LsmErr>;
