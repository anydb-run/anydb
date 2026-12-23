//! Error types for remote compaction scheduling and fencing.

use core::mem::size_of;

use anydb_spi_type::{Epoch, JobId};
use thiserror::Error;

/// Failures produced by compaction planning, lease fencing, watermark, or commit calls.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CompactErr {
  /// Request carried an epoch that does not match the active fencing epoch.
  #[error("stale epoch: expected {expected}, actual {actual}")]
  StaleEpoch {
    /// Expected active epoch.
    expected: Epoch,
    /// Stale or mismatched epoch presented by caller.
    actual: Epoch,
  },
  /// Manifest version presented did not match the expected active version.
  #[error("manifest version mismatch: expected {expected}, actual {actual}")]
  ManifestVersionMismatch {
    /// Expected active manifest version.
    expected: u64,
    /// Manifest version presented by caller.
    actual: u64,
  },
  /// Proposed GC watermark regressed below the current safety floor.
  #[error("gc watermark regression")]
  WatermarkRegression,
  /// Optimistic CAS write conflicted with a concurrent version update.
  #[error("compactions cas conflict")]
  CasConflict,
  /// Persisted `.compactions` or SST payload failed format or checksum checks.
  #[error("corrupt compactions format")]
  CorruptFormat,
  /// Attempted to commit a job that is already committed.
  #[error("duplicate compaction commit")]
  DuplicateCommit,
  /// Proposed minimum L0 ULID timestamp regressed monotonically.
  #[error("l0 ulid timestamp regression")]
  UlidRegression,
  /// Referenced compaction job does not exist.
  #[error("compaction job not found: {0}")]
  JobNotFound(JobId),
  /// Caller worker does not own the targeted job lease.
  #[error("compaction job not owned by worker")]
  NotOwned,
  /// Request argument or state transition violated contract rules.
  #[error("invalid compaction input: {0}")]
  InvalidInput(Box<str>),
  /// Scheduler backend is temporarily unavailable or hung.
  #[error("compaction scheduler unavailable: {0}")]
  Unavailable(Box<str>),
  /// Unexpected internal scheduler failure.
  #[error("compaction internal error: {0}")]
  Internal(Box<str>),
}

/// Convenience result alias for compaction scheduler operations.
pub type CompactResult<T> = Result<T, CompactErr>;

const _: () = assert!(size_of::<CompactErr>() <= 24);
