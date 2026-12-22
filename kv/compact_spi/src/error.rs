//! Error types for remote compaction coordination.

use anydb_spi_obj::ObjErr;
use thiserror::Error;

/// Failures produced by `.compactions` codec or optimistic CAS store transitions.
#[derive(Debug, Error)]
pub enum CompactErr {
  /// Another coordinator or worker committed the same next version concurrently.
  #[error("compactions cas conflict")]
  CasConflict,
  /// Referenced compaction job ID was not found in `.compactions`.
  #[error("compaction job not found")]
  NotFound,
  /// Requested state transition is invalid for the job's current status.
  #[error("invalid compaction job state")]
  InvalidState,
  /// Stored `.compactions` payload failed magic, version, bounds, or CRC32C checks.
  #[error("corrupt compactions payload")]
  CorruptFormat,
  /// Caller worker ID does not own the targeted running job.
  #[error("compaction job owned by another worker")]
  JobNotOwned,
  /// Underlying object storage error.
  #[error("object storage error: {0}")]
  Obj(#[from] ObjErr),
}

/// Convenience result alias for compaction coordination calls.
pub type CompactResult<T> = Result<T, CompactErr>;
