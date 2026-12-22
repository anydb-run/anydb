//! Types describing remote compaction jobs, GC watermarks, and versioned state.

use std::fmt::{Display, Formatter, Result as FmtResult};

use anydb_spi_obj::Epoch;

use crate::error::{CompactErr, CompactResult};

/// Monotonic identifier assigned to one compaction job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct CompactionId(pub u64);

impl Display for CompactionId {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    write!(f, "{}", self.0)
  }
}

/// Monotonic identifier assigned to one immutable SST object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct SstId(pub u64);

impl Display for SstId {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    write!(f, "{}", self.0)
  }
}

/// Explicit lifecycle state of a compaction job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum CompactionStatus {
  /// Queued for any stateless worker to claim.
  Submitted = 1,
  /// Claimed by one active worker that must emit periodic heartbeats.
  Running = 2,
  /// Output SSTs are durably written; awaiting coordinator manifest commit.
  Compacted = 3,
  /// Coordinator has committed the output SSTs into the active manifest.
  Committed = 4,
  /// Terminal failure recorded with an error summary.
  Failed = 5,
}

impl CompactionStatus {
  /// Converts an explicit wire tag into a lifecycle status.
  pub fn from_tag(tag: u8) -> Option<Self> {
    match tag {
      1 => Some(Self::Submitted),
      2 => Some(Self::Running),
      3 => Some(Self::Compacted),
      4 => Some(Self::Committed),
      5 => Some(Self::Failed),
      _ => None,
    }
  }
}

/// One distributed compaction job entry persisted in `.compactions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionJob {
  /// Unique job identifier within the shard scope.
  pub id: CompactionId,
  /// Logical shard scope owning this compaction.
  pub scope: Box<str>,
  /// Input SST IDs to merge.
  pub input_sst_li: Vec<SstId>,
  /// Output SST IDs produced so far (persisted on heartbeats and completion).
  pub output_sst_li: Vec<SstId>,
  /// Target LSM level receiving the merged SSTs.
  pub target_level: u8,
  /// Current job state.
  pub status: CompactionStatus,
  /// Worker ID holding the active lease, if any.
  pub worker_id: Option<Box<str>>,
  /// Fencing epoch carried when the job was last updated.
  pub epoch: Epoch,
  /// Last observed heartbeat timestamp in Unix milliseconds.
  pub heartbeat_ms: u64,
  /// Short failure description when `status == Failed`.
  pub err_msg: Option<Box<str>>,
}

/// Safety floor protecting referenced WAL and SST objects from premature GC.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GcWatermark {
  /// Oldest WAL sequence still required for recovery.
  pub min_wal_seq: u64,
  /// Oldest manifest version pinned by an active snapshot or reader.
  pub min_manifest_ver: u64,
  /// Explicit SST IDs pinned by active readers or in-flight compactions.
  pub protected_sst_li: Vec<SstId>,
}

impl GcWatermark {
  /// Verifies that `next` advances monotonically without regressing either floor.
  #[inline]
  pub const fn validate_advance(&self, next: &Self) -> CompactResult<()> {
    if next.min_wal_seq < self.min_wal_seq || next.min_manifest_ver < self.min_manifest_ver {
      return Err(CompactErr::WatermarkRegression);
    }
    Ok(())
  }
}

/// Full versioned `.compactions` state persisted atomically in object storage.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CompactionsState {
  /// Monotonic state version (`0` before the first persisted record).
  pub version: u64,
  /// Next compaction job ID to allocate.
  pub next_job_id: u64,
  /// Tracked compaction jobs ordered by submission.
  pub job_li: Vec<CompactionJob>,
  /// Current GC safety low-watermark.
  pub watermark: GcWatermark,
}
