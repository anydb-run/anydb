//! Strongly-typed compaction jobs, manifest fences, progress, and GC watermarks.

use core::fmt::{Display, Formatter, Result as FmtResult};

use anydb_spi_type::{Epoch, JobId, ShardId};

use crate::error::{CompactErr, CompactResult};

/// Monotonic identifier assigned to one immutable SST object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct SstId(pub u64);

impl Display for SstId {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    Display::fmt(&self.0, f)
  }
}

/// Fencing triple binding compactor epoch, manifest version, and L0 ULID timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CompactionManifestFence {
  /// Fencing epoch owned by the active compactor.
  pub compactor_epoch: Epoch,
  /// Monotonic manifest version observed or required.
  pub manifest_ver: u64,
  /// Minimum L0 ULID millisecond timestamp in the active manifest.
  pub min_l0_ulid_ms: u64,
}

impl CompactionManifestFence {
  /// Verifies that `compactor_epoch` matches `state_epoch`.
  #[inline]
  pub const fn validate_epoch(self, state_epoch: Epoch) -> CompactResult<()> {
    if self.compactor_epoch.0 != state_epoch.0 {
      return Err(CompactErr::StaleEpoch {
        expected: state_epoch,
        actual: self.compactor_epoch,
      });
    }
    Ok(())
  }

  /// Verifies that `min_l0_ulid_ms` does not regress below `prev_min_ulid_ms`.
  #[inline]
  pub const fn validate_ulid_monotonic(self, prev_min_ulid_ms: u64) -> CompactResult<()> {
    if self.min_l0_ulid_ms < prev_min_ulid_ms {
      return Err(CompactErr::UlidRegression);
    }
    Ok(())
  }
}

/// Safety low-watermark protecting referenced WAL and manifest versions from GC.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct GcWatermark {
  /// Oldest WAL sequence still required for recovery.
  pub min_wal_seq: u64,
  /// Oldest manifest version still pinned by readers or snapshots.
  pub min_manifest_ver: u64,
}

impl GcWatermark {
  /// Verifies that `next` advances monotonically without regressing either floor.
  #[inline]
  pub const fn validate_advance(self, next: Self) -> CompactResult<()> {
    if next.min_wal_seq < self.min_wal_seq || next.min_manifest_ver < self.min_manifest_ver {
      return Err(CompactErr::WatermarkRegression);
    }
    Ok(())
  }
}

/// Lifecycle state of one compaction job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum CompactionJobState {
  /// Queued for a worker to claim.
  Submitted = 1,
  /// Actively leased to one worker.
  Running = 2,
  /// Output SSTs are durable; awaiting manifest commit.
  Compacted = 3,
  /// Output SSTs are committed into the active manifest.
  Committed = 4,
  /// Terminal failure recorded with reason text.
  Failed = 5,
}

impl CompactionJobState {
  /// Converts a raw wire tag byte into a [`CompactionJobState`].
  #[inline]
  pub const fn from_tag(tag: u8) -> Option<Self> {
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

/// Proof that a compaction job's output SSTs were durably published into the active LSM manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedManifestProof {
  /// Shard owning the published manifest.
  pub shard: ShardId,
  /// Compaction job identifier being committed.
  pub job_id: JobId,
  /// Job fencing epoch observed when compaction finished.
  pub job_epoch: Epoch,
  /// Manifest version on which the compaction job was based.
  pub base_manifest_ver: u64,
  /// Authoritative new manifest version published in object storage.
  pub published_manifest_ver: u64,
  /// Output SST identifiers included in the published manifest.
  pub output_sst_li: Vec<SstId>,
}

/// One distributed compaction job record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionJob {
  /// Unique job identifier.
  pub id: JobId,
  /// Shard owning this compaction job.
  pub shard: ShardId,
  /// Input SST identifiers to merge.
  pub input_sst_li: Vec<SstId>,
  /// Output SST identifiers produced so far.
  pub output_sst_li: Vec<SstId>,
  /// Target LSM level receiving merged output SSTs.
  pub target_level: u8,
  /// Current lifecycle state.
  pub state: CompactionJobState,
  /// Worker identifier holding the lease, if claimed.
  pub worker_id: Option<Box<str>>,
  /// Per-job fencing epoch bumped on claim and reclaim.
  pub epoch: Epoch,
  /// Manifest version captured when the job was planned.
  pub manifest_ver: u64,
  /// Authoritative manifest version recorded when the job transitioned to `Committed`.
  pub published_manifest_ver: Option<u64>,
  /// Last heartbeat timestamp in milliseconds.
  pub heartbeat_ms: u64,
  /// Failure reason when `state == Failed`.
  pub err_msg: Option<Box<str>>,
}

/// Intermediate progress payload sent during job heartbeats.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactProgress {
  /// Identifier of the running job.
  pub job_id: JobId,
  /// Input bytes processed so far.
  pub processed_byte: u64,
  /// Estimated total input bytes.
  pub total_byte: u64,
  /// Output SST identifiers written so far.
  pub output_sst_li: Vec<SstId>,
  /// Timestamp of this progress snapshot in milliseconds.
  pub updated_ms: u64,
}

/// Full compaction coordinator state without silent list truncation.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CompactState {
  /// Monotonic coordinator state version.
  pub version: u64,
  /// Active compactor fencing epoch.
  pub epoch: Epoch,
  /// Active manifest fence triple.
  pub manifest_fence: CompactionManifestFence,
  /// Next job identifier to allocate.
  pub next_job_id: u64,
  /// All tracked compaction jobs ordered by creation.
  pub job_li: Vec<CompactionJob>,
  /// Current GC safety low-watermark.
  pub watermark: GcWatermark,
}

/// Inputs for validating a compaction job's manifest publish fence and catch-up bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ManifestPublishFenceReq {
  /// Active manifest version recorded on the coordinator.
  pub cur_manifest_ver: u64,
  /// Active GC watermark manifest version floor.
  pub min_wm_ver: u64,
  /// Manifest version snapshotted when the job was planned.
  pub job_manifest_ver: u64,
  /// Base manifest version carried by the commit proof.
  pub base_manifest_ver: u64,
  /// Target manifest version published by the commit proof.
  pub published_manifest_ver: u64,
  /// Whether another retained committed job already claimed `base_manifest_ver` or `published_manifest_ver`.
  pub version_claimed: bool,
}

/// Returns whether any retained committed job outside `exclude_ids` already claims
/// `base_ver` or `pub_ver`.
#[inline]
pub fn is_publish_version_claimed<'a>(
  jobs: impl IntoIterator<Item = &'a CompactionJob>,
  exclude_ids: &[JobId],
  base_ver: u64,
  pub_ver: u64,
) -> bool {
  jobs.into_iter().any(|j| {
    !exclude_ids.contains(&j.id)
      && j.state == CompactionJobState::Committed
      && (j.published_manifest_ver == Some(pub_ver) || j.manifest_ver == base_ver)
  })
}

/// Validates manifest version equality, strict forward advance, and catch-up watermark fences.
#[inline]
pub fn validate_manifest_publish_fence(req: ManifestPublishFenceReq) -> CompactResult<()> {
  if req.base_manifest_ver != req.job_manifest_ver {
    let (expected, actual) = if req.base_manifest_ver == req.cur_manifest_ver {
      (req.cur_manifest_ver, req.job_manifest_ver)
    } else {
      (req.job_manifest_ver, req.base_manifest_ver)
    };
    return Err(CompactErr::ManifestVersionMismatch { expected, actual });
  }
  if req.published_manifest_ver <= req.base_manifest_ver {
    return Err(CompactErr::InvalidInput(
      "published_manifest_ver must advance beyond base_manifest_ver".into(),
    ));
  }
  let is_fresh_publish = req.job_manifest_ver == req.cur_manifest_ver;
  let is_catchup_publish = req.job_manifest_ver < req.cur_manifest_ver
    && req.published_manifest_ver <= req.cur_manifest_ver
    && req.published_manifest_ver > req.min_wm_ver
    && req.base_manifest_ver >= req.min_wm_ver
    && !req.version_claimed;
  if !is_fresh_publish && !is_catchup_publish {
    return Err(CompactErr::ManifestVersionMismatch {
      expected: req.cur_manifest_ver,
      actual: req.job_manifest_ver,
    });
  }
  Ok(())
}
