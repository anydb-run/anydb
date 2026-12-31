//! Per-core `!Send` compaction scheduler trait enforcing epoch and manifest fences.

use core::future::Future;

use anydb_spi_type::{Epoch, JobId, ShardId};

use crate::{
  error::CompactResult,
  types::{
    CompactProgress, CompactState, CompactionJob, CompactionManifestFence, GcWatermark,
    PublishedManifestProof, SstId,
  },
};

/// Coordinates remote compaction jobs with mandatory fencing and monotonic watermarks.
///
/// Implementations must load full state in [`CompactScheduler::load_state`]
/// without applying a silent fixed list cap.
pub trait CompactScheduler {
  /// Plans and enqueues a new compaction job after validating `fence`.
  fn plan_jobs(
    &self,
    shard: ShardId,
    input_sst_li: Vec<SstId>,
    target_level: u8,
    fence: CompactionManifestFence,
    now_ms: u64,
  ) -> impl Future<Output = CompactResult<CompactionJob>>;

  /// Claims the earliest originally submitted pending job and bumps its epoch.
  /// Reclaiming a job preserves its original position, even for equal timestamps.
  fn claim_job(
    &self,
    worker_id: &str,
    now_ms: u64,
  ) -> impl Future<Output = CompactResult<Option<CompactionJob>>>;

  /// Refreshes worker liveness and intermediate progress under `expected_epoch`.
  fn heartbeat_job(
    &self,
    job_id: JobId,
    worker_id: &str,
    expected_epoch: Epoch,
    progress: CompactProgress,
  ) -> impl Future<Output = CompactResult<CompactionJob>>;

  /// Reclaims expired `Running` jobs back to `Submitted`, bumping their job epoch.
  fn reclaim_stale_jobs(
    &self,
    now_ms: u64,
    lease_timeout_ms: u64,
  ) -> impl Future<Output = CompactResult<Vec<JobId>>>;

  /// Marks a running job `Compacted` under `expected_epoch`.
  fn mark_compacted(
    &self,
    job_id: JobId,
    worker_id: &str,
    expected_epoch: Epoch,
    output_sst_li: Vec<SstId>,
    now_ms: u64,
  ) -> impl Future<Output = CompactResult<CompactionJob>>;

  /// Marks a running job `Failed` under `expected_epoch`.
  fn mark_failed(
    &self,
    job_id: JobId,
    worker_id: &str,
    expected_epoch: Epoch,
    reason: &str,
    now_ms: u64,
  ) -> impl Future<Output = CompactResult<CompactionJob>>;

  /// Commits a `Compacted` job only after verifying a published manifest proof.
  ///
  /// Replaying an identical proof against an already-committed job returns idempotent
  /// success without incrementing manifest or coordinator versions.
  fn commit_job(
    &self,
    proof: PublishedManifestProof,
    now_ms: u64,
  ) -> impl Future<Output = CompactResult<CompactionJob>>;

  /// Advances the GC safety low-watermark monotonically, rejecting any regression.
  fn update_gc_watermark(
    &self,
    watermark: GcWatermark,
  ) -> impl Future<Output = CompactResult<GcWatermark>>;

  /// Loads the complete coordinator state without silent truncation.
  fn load_state(&self) -> impl Future<Output = CompactResult<CompactState>>;
}
