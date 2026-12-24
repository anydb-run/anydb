//! Coordinator scheduler submitting plans, reclaiming expired leases, and committing results.

use core::future::Future;
use std::collections::BTreeSet;

use anydb_kv_compact_spi::CompactionsStore;
use anydb_spi_compact::{
  CompactErr, CompactResult, CompactScheduler, CompactionJob, CompactionJobState,
  PublishedManifestProof, SstId,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{Epoch, JobId};

use crate::planner::{CompactionPlanner, LevelSnapshot, SchedPolicy};

/// Coordinator-side driver writing scheduled jobs and committing finished worker outputs.
pub struct CompactionScheduler<B> {
  store: CompactionsStore<B>,
  planner: CompactionPlanner,
}

impl<B: ObjStore> CompactionScheduler<B> {
  /// Constructs a scheduler bound to `store` and `policy`.
  pub fn new(store: CompactionsStore<B>, policy: SchedPolicy) -> Self {
    Self {
      store,
      planner: CompactionPlanner::new(policy),
    }
  }

  /// Borrows the underlying coordination store.
  pub fn store(&self) -> &CompactionsStore<B> {
    &self.store
  }

  /// Plans and submits a compaction job when `snap` exceeds policy thresholds.
  ///
  /// Excludes SSTs already referenced by active (`Submitted`, `Running`, or `Compacted`) jobs so
  /// repeated scheduling ticks do not emit duplicate overlapping jobs.
  pub async fn maybe_schedule(
    &self,
    snap: &LevelSnapshot,
    now_ms: u64,
  ) -> CompactResult<Option<CompactionJob>> {
    let state = self.store.load_state().await?;
    let mut in_flight: BTreeSet<SstId> = BTreeSet::new();
    for job in &state.job_li {
      if matches!(
        job.state,
        CompactionJobState::Submitted
          | CompactionJobState::Running
          | CompactionJobState::Compacted
      ) {
        for &id in &job.input_sst_li {
          in_flight.insert(id);
        }
      }
    }
    let filtered = LevelSnapshot {
      sst_li: snap
        .sst_li
        .iter()
        .copied()
        .filter(|sst| !in_flight.contains(&sst.id))
        .collect(),
    };
    let Some(plan) = self.planner.plan(&filtered) else {
      return Ok(None);
    };
    let job = self
      .store
      .plan_jobs(
        self.store.shard(),
        plan.input_sst_li,
        plan.target_level,
        state.manifest_fence,
        now_ms,
      )
      .await?;
    Ok(Some(job))
  }

  /// Reclaims running jobs whose worker lease expired before `now_ms`.
  pub async fn reclaim_expired(
    &self,
    now_ms: u64,
    lease_timeout_ms: u64,
  ) -> CompactResult<Vec<JobId>> {
    self.store.reclaim_stale_jobs(now_ms, lease_timeout_ms).await
  }

  /// Commits a single compaction job with a published manifest proof.
  pub async fn commit_job(
    &self,
    proof: PublishedManifestProof,
    now_ms: u64,
  ) -> CompactResult<CompactionJob> {
    self.store.commit_job(proof, now_ms).await
  }

  /// Publishes manifests for all `Compacted` jobs and commits them only after receiving proofs.
  ///
  /// Every `Compacted` job is passed to `publish_manifest(job, base_ver)` with its immutable
  /// planned baseline so already-published jobs can catch up metadata even after newer plans
  /// advance `manifest_fence`. Confirmed stale-baseline jobs (when `publish_manifest` or
  /// `commit_job` reports `ManifestVersionMismatch` against a newer coordinator fence) transition
  /// to terminal `Failed`, while transient errors leave jobs `Compacted` for retry.
  pub async fn commit_ready<F, Fut>(
    &self,
    mut publish_manifest: F,
    now_ms: u64,
  ) -> CompactResult<Vec<CompactionJob>>
  where
    F: FnMut(CompactionJob, u64) -> Fut,
    Fut: Future<Output = CompactResult<PublishedManifestProof>>,
  {
    let state = self.store.load_state().await?;
    let ready_li: Vec<CompactionJob> = state
      .job_li
      .into_iter()
      .filter(|j| j.state == CompactionJobState::Compacted)
      .collect();
    let mut committed_li = Vec::with_capacity(ready_li.len());
    for job in ready_li {
      // Pass each job's immutable planned baseline without rewriting it or skipping verification.
      let job_id = job.id;
      let job_epoch = job.epoch;
      let base_ver = job.manifest_ver;

      let proof = match publish_manifest(job, base_ver).await {
        Ok(proof) => proof,
        Err(CompactErr::ManifestVersionMismatch { expected, actual }) => {
          if self
            .discard_if_confirmed_stale(job_id, job_epoch, base_ver, now_ms)
            .await?
          {
            continue;
          }
          return Err(CompactErr::ManifestVersionMismatch { expected, actual });
        }
        Err(err) => return Err(err),
      };

      match self.store.commit_job(proof, now_ms).await {
        Ok(committed) => committed_li.push(committed),
        Err(CompactErr::ManifestVersionMismatch { expected, actual }) => {
          if self
            .discard_if_confirmed_stale(job_id, job_epoch, base_ver, now_ms)
            .await?
          {
            continue;
          }
          return Err(CompactErr::ManifestVersionMismatch { expected, actual });
        }
        Err(err) => return Err(err),
      }
    }
    Ok(committed_li)
  }

  async fn discard_if_confirmed_stale(
    &self,
    job_id: JobId,
    job_epoch: Epoch,
    base_ver: u64,
    now_ms: u64,
  ) -> CompactResult<bool> {
    let latest = self.store.load_state().await?;
    let cur_ver = latest.manifest_fence.manifest_ver;
    if cur_ver <= base_ver {
      return Ok(false);
    }
    let reason = format!("stale manifest baseline: current {cur_ver}, planned {base_ver}");
    self
      .store
      .discard_stale_compacted_job(job_id, job_epoch, &reason, now_ms)
      .await?;
    Ok(true)
  }
}
