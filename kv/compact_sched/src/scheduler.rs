//! Coordinator scheduler submitting plans, reclaiming expired leases, and committing results.

use core::future::Future;

use anydb_kv_compact_spi::CompactionsStore;
use anydb_spi_compact::{
  CompactErr, CompactResult, CompactScheduler, CompactionJob, CompactionJobState,
  PublishedManifestProof,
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
  pub async fn maybe_schedule(
    &self,
    snap: &LevelSnapshot,
    now_ms: u64,
  ) -> CompactResult<Option<CompactionJob>> {
    let Some(plan) = self.planner.plan(snap) else {
      return Ok(None);
    };
    let state = self.store.load_state().await?;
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
  /// Confirmed stale-baseline jobs are transitioned to terminal `Failed` without rewriting their
  /// original baseline so later jobs are not head-of-line blocked. Jobs that already published to
  /// the manifest (or fail with non-stale errors) remain `Compacted` for metadata catchup or retry.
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
    let mut cur_manifest_ver = state.manifest_fence.manifest_ver;
    let ready_li: Vec<CompactionJob> = state
      .job_li
      .into_iter()
      .filter(|j| j.state == CompactionJobState::Compacted)
      .collect();
    let mut committed_li = Vec::with_capacity(ready_li.len());
    for job in ready_li {
      // Pass each job's immutable planned baseline without rewriting it from earlier commits.
      let job_id = job.id;
      let job_epoch = job.epoch;
      let base_ver = job.manifest_ver;
      if base_ver < cur_manifest_ver {
        let reason = format!(
          "stale manifest baseline: current {cur_manifest_ver}, planned {base_ver}"
        );
        self
          .store
          .discard_stale_compacted_job(job_id, job_epoch, &reason, now_ms)
          .await?;
        continue;
      }

      let proof = match publish_manifest(job, base_ver).await {
        Ok(proof) => proof,
        Err(CompactErr::ManifestVersionMismatch { expected, actual }) => {
          if let Some(next_ver) = self
            .discard_if_confirmed_stale(job_id, job_epoch, base_ver, now_ms)
            .await?
          {
            cur_manifest_ver = next_ver;
            continue;
          }
          return Err(CompactErr::ManifestVersionMismatch { expected, actual });
        }
        Err(err) => return Err(err),
      };

      match self.store.commit_job(proof, now_ms).await {
        Ok(committed) => {
          if let Some(pub_ver) = committed.published_manifest_ver {
            cur_manifest_ver = cur_manifest_ver.max(pub_ver);
          }
          committed_li.push(committed);
        }
        Err(CompactErr::ManifestVersionMismatch { expected, actual }) => {
          if let Some(next_ver) = self
            .discard_if_confirmed_stale(job_id, job_epoch, base_ver, now_ms)
            .await?
          {
            cur_manifest_ver = next_ver;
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
  ) -> CompactResult<Option<u64>> {
    let latest = self.store.load_state().await?;
    let cur_ver = latest.manifest_fence.manifest_ver;
    if cur_ver <= base_ver {
      return Ok(None);
    }
    let reason = format!("stale manifest baseline: current {cur_ver}, planned {base_ver}");
    self
      .store
      .discard_stale_compacted_job(job_id, job_epoch, &reason, now_ms)
      .await?;
    Ok(Some(cur_ver))
  }
}
