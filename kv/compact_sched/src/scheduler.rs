//! Coordinator scheduler submitting plans, reclaiming expired leases, and committing results.

use core::future::Future;

use anydb_kv_compact_spi::CompactionsStore;
use anydb_spi_compact::{
  CompactResult, CompactScheduler, CompactionJob, CompactionJobState, PublishedManifestProof,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::JobId;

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
    let mut manifest_ver = state.manifest_fence.manifest_ver;
    let ready_li: Vec<CompactionJob> = state
      .job_li
      .into_iter()
      .filter(|j| j.state == CompactionJobState::Compacted)
      .collect();
    let mut committed_li = Vec::with_capacity(ready_li.len());
    for job in ready_li {
      let proof = publish_manifest(job, manifest_ver).await?;
      let committed = self.store.commit_job(proof, now_ms).await?;
      manifest_ver = committed.published_manifest_ver.unwrap_or(manifest_ver);
      committed_li.push(committed);
    }
    Ok(committed_li)
  }
}
