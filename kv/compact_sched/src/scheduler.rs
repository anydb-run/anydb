//! Coordinator scheduler submitting plans, reclaiming expired leases, and committing results.

use anydb_kv_compact_spi::{
  CompactResult, CompactionId, CompactionJob, CompactionStatus, CompactionsStore,
};
use anydb_obj_api::ObjStore;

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
    let job = self
      .store
      .submit_job(plan.input_sst_li, plan.target_level, now_ms)
      .await?;
    Ok(Some(job))
  }

  /// Reclaims running jobs whose worker lease expired before `now_ms`.
  pub async fn reclaim_expired(
    &self,
    now_ms: u64,
    lease_timeout_ms: u64,
  ) -> CompactResult<Vec<CompactionId>> {
    self.store.reclaim_stale_jobs(now_ms, lease_timeout_ms).await
  }

  /// Commits all jobs currently in `Compacted` status into `Committed`.
  pub async fn commit_ready(&self) -> CompactResult<Vec<CompactionJob>> {
    let state = self.store.load_latest().await?;
    let ready_id_li: Vec<CompactionId> = state
      .job_li
      .iter()
      .filter(|j| j.status == CompactionStatus::Compacted)
      .map(|j| j.id)
      .collect();
    let mut committed_li = Vec::with_capacity(ready_id_li.len());
    for job_id in ready_id_li {
      committed_li.push(self.store.commit_job(job_id).await?);
    }
    Ok(committed_li)
  }
}
