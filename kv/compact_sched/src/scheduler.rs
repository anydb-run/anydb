//! Coordinator scheduler submitting plans, reclaiming expired leases, and committing results.

use core::future::Future;
use std::collections::BTreeSet;

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_spi_compact::{
  CompactErr, CompactResult, CompactScheduler, CompactionJob, CompactionJobState,
  PublishedManifestProof, SstId,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{Epoch, JobId};

use crate::{
  planner::{CompactionPlanner, LevelSnapshot, SchedPolicy},
  subcompact::{KeyRangeSstMeta, SubcompactCfg, split_subcompactions},
  tier::TierPolicy,
};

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
        CompactionJobState::Submitted | CompactionJobState::Running | CompactionJobState::Compacted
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
    self
      .store
      .reclaim_stale_jobs(now_ms, lease_timeout_ms)
      .await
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

  /// Plans and submits a compaction job fixing tiered block/compression/filter metadata.
  pub async fn maybe_schedule_tiered(
    &self,
    snap: &LevelSnapshot,
    tier: &TierPolicy,
    now_ms: u64,
  ) -> CompactResult<Option<CompactionJob>> {
    let state = self.store.load_state().await?;
    let filtered = filter_in_flight_snapshot(snap, &state.job_li);
    let Some((plan, tier_spec)) = self.planner.plan_tiered(&filtered, tier) else {
      return Ok(None);
    };
    let job = self
      .store
      .plan_job_with_meta(PlanJobOpts {
        shard: self.store.shard(),
        input_sst_li: plan.input_sst_li,
        target_level: plan.target_level,
        fence: state.manifest_fence,
        tier_spec: Some(tier_spec),
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        now_ms,
      })
      .await?;
    Ok(Some(job))
  }

  /// Splits the next triggered compaction plan across non-overlapping key ranges and enqueues all
  /// sibling subcompaction jobs atomically.
  pub async fn schedule_subcompactions(
    &self,
    snap: &[KeyRangeSstMeta],
    sub_cfg: SubcompactCfg,
    tier: Option<&TierPolicy>,
    now_ms: u64,
  ) -> CompactResult<Option<(u64, Vec<CompactionJob>)>> {
    let state = self.store.load_state().await?;
    let in_flight = collect_in_flight_ssts(&state.job_li);
    let eligible: Vec<KeyRangeSstMeta> = snap
      .iter()
      .filter(|s| !in_flight.contains(&s.id))
      .cloned()
      .collect();
    let light_snap = LevelSnapshot {
      sst_li: eligible.iter().map(KeyRangeSstMeta::to_sst_meta).collect(),
    };
    let Some(plan) = self.planner.plan(&light_snap) else {
      return Ok(None);
    };
    let chosen_set: BTreeSet<SstId> = plan.input_sst_li.iter().copied().collect();
    let chosen_meta: Vec<KeyRangeSstMeta> = eligible
      .into_iter()
      .filter(|s| chosen_set.contains(&s.id))
      .collect();
    let tier_spec = tier.map(|t| t.resolve(plan.target_level));
    let specs = split_subcompactions(&chosen_meta, plan.target_level, sub_cfg, tier_spec);
    if specs.is_empty() {
      return Ok(None);
    }
    let group = self
      .store
      .plan_subcompaction_jobs(self.store.shard(), specs, state.manifest_fence, now_ms)
      .await?;
    Ok(Some(group))
  }

  /// Atomically publishes and commits all sibling outputs of `group_id` once every partition is
  /// `Compacted`. Returns `Ok(None)` if partitions are still running or queued.
  ///
  /// Passes `(anchor_job, input_sst_li, output_sst_li, base_manifest_ver)` where `anchor_job`
  /// supplies `shard`, `job_id`, and `job_epoch` for the returned [`PublishedManifestProof`].
  pub async fn commit_subcompaction_group<F, Fut>(
    &self,
    group_id: u64,
    mut publish_manifest: F,
    now_ms: u64,
  ) -> CompactResult<Option<Vec<CompactionJob>>>
  where
    F: FnMut(CompactionJob, Vec<SstId>, Vec<SstId>, u64) -> Fut,
    Fut: Future<Output = CompactResult<PublishedManifestProof>>,
  {
    let rec = self.store.load_record().await?;
    let mut members: Vec<(u32, u32, CompactionJob)> = Vec::new();
    for ext in &rec.job_ext_li {
      if ext.group_id == Some(group_id)
        && let Some(job) = rec.state.job_li.iter().find(|j| j.id == ext.job_id)
      {
        members.push((ext.part_idx, ext.part_cnt, job.clone()));
      }
    }
    if members.is_empty() {
      return Err(CompactErr::InvalidInput(
        "subcompaction group not found".into(),
      ));
    }
    members.sort_by_key(|(idx, ..)| *idx);
    let expected_cnt = members[0].1;
    if members.len() != expected_cnt as usize {
      return Err(CompactErr::InvalidInput(
        "subcompaction group partition count incomplete".into(),
      ));
    }

    if members
      .iter()
      .any(|(_, _, j)| j.state == CompactionJobState::Failed)
    {
      let _ = self
        .store
        .fail_group_jobs(group_id, "sibling subcompaction failed", now_ms)
        .await?;
      return Err(CompactErr::InvalidInput(
        "subcompaction group has failed sibling".into(),
      ));
    }
    if !members.iter().all(|(_, _, j)| {
      matches!(
        j.state,
        CompactionJobState::Compacted | CompactionJobState::Committed
      )
    }) {
      return Ok(None);
    }

    let base_ver = members[0].2.manifest_ver;
    if members.iter().any(|(_, _, j)| j.manifest_ver != base_ver) {
      return Err(CompactErr::ManifestVersionMismatch {
        expected: base_ver,
        actual: members[0].2.manifest_ver,
      });
    }

    let mut input_set = BTreeSet::new();
    let mut combined_outputs = Vec::new();
    for (_, _, job) in &members {
      for &in_id in &job.input_sst_li {
        input_set.insert(in_id);
      }
      combined_outputs.extend_from_slice(&job.output_sst_li);
    }
    let input_sst_li: Vec<SstId> = input_set.into_iter().collect();

    let anchor_job = members[0].2.clone();
    let proof = match publish_manifest(anchor_job, input_sst_li, combined_outputs, base_ver).await {
      Ok(proof) => proof,
      Err(CompactErr::ManifestVersionMismatch { expected, actual }) => {
        let latest = self.store.load_state().await?;
        if latest.manifest_fence.manifest_ver > base_ver {
          let reason = format!(
            "stale group manifest baseline: current {}, planned {base_ver}",
            latest.manifest_fence.manifest_ver
          );
          let _ = self
            .store
            .fail_group_jobs(group_id, &reason, now_ms)
            .await?;
        }
        return Err(CompactErr::ManifestVersionMismatch { expected, actual });
      }
      Err(err) => return Err(err),
    };

    match self
      .store
      .commit_subcompaction_group(group_id, proof, now_ms)
      .await
    {
      Ok(committed) => Ok(Some(committed)),
      Err(CompactErr::ManifestVersionMismatch { expected, actual }) => {
        let latest = self.store.load_state().await?;
        if latest.manifest_fence.manifest_ver > base_ver {
          let reason = format!(
            "stale group manifest baseline: current {}, planned {base_ver}",
            latest.manifest_fence.manifest_ver
          );
          let _ = self
            .store
            .fail_group_jobs(group_id, &reason, now_ms)
            .await?;
        }
        Err(CompactErr::ManifestVersionMismatch { expected, actual })
      }
      Err(err) => Err(err),
    }
  }

  /// Terminates non-terminal sibling jobs of `group_id` so `SafeGc` can reclaim orphans.
  pub async fn fail_subcompaction_group(
    &self,
    group_id: u64,
    reason: &str,
    now_ms: u64,
  ) -> CompactResult<Vec<CompactionJob>> {
    self.store.fail_group_jobs(group_id, reason, now_ms).await
  }
}

fn collect_in_flight_ssts(job_li: &[CompactionJob]) -> BTreeSet<SstId> {
  let mut in_flight = BTreeSet::new();
  for job in job_li {
    if matches!(
      job.state,
      CompactionJobState::Submitted | CompactionJobState::Running | CompactionJobState::Compacted
    ) {
      for &id in &job.input_sst_li {
        in_flight.insert(id);
      }
    }
  }
  in_flight
}

fn filter_in_flight_snapshot(snap: &LevelSnapshot, job_li: &[CompactionJob]) -> LevelSnapshot {
  let in_flight = collect_in_flight_ssts(job_li);
  LevelSnapshot {
    sst_li: snap
      .sst_li
      .iter()
      .copied()
      .filter(|sst| !in_flight.contains(&sst.id))
      .collect(),
  }
}
