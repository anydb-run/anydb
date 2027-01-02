//! Coordinator scheduler submitting plans, reclaiming expired leases, and committing results.

use core::future::Future;
use std::collections as std_col;

use anydb_kv_compact_spi::{
  CompactionRange, CompactionsRecord, CompactionsStore, JobTierSpec, PlanJobOpts,
};
use anydb_kv_format::FilterKeyDomain;
use anydb_spi_compact::{
  CompactErr, CompactResult, CompactScheduler, CompactionJob, CompactionJobState,
  CompactionManifestFence, PublishedManifestProof, SstId,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{Epoch, JobId};
use ihash::{HashMap, HashMapExt};

use crate::{
  planner::{CompactionPlan, CompactionPlanner, LevelSnapshot, SchedPolicy, SstMeta},
  subcompact::{
    DEFAULT_MAX_OUTPUT_SST_BYTES, SubcompactCfg, clamp_output_bytes, split_subcompactions,
  },
  tier::TierPolicy,
};

/// Coordinator-side driver writing scheduled jobs and committing finished worker outputs.
pub struct CompactionScheduler<B> {
  store: CompactionsStore<B>,
  planner: CompactionPlanner,
  max_output_bytes: u64,
}

impl<B: ObjStore> CompactionScheduler<B> {
  /// Constructs a scheduler bound to `store`, `policy`, and the shard's verified key `domain`.
  pub fn new(store: CompactionsStore<B>, policy: SchedPolicy, domain: FilterKeyDomain) -> Self {
    let max_output_bytes = clamp_output_bytes(
      DEFAULT_MAX_OUTPUT_SST_BYTES,
      store.inner().max_stream_obj_bytes(),
    );
    Self {
      store,
      planner: CompactionPlanner::new(policy, domain),
      max_output_bytes,
    }
  }

  /// Overrides the per-output SST byte limit (`0` restores `DEFAULT_MAX_OUTPUT_SST_BYTES`),
  /// clamped to the backing store's `max_stream_obj_bytes` ceiling when bounded.
  #[must_use]
  pub fn with_max_output_bytes(mut self, max_output_bytes: u64) -> Self {
    self.set_max_output_bytes(max_output_bytes);
    self
  }

  /// Updates the per-output SST byte limit (`0` restores `DEFAULT_MAX_OUTPUT_SST_BYTES`),
  /// clamped to the backing store's `max_stream_obj_bytes` ceiling when bounded.
  pub fn set_max_output_bytes(&mut self, max_output_bytes: u64) {
    self.max_output_bytes =
      clamp_output_bytes(max_output_bytes, self.store.inner().max_stream_obj_bytes());
  }

  /// Returns the effective per-output SST byte limit applied to newly scheduled jobs.
  #[must_use]
  pub const fn max_output_bytes(&self) -> u64 {
    self.max_output_bytes
  }

  /// Uses the same physical key order as the shard engine.
  #[must_use]
  pub const fn with_key_domain(mut self, domain: FilterKeyDomain) -> Self {
    self.planner = self.planner.with_key_domain(domain);
    self
  }

  /// Attaches an authoritative MVCC `gc_safe_point` TSO watermark for bottommost folding.
  #[must_use]
  pub fn with_gc_safe_point(mut self, safe_point_ts: u64) -> Self {
    self.planner = self.planner.with_gc_safe_point(safe_point_ts);
    self
  }

  /// Updates the authoritative MVCC `gc_safe_point` TSO watermark on this scheduler.
  pub const fn set_gc_safe_point(&mut self, safe_point_ts: Option<u64>) {
    self.planner.set_gc_safe_point(safe_point_ts);
  }

  /// Borrows the underlying coordination store.
  pub fn store(&self) -> &CompactionsStore<B> {
    &self.store
  }

  async fn submit_plan(
    &self,
    plan: CompactionPlan,
    tier_spec: Option<JobTierSpec>,
    fence: CompactionManifestFence,
    now_ms: u64,
  ) -> CompactResult<CompactionJob> {
    let max_output_bytes = clamp_output_bytes(
      self.max_output_bytes,
      self.store.inner().max_stream_obj_bytes(),
    );
    self
      .store
      .plan_job_at_safe_point(
        PlanJobOpts {
          shard: self.store.shard(),
          input_sst_li: plan.input_sst_li,
          target_level: plan.target_level,
          fence,
          tier_spec: tier_spec.or_else(|| self.planner.job_tier(plan.target_level, None)),
          key_range: CompactionRange::full(),
          max_output_bytes,
          can_drop_tombstones: plan.can_drop_tombstones,
          input_level_li: plan.input_level_li,
          now_ms,
        },
        plan.gc_safe_point_ts,
      )
      .await
  }

  /// Plans and submits a compaction job when `snap` exceeds policy thresholds.
  ///
  /// Passes in-flight SSTs into overlap expansion so conflicting overlapping plans are skipped
  /// rather than scheduled without their overlapping dependencies.
  pub async fn maybe_schedule(
    &self,
    snap: &LevelSnapshot,
    now_ms: u64,
  ) -> CompactResult<Option<CompactionJob>> {
    validate_sst_bounds(&snap.sst_li, self.planner.domain())?;
    let rec = self.store.load_record().await?;
    let in_flight = collect_in_flight_ssts(&rec.state.job_li);
    let settled_watermarks = collect_settled_watermarks(&rec, self.planner.max_level());
    let Some(plan) = self.planner.plan_with_watermarks(
      snap,
      &in_flight,
      self.planner.gc_safe_point(),
      &settled_watermarks,
    ) else {
      return Ok(None);
    };
    let job = self
      .submit_plan(plan, None, rec.state.manifest_fence, now_ms)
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

  /// Publishes standalone jobs only. Grouped outputs require [`Self::commit_subcompaction_group`].
  ///
  /// Every standalone `Compacted` job is passed to `publish_manifest(job, base_ver)` with its immutable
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
    let rec = self.store.load_record().await?;
    let grouped: std_col::BTreeSet<_> = rec
      .job_ext_li
      .iter()
      .filter(|ext| ext.group_id.is_some())
      .map(|ext| ext.job_id)
      .collect();
    let ready_li: Vec<CompactionJob> = rec
      .state
      .job_li
      .into_iter()
      .filter(|j| j.state == CompactionJobState::Compacted && !grouped.contains(&j.id))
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

  async fn confirmed_stale_ver(&self, base_ver: u64) -> CompactResult<Option<u64>> {
    let latest = self.store.load_state().await?;
    let cur_ver = latest.manifest_fence.manifest_ver;
    Ok((cur_ver > base_ver).then_some(cur_ver))
  }

  async fn discard_if_confirmed_stale(
    &self,
    job_id: JobId,
    job_epoch: Epoch,
    base_ver: u64,
    now_ms: u64,
  ) -> CompactResult<bool> {
    let Some(cur_ver) = self.confirmed_stale_ver(base_ver).await? else {
      return Ok(false);
    };
    let reason = format!("stale manifest baseline: current {cur_ver}, planned {base_ver}");
    self
      .store
      .discard_stale_compacted_job(job_id, job_epoch, &reason, now_ms)
      .await?;
    Ok(true)
  }

  async fn fail_group_if_confirmed_stale(
    &self,
    group_id: u64,
    base_ver: u64,
    now_ms: u64,
  ) -> CompactResult<()> {
    let Some(cur_ver) = self.confirmed_stale_ver(base_ver).await? else {
      return Ok(());
    };
    let reason = format!("stale group manifest baseline: current {cur_ver}, planned {base_ver}");
    let _ = self
      .store
      .fail_group_jobs(group_id, &reason, now_ms)
      .await?;
    Ok(())
  }

  /// Plans and submits a compaction job fixing tiered block/compression/filter metadata.
  pub async fn maybe_schedule_tiered(
    &self,
    snap: &LevelSnapshot,
    tier: &TierPolicy,
    now_ms: u64,
  ) -> CompactResult<Option<CompactionJob>> {
    validate_sst_bounds(&snap.sst_li, self.planner.domain())?;
    let rec = self.store.load_record().await?;
    let in_flight = collect_in_flight_ssts(&rec.state.job_li);
    let settled_watermarks = collect_settled_watermarks(&rec, self.planner.max_level());
    let Some((plan, tier_spec)) = self.planner.plan_tiered_with_watermarks(
      snap,
      tier,
      &in_flight,
      self.planner.gc_safe_point(),
      &settled_watermarks,
    ) else {
      return Ok(None);
    };
    let job = self
      .submit_plan(plan, Some(tier_spec), rec.state.manifest_fence, now_ms)
      .await?;
    Ok(Some(job))
  }

  /// Splits the next triggered compaction plan across non-overlapping key ranges and enqueues all
  /// sibling subcompaction jobs atomically.
  pub async fn schedule_subcompactions(
    &self,
    snap: &[SstMeta],
    sub_cfg: SubcompactCfg,
    tier: Option<&TierPolicy>,
    now_ms: u64,
  ) -> CompactResult<Option<(u64, Vec<CompactionJob>)>> {
    let planner = self.planner;
    validate_sst_bounds(snap, planner.domain())?;
    let rec = self.store.load_record().await?;
    let in_flight = collect_in_flight_ssts(&rec.state.job_li);
    let settled_watermarks = collect_settled_watermarks(&rec, planner.max_level());
    let level_snap = LevelSnapshot {
      sst_li: snap.to_vec(),
    };
    let Some(plan) = planner.plan_with_watermarks(
      &level_snap,
      &in_flight,
      planner.gc_safe_point(),
      &settled_watermarks,
    ) else {
      return Ok(None);
    };
    let manifest_fence = rec.state.manifest_fence;
    let chosen_set: std_col::BTreeSet<SstId> = plan.input_sst_li.iter().copied().collect();
    let chosen_meta: Vec<SstMeta> = snap
      .iter()
      .filter(|s| chosen_set.contains(&s.id))
      .cloned()
      .collect();
    let tier_spec = planner.job_tier(
      plan.target_level,
      tier.map(|t| t.resolve(plan.target_level)),
    );
    let stream_cap = self.store.inner().max_stream_obj_bytes();
    let effective_sub_cfg = SubcompactCfg {
      max_output_sst_bytes: if sub_cfg.max_output_sst_bytes == 0 {
        self.max_output_bytes
      } else {
        clamp_output_bytes(sub_cfg.max_output_sst_bytes, stream_cap)
      },
      ..sub_cfg
    };
    let mut specs = split_subcompactions(
      &chosen_meta,
      plan.target_level,
      effective_sub_cfg,
      tier_spec,
    );
    if specs.is_empty() {
      return Ok(None);
    }
    if let Some(cap) = stream_cap {
      for spec in &mut specs {
        spec.max_output_bytes = spec.max_output_bytes.min(cap);
      }
    }
    for spec in &mut specs {
      spec.can_drop_tombstones = !snap.iter().any(|s| {
        s.level > plan.target_level
          && spec
            .key_range
            .overlaps_sst_with_domain(&s.min_key, &s.max_key, planner.domain())
      });
    }
    let group = self
      .store
      .plan_subcompactions_at_safe_point(
        self.store.shard(),
        specs,
        manifest_fence,
        now_ms,
        planner.gc_safe_point(),
      )
      .await?;
    Ok(Some(group))
  }

  /// Atomically publishes and commits all sibling outputs of `group_id` once every partition is
  /// `Compacted`. Returns `Ok(None)` if partitions are still running or queued.
  /// A committed group replays its stored proof without publishing a second time.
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
    let job_by_id: std_col::BTreeMap<JobId, usize> = rec
      .state
      .job_li
      .iter()
      .enumerate()
      .map(|(i, j)| (j.id, i))
      .collect();
    let mut members: Vec<(u32, u32, CompactionJob)> = Vec::new();
    for ext in &rec.job_ext_li {
      if ext.group_id == Some(group_id)
        && let Some(&idx) = job_by_id.get(&ext.job_id)
      {
        members.push((ext.part_idx, ext.part_cnt, rec.state.job_li[idx].clone()));
      }
    }
    if members.is_empty() {
      return Err(CompactErr::InvalidInput(
        "subcompaction group not found".into(),
      ));
    }
    members.sort_by_key(|(idx, ..)| *idx);
    let expected_cnt = members[0].1;
    if members.len() != expected_cnt as usize
      || members.iter().enumerate().any(|(pos, (idx, cnt, j))| {
        *idx as usize != pos || *cnt != expected_cnt || j.shard != members[0].2.shard
      })
    {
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
    let committed = members
      .iter()
      .filter(|(_, _, j)| j.state == CompactionJobState::Committed)
      .count();
    if committed != 0 && committed != members.len() {
      return Err(CompactErr::InvalidInput(
        "partially committed subcompaction group".into(),
      ));
    }
    if committed == 0
      && !members
        .iter()
        .all(|(_, _, j)| j.state == CompactionJobState::Compacted)
    {
      return Ok(None);
    }

    let base_ver = members[0].2.manifest_ver;
    if let Some((_, _, bad)) = members.iter().find(|(_, _, j)| j.manifest_ver != base_ver) {
      return Err(CompactErr::ManifestVersionMismatch {
        expected: base_ver,
        actual: bad.manifest_ver,
      });
    }

    let mut input_set = std_col::BTreeSet::new();
    let mut combined_outputs = Vec::new();
    for (_, _, job) in &members {
      for &in_id in &job.input_sst_li {
        input_set.insert(in_id);
      }
      combined_outputs.extend_from_slice(&job.output_sst_li);
    }
    let anchor_job = members[0].2.clone();
    if committed != 0 {
      // Validate every sibling against the stored publication, including across epoch changes.
      let proof = PublishedManifestProof {
        job_id: anchor_job.id,
        job_epoch: anchor_job.epoch,
        shard: anchor_job.shard,
        base_manifest_ver: base_ver,
        published_manifest_ver: anchor_job
          .published_manifest_ver
          .ok_or(CompactErr::CorruptFormat)?,
        output_sst_li: combined_outputs,
      };
      return self
        .store
        .commit_subcompaction_group(group_id, proof, now_ms)
        .await
        .map(Some);
    }
    let input_sst_li: Vec<SstId> = input_set.into_iter().collect();
    let proof = match publish_manifest(anchor_job, input_sst_li, combined_outputs, base_ver).await {
      Ok(proof) => proof,
      Err(CompactErr::ManifestVersionMismatch { expected, actual }) => {
        self
          .fail_group_if_confirmed_stale(group_id, base_ver, now_ms)
          .await?;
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
        self
          .fail_group_if_confirmed_stale(group_id, base_ver, now_ms)
          .await?;
        Err(CompactErr::ManifestVersionMismatch { expected, actual })
      }
      Err(err) => Err(err),
    }
  }
}

fn validate_sst_bounds(sst_li: &[SstMeta], domain: FilterKeyDomain) -> CompactResult<()> {
  if sst_li.iter().any(|s| !s.valid_in(domain)) {
    return Err(CompactErr::InvalidInput(
      "SST metadata has min_key > max_key".into(),
    ));
  }
  Ok(())
}

fn collect_in_flight_ssts(job_li: &[CompactionJob]) -> std_col::BTreeSet<SstId> {
  let mut in_flight = std_col::BTreeSet::new();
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

fn collect_settled_watermarks(
  rec: &CompactionsRecord,
  max_level: u8,
) -> std_col::BTreeMap<SstId, u64> {
  let ext_by_job: HashMap<JobId, _> = rec.job_ext_li.iter().map(|ext| (ext.job_id, ext)).collect();
  let mut out = std_col::BTreeMap::new();
  for job in &rec.state.job_li {
    if job.state != CompactionJobState::Committed || job.target_level < max_level {
      continue;
    }
    let Some(&ext) = ext_by_job.get(&job.id) else {
      continue;
    };
    if let Some(done_sp) = ext.mvcc_safe_point(rec.state.epoch) {
      for &out_id in &job.output_sst_li {
        out
          .entry(out_id)
          .and_modify(|cur: &mut u64| *cur = (*cur).max(done_sp))
          .or_insert(done_sp);
      }
    }
  }
  out
}
