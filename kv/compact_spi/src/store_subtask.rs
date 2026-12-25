//! Subcompaction, tiered metadata, incremental checkpoint, and atomic group-commit operations on
//! [`CompactionsStore`].

use std::collections::{BTreeMap, BTreeSet};

use anydb_spi_compact::{
  CompactErr, CompactProgress, CompactResult, CompactionJob, CompactionJobState,
  CompactionManifestFence, PublishedManifestProof, SstId,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{Epoch, JobId, ShardId};

use crate::{
  codec::CompactionsRecord,
  store::{CompactionsStore, find_owned_running, validate_manifest_publish_fence},
  subtask::{
    CompactionRange, JobExtMeta, JobTierSpec, SubcompactionCheckpoint, SubcompactionPlanSpec,
  },
};

const TERMINAL_AUDIT_WINDOW: usize = 64;

/// Input parameters for [`CompactionsStore::plan_job_with_meta`].
#[derive(Debug, Clone)]
pub struct PlanJobOpts {
  /// Shard owning the compaction job.
  pub shard: ShardId,
  /// Input SST identifiers to merge.
  pub input_sst_li: Vec<SstId>,
  /// Target LSM level receiving output SSTs.
  pub target_level: u8,
  /// Required manifest/epoch fence bounds.
  pub fence: CompactionManifestFence,
  /// Optional tiered SST encoding and filter policy metadata.
  pub tier_spec: Option<JobTierSpec>,
  /// Half-open user key interval owned by this job.
  pub key_range: CompactionRange,
  /// Per-output SST byte quota (`0` = single SST).
  pub max_output_bytes: u64,
  /// Whether tombstones may be dropped (proven free of deeper overlapping SSTs at plan time).
  pub can_drop_tombstones: bool,
  /// Authoritative `(level, sst_id)` metadata for inputs.
  pub input_level_li: Vec<(u8, SstId)>,
  /// Submission timestamp in milliseconds.
  pub now_ms: u64,
}

impl<B: ObjStore> CompactionsStore<B> {
  /// Loads optional extended metadata (`key_range`, `tier_spec`, `checkpoint`) for `job_id`.
  pub async fn load_job_ext(&self, job_id: JobId) -> CompactResult<Option<JobExtMeta>> {
    let (_, rec) = self.load_record_with_obj_ver().await?;
    Ok(rec.job_ext_li.into_iter().find(|e| e.job_id == job_id))
  }

  /// Plans and enqueues a single job carrying explicit [`JobTierSpec`], [`CompactionRange`], and
  /// incremental output quota.
  pub async fn plan_job_with_meta(&self, opts: PlanJobOpts) -> CompactResult<CompactionJob> {
    if opts.input_sst_li.is_empty() {
      return Err(CompactErr::InvalidInput(
        "input_sst_li must not be empty".into(),
      ));
    }
    opts.key_range.validate()?;
    let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
    validate_plan_fence(&rec.state.epoch, &rec.state.manifest_fence, opts.fence)?;

    let id = JobId::new(rec.state.next_job_id)
      .ok_or_else(|| CompactErr::Internal("job id exhausted".into()))?;
    rec.state.next_job_id = rec.state.next_job_id.saturating_add(1);
    rec.state.manifest_fence = opts.fence;

    let job = CompactionJob {
      id,
      shard: opts.shard,
      input_sst_li: opts.input_sst_li,
      output_sst_li: Vec::new(),
      target_level: opts.target_level,
      state: CompactionJobState::Submitted,
      worker_id: None,
      epoch: rec.state.epoch,
      manifest_ver: opts.fence.manifest_ver,
      published_manifest_ver: None,
      heartbeat_ms: opts.now_ms,
      err_msg: None,
    };
    let ver = rec.state.version;
    rec.state.job_li.push(job.clone());
    rec.job_ext_li.push(JobExtMeta {
      job_id: id,
      group_id: None,
      part_idx: 0,
      part_cnt: 1,
      key_range: opts.key_range,
      tier_spec: opts.tier_spec,
      max_output_bytes: opts.max_output_bytes,
      can_drop_tombstones: opts.can_drop_tombstones,
      input_level_li: opts.input_level_li,
      checkpoint: None,
    });
    self.commit_record_cas(ver, obj_ver, rec).await?;
    Ok(job)
  }

  /// Atomically enqueues a group of non-overlapping parallel subcompaction jobs in a single CAS.
  pub async fn plan_subcompaction_jobs(
    &self,
    shard: ShardId,
    specs: Vec<SubcompactionPlanSpec>,
    fence: CompactionManifestFence,
    now_ms: u64,
  ) -> CompactResult<(u64, Vec<CompactionJob>)> {
    if specs.is_empty() {
      return Err(CompactErr::InvalidInput(
        "subcompaction specs must not be empty".into(),
      ));
    }
    let expected_cnt = u32::try_from(specs.len())
      .map_err(|_| CompactErr::InvalidInput("too many subcompaction partitions".into()))?;
    validate_disjoint_specs(&specs, expected_cnt)?;

    let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
    validate_plan_fence(&rec.state.epoch, &rec.state.manifest_fence, fence)?;

    let group_id = rec.next_group_id.max(1);
    rec.next_group_id = group_id.saturating_add(1);
    rec.state.manifest_fence = fence;

    let mut created = Vec::with_capacity(specs.len());
    for spec in specs {
      let id = JobId::new(rec.state.next_job_id)
        .ok_or_else(|| CompactErr::Internal("job id exhausted".into()))?;
      rec.state.next_job_id = rec.state.next_job_id.saturating_add(1);
      let job = CompactionJob {
        id,
        shard,
        input_sst_li: spec.input_sst_li,
        output_sst_li: Vec::new(),
        target_level: spec.target_level,
        state: CompactionJobState::Submitted,
        worker_id: None,
        epoch: rec.state.epoch,
        manifest_ver: fence.manifest_ver,
        published_manifest_ver: None,
        heartbeat_ms: now_ms,
        err_msg: None,
      };
      rec.state.job_li.push(job.clone());
      rec.job_ext_li.push(JobExtMeta {
        job_id: id,
        group_id: Some(group_id),
        part_idx: spec.part_idx,
        part_cnt: spec.part_cnt,
        key_range: spec.key_range,
        tier_spec: spec.tier_spec,
        max_output_bytes: spec.max_output_bytes,
        can_drop_tombstones: spec.can_drop_tombstones,
        input_level_li: spec.input_level_li,
        checkpoint: None,
      });
      created.push(job);
    }

    let ver = rec.state.version;
    self.commit_record_cas(ver, obj_ver, rec).await?;
    Ok((group_id, created))
  }

  /// Atomically saves worker liveness, partial outputs, and resume cursor under `expected_epoch`.
  pub async fn checkpoint_subcompaction(
    &self,
    job_id: JobId,
    worker_id: &str,
    expected_epoch: Epoch,
    progress: CompactProgress,
    checkpoint: SubcompactionCheckpoint,
  ) -> CompactResult<CompactionJob> {
    let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
    let ver = rec.state.version;
    let updated = {
      let job = find_owned_running(&mut rec.state, job_id, worker_id, expected_epoch)?;
      job.heartbeat_ms = progress.updated_ms;
      job.output_sst_li = progress.output_sst_li;
      job.clone()
    };
    if let Some(ext) = rec.job_ext_li.iter_mut().find(|e| e.job_id == job_id) {
      ext.checkpoint = Some(checkpoint);
    } else {
      rec.job_ext_li.push(JobExtMeta {
        job_id,
        group_id: None,
        part_idx: 0,
        part_cnt: 1,
        key_range: CompactionRange::full(),
        tier_spec: None,
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: Vec::new(),
        checkpoint: Some(checkpoint),
      });
    }
    self.commit_record_cas(ver, obj_ver, rec).await?;
    Ok(updated)
  }

  /// Atomically commits all sibling subjobs of `group_id` after verifying `proof`.
  pub async fn commit_subcompaction_group(
    &self,
    group_id: u64,
    proof: PublishedManifestProof,
    now_ms: u64,
  ) -> CompactResult<Vec<CompactionJob>> {
    let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
    let ver = rec.state.version;
    let cur_manifest_ver = rec.state.manifest_fence.manifest_ver;

    let mut members: Vec<(u32, u32, JobId)> = rec
      .job_ext_li
      .iter()
      .filter(|e| e.group_id == Some(group_id))
      .map(|e| (e.part_idx, e.part_cnt, e.job_id))
      .collect();
    if members.is_empty() {
      return Err(CompactErr::InvalidInput(
        "subcompaction group has no registered jobs".into(),
      ));
    }
    members.sort_by_key(|(idx, ..)| *idx);
    let expected_cnt = members[0].1;
    if members.len() != expected_cnt as usize {
      return Err(CompactErr::InvalidInput(
        "subcompaction group partition count mismatch".into(),
      ));
    }

    let job_idx: BTreeMap<JobId, usize> = rec
      .state
      .job_li
      .iter()
      .enumerate()
      .map(|(i, j)| (j.id, i))
      .collect();

    let mut combined_outputs = Vec::new();
    let mut all_committed = true;
    let mut any_not_compacted = false;
    let mut first_id = None;
    let mut first_epoch = Epoch(0);
    for (pos, &(idx, cnt, job_id)) in members.iter().enumerate() {
      if cnt != expected_cnt || idx as usize != pos {
        return Err(CompactErr::InvalidInput(
          "subcompaction group partitions not contiguous".into(),
        ));
      }
      let &j_pos = job_idx
        .get(&job_id)
        .ok_or(CompactErr::JobNotFound(job_id))?;
      let job = &rec.state.job_li[j_pos];
      if first_id.is_none() {
        first_id = Some(job.id);
        first_epoch = job.epoch;
      }
      if job.shard != proof.shard {
        return Err(CompactErr::InvalidInput(
          "published manifest proof shard mismatch".into(),
        ));
      }
      if job.manifest_ver != proof.base_manifest_ver {
        return Err(CompactErr::ManifestVersionMismatch {
          expected: job.manifest_ver,
          actual: proof.base_manifest_ver,
        });
      }
      if job.state != CompactionJobState::Committed {
        all_committed = false;
      }
      if job.state != CompactionJobState::Compacted {
        any_not_compacted = true;
      }
      combined_outputs.extend_from_slice(&job.output_sst_li);
    }

    if first_id != Some(proof.job_id) {
      return Err(CompactErr::InvalidInput(
        "subcompaction proof job_id must match first partition".into(),
      ));
    }
    if first_epoch != proof.job_epoch {
      return Err(CompactErr::StaleEpoch {
        expected: first_epoch,
        actual: proof.job_epoch,
      });
    }
    if combined_outputs != proof.output_sst_li {
      return Err(CompactErr::InvalidInput(
        "published manifest proof output_sst_li does not match group outputs".into(),
      ));
    }

    if all_committed {
      let mut replayed = Vec::with_capacity(members.len());
      for &(_, _, job_id) in &members {
        let &j_pos = job_idx
          .get(&job_id)
          .ok_or(CompactErr::JobNotFound(job_id))?;
        let job = &rec.state.job_li[j_pos];
        if job.published_manifest_ver != Some(proof.published_manifest_ver) {
          return Err(CompactErr::ManifestVersionMismatch {
            expected: job.published_manifest_ver.unwrap_or(0),
            actual: proof.published_manifest_ver,
          });
        }
        replayed.push(job.clone());
      }
      return Ok(replayed);
    }
    if any_not_compacted {
      return Err(CompactErr::InvalidInput(
        "not all subcompactions are in Compacted state".into(),
      ));
    }
    let group_job_ids: Vec<JobId> = members.iter().map(|&(_, _, id)| id).collect();
    validate_manifest_publish_fence(
      &rec.state,
      &group_job_ids,
      proof.base_manifest_ver,
      proof.base_manifest_ver,
      proof.published_manifest_ver,
    )?;

    let mut committed = Vec::with_capacity(members.len());
    for &(_, _, job_id) in &members {
      if let Some(&j_pos) = job_idx.get(&job_id) {
        let job = &mut rec.state.job_li[j_pos];
        job.state = CompactionJobState::Committed;
        job.published_manifest_ver = Some(proof.published_manifest_ver);
        job.heartbeat_ms = now_ms;
        committed.push(job.clone());
      }
    }
    rec.state.manifest_fence.manifest_ver = cur_manifest_ver.max(proof.published_manifest_ver);
    self.commit_record_cas(ver, obj_ver, rec).await?;
    Ok(committed)
  }

  /// Marks all non-terminal sibling jobs of `group_id` as `Failed` so GC can reclaim orphans.
  pub async fn fail_group_jobs(
    &self,
    group_id: u64,
    reason: &str,
    now_ms: u64,
  ) -> CompactResult<Vec<CompactionJob>> {
    let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
    let ver = rec.state.version;
    let group_ids: BTreeSet<JobId> = rec
      .job_ext_li
      .iter()
      .filter(|e| e.group_id == Some(group_id))
      .map(|e| e.job_id)
      .collect();
    let mut failed = Vec::new();
    for job in &mut rec.state.job_li {
      if group_ids.contains(&job.id)
        && matches!(
          job.state,
          CompactionJobState::Submitted
            | CompactionJobState::Running
            | CompactionJobState::Compacted
        )
      {
        job.state = CompactionJobState::Failed;
        job.err_msg = Some(reason.into());
        job.heartbeat_ms = now_ms;
        failed.push(job.clone());
      }
    }
    if !failed.is_empty() {
      self.commit_record_cas(ver, obj_ver, rec).await?;
    }
    Ok(failed)
  }
}

pub(crate) fn prune_terminal_records(rec: &mut CompactionsRecord) {
  let mut job_group = BTreeMap::new();
  for ext in &rec.job_ext_li {
    if let Some(gid) = ext.group_id {
      job_group.insert(ext.job_id, gid);
    }
  }

  let min_wm_ver = rec.state.watermark.min_manifest_ver;
  let mut pinned_groups = BTreeSet::new();
  let mut must_keep = vec![false; rec.state.job_li.len()];
  for (idx, job) in rec.state.job_li.iter().enumerate() {
    let active = matches!(
      job.state,
      CompactionJobState::Submitted | CompactionJobState::Running | CompactionJobState::Compacted
    );
    let pinned_committed = job.state == CompactionJobState::Committed
      && job
        .published_manifest_ver
        .is_none_or(|pub_ver| min_wm_ver < pub_ver);
    if active || pinned_committed {
      must_keep[idx] = true;
      if let Some(&gid) = job_group.get(&job.id) {
        pinned_groups.insert(gid);
      }
    }
  }

  if !pinned_groups.is_empty() {
    for (idx, job) in rec.state.job_li.iter().enumerate() {
      if !must_keep[idx]
        && let Some(gid) = job_group.get(&job.id)
        && pinned_groups.contains(gid)
      {
        must_keep[idx] = true;
      }
    }
  }

  let mut audit_left = TERMINAL_AUDIT_WINDOW;
  for idx in (0..rec.state.job_li.len()).rev() {
    if !must_keep[idx] && audit_left > 0 {
      must_keep[idx] = true;
      audit_left -= 1;
    }
  }

  if must_keep.iter().any(|&k| !k) {
    let mut keep_iter = must_keep.into_iter();
    rec
      .state
      .job_li
      .retain(|_| keep_iter.next().unwrap_or(false));
  }

  let kept_ids: BTreeSet<JobId> = rec.state.job_li.iter().map(|j| j.id).collect();
  rec.job_ext_li.retain(|e| kept_ids.contains(&e.job_id));
}

fn validate_plan_fence(
  state_epoch: &Epoch,
  cur_fence: &CompactionManifestFence,
  fence: CompactionManifestFence,
) -> CompactResult<()> {
  fence.validate_epoch(*state_epoch)?;
  fence.validate_ulid_monotonic(cur_fence.min_l0_ulid_ms)?;
  if fence.manifest_ver < cur_fence.manifest_ver {
    return Err(CompactErr::ManifestVersionMismatch {
      expected: cur_fence.manifest_ver,
      actual: fence.manifest_ver,
    });
  }
  Ok(())
}

fn validate_disjoint_specs(
  specs: &[SubcompactionPlanSpec],
  expected_cnt: u32,
) -> CompactResult<()> {
  for (idx, spec) in specs.iter().enumerate() {
    if spec.input_sst_li.is_empty() {
      return Err(CompactErr::InvalidInput(
        "subcompaction input_sst_li must not be empty".into(),
      ));
    }
    if spec.part_cnt != expected_cnt || spec.part_idx as usize != idx {
      return Err(CompactErr::InvalidInput(
        "subcompaction part_idx/part_cnt must be contiguous 0..N".into(),
      ));
    }
    spec.key_range.validate()?;
    if idx > 0 {
      let prev_end = specs[idx - 1].key_range.end_key.as_deref();
      let cur_start = spec.key_range.start_key.as_deref();
      match (prev_end, cur_start) {
        (Some(pe), Some(cs)) if pe <= cs => {}
        _ => {
          return Err(CompactErr::InvalidInput(
            "subcompaction key ranges must be strictly ordered and non-overlapping".into(),
          ));
        }
      }
    }
  }
  Ok(())
}
