//! Subcompaction, tiered metadata, incremental checkpoint, and atomic group-commit operations on
//! [`CompactionsStore`].

mod history;

use std::collections::{BTreeMap, BTreeSet};

use anydb_spi_compact::{
  CompactErr, CompactProgress, CompactResult, CompactState, CompactionJob, CompactionJobState,
  CompactionManifestFence, PublishedManifestProof, SstId,
};
use anydb_spi_obj::{CodecKind, ObjErr, ObjKey, ObjStore, PutCond, PutMatch};
use anydb_spi_type::{Epoch, JobId, ShardId};
use hio_ctrl::{ExpBackoff, retry_cas_with};

use crate::{
  codec::CompactionsRecord,
  store::{ALLOC_CAS_RETRY_LIMIT, CompactionsStore, find_owned_running, map_obj_err},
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
  /// Returns the dedicated CAS object key storing the monotonic output SST ID counter.
  pub fn next_sst_id_key(&self) -> CompactResult<ObjKey> {
    ObjKey::parse(&format!("compactions/{}/next_sst_id", self.scope())).map_err(map_obj_err)
  }

  /// Atomically reserves and persists a unique monotonic output [`SstId`] >= `min_floor_id`
  /// in a dedicated 8-byte CAS object without rewriting `head.acmp` or terminal audit history.
  pub async fn alloc_output_sst_id(&self, min_floor_id: u64) -> CompactResult<u64> {
    let key = self.next_sst_id_key()?;
    let key_ref = &key;
    let this = self;
    let out = retry_cas_with(
      ALLOC_CAS_RETRY_LIMIT,
      ExpBackoff::cas(),
      |err: &CompactErr| matches!(err, CompactErr::CasConflict),
      move |_| {
        let this = this;
        let key = key_ref;
        let min_floor_id = min_floor_id;
        async move {
          let (cur_next, match_cond) = match this.inner().get(key).await {
            Ok(raw) => {
              let bytes =
                <[u8; 8]>::try_from(raw.data.as_slice()).map_err(|_| CompactErr::CorruptFormat)?;
              (
                u64::from_be_bytes(bytes),
                PutMatch::IfVersion(raw.meta.version),
              )
            }
            Err(ObjErr::NotFound) => {
              let (_, rec) = this.load_record_with_obj_ver().await?;
              let seed = rec
                .next_sst_id
                .max(max_sst_id_in_state(&rec.state).saturating_add(1))
                .max(1);
              (seed, PutMatch::IfAbsent)
            }
            Err(err) => return Err(map_obj_err(err)),
          };
          let alloc_id = cur_next.max(min_floor_id).max(1);
          let next_val = alloc_id.saturating_add(1);
          let cond = PutCond::fence(this.fence_scope(), this.epoch())
            .with_match(match_cond)
            .with_codec(CodecKind::Raw);
          match this.inner().put(key, &next_val.to_be_bytes(), cond).await {
            Ok(_) => Ok(alloc_id),
            Err(err) => Err(map_obj_err(err)),
          }
        }
      },
    )
    .await?;
    out.ok_or(CompactErr::CasConflict)
  }

  /// Atomically reserves and persists a unique monotonic output [`SstId`] >= `min_floor_id`
  /// and records the reservation on `job_id` before object upload begins so `SafeGc`
  /// immediately protects the in-flight ID.
  pub async fn alloc_job_output_sst_id(
    &self,
    job_id: JobId,
    worker_id: &str,
    expected_epoch: Epoch,
    min_floor_id: u64,
  ) -> CompactResult<u64> {
    let (_, initial_rec) = self.load_record_with_obj_ver().await?;
    let mut initial_state = initial_rec.state;
    let _ = find_owned_running(&mut initial_state, job_id, worker_id, expected_epoch)?;
    let floor = initial_rec
      .next_sst_id
      .max(max_sst_id_in_state(&initial_state).saturating_add(1))
      .max(min_floor_id)
      .max(1);
    let alloc_id = self.alloc_output_sst_id(floor).await?;
    let sid = SstId(alloc_id);

    let this = self;
    let out = retry_cas_with(
      ALLOC_CAS_RETRY_LIMIT,
      ExpBackoff::cas(),
      |err: &CompactErr| matches!(err, CompactErr::CasConflict),
      move |_| {
        let this = this;
        let alloc_id = alloc_id;
        let job_id = job_id;
        let worker_id = worker_id;
        let expected_epoch = expected_epoch;
        let sid = sid;
        async move {
          let (obj_ver, mut rec) = this.load_record_with_obj_ver().await?;
          let ver = rec.state.version;
          rec.next_sst_id = rec.next_sst_id.max(alloc_id.saturating_add(1));
          {
            let job = find_owned_running(&mut rec.state, job_id, worker_id, expected_epoch)?;
            if !job.output_sst_li.contains(&sid) {
              job.output_sst_li.push(sid);
            }
          }
          match this.commit_record_cas(ver, obj_ver, rec).await {
            Ok(_) => Ok(alloc_id),
            Err(err) => Err(err),
          }
        }
      },
    )
    .await?;
    out.ok_or(CompactErr::CasConflict)
  }

  async fn bind_safe_point(
    &self,
    fence: CompactionManifestFence,
    safe_point_ts: Option<u64>,
    eligible: bool,
  ) -> CompactResult<Option<(Epoch, u64)>> {
    let Some(ts) = safe_point_ts.filter(|&ts| eligible && ts != 0) else {
      return Ok(None);
    };
    // The scope's high-water mark can exceed this job's authorization.
    self.publish_mvcc_safe_point(ts).await?;
    Ok(Some((fence.compactor_epoch, ts)))
  }

  /// Loads optional extended metadata (`key_range`, `tier_spec`, `checkpoint`) for `job_id`.
  pub async fn load_job_ext(&self, job_id: JobId) -> CompactResult<Option<JobExtMeta>> {
    let (_, rec) = self.load_record_with_obj_ver().await?;
    Ok(rec.job_ext_li.into_iter().find(|e| e.job_id == job_id))
  }

  /// Plans and enqueues a single job carrying explicit [`JobTierSpec`], [`CompactionRange`], and
  /// incremental output quota.
  pub async fn plan_job_with_meta(&self, opts: PlanJobOpts) -> CompactResult<CompactionJob> {
    self.plan_job_at_safe_point(opts, None).await
  }

  /// Binds a caller-verified, shard-wide safe point to this plan in the same CAS as its inputs.
  pub async fn plan_job_at_safe_point(
    &self,
    opts: PlanJobOpts,
    safe_point_ts: Option<u64>,
  ) -> CompactResult<CompactionJob> {
    if opts.input_sst_li.is_empty() {
      return Err(CompactErr::InvalidInput(
        "input_sst_li must not be empty".into(),
      ));
    }
    opts
      .key_range
      .validate_subcompaction_boundary(JobTierSpec::domain(opts.tier_spec))?;
    let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
    validate_plan_fence(&rec.state.epoch, &rec.state.manifest_fence, opts.fence)?;
    let mvcc_gc = self
      .bind_safe_point(opts.fence, safe_point_ts, opts.can_drop_tombstones)
      .await?;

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
      mvcc_gc,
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
    self
      .plan_subcompactions_at_safe_point(shard, specs, fence, now_ms, None)
      .await
  }

  /// Binds the same approved safe point to eligible siblings, excluding deeper overlaps.
  pub async fn plan_subcompactions_at_safe_point(
    &self,
    shard: ShardId,
    specs: Vec<SubcompactionPlanSpec>,
    fence: CompactionManifestFence,
    now_ms: u64,
    safe_point_ts: Option<u64>,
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
    let mvcc_gc = self
      .bind_safe_point(
        fence,
        safe_point_ts,
        specs.iter().any(|s| s.can_drop_tombstones),
      )
      .await?;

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
        mvcc_gc: mvcc_gc.filter(|_| spec.can_drop_tombstones),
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
        mvcc_gc: None,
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

pub(crate) fn prune_terminal_records(
  rec: &mut CompactionsRecord,
) -> Option<(u64, CompactionsRecord)> {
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

  if must_keep.iter().all(|&k| k) {
    return None;
  }

  let mut kept_jobs = Vec::with_capacity(rec.state.job_li.len());
  let mut evicted_jobs = Vec::new();
  let mut max_ts_ms = 0_u64;
  for (job, keep) in rec.state.job_li.drain(..).zip(must_keep) {
    if keep {
      kept_jobs.push(job);
    } else {
      max_ts_ms = max_ts_ms.max(job.heartbeat_ms);
      evicted_jobs.push(job);
    }
  }
  rec.state.job_li = kept_jobs;

  let kept_ids: BTreeSet<JobId> = rec.state.job_li.iter().map(|j| j.id).collect();
  let mut kept_ext = Vec::with_capacity(rec.job_ext_li.len());
  let mut evicted_ext = Vec::new();
  for ext in rec.job_ext_li.drain(..) {
    if kept_ids.contains(&ext.job_id) {
      kept_ext.push(ext);
    } else {
      evicted_ext.push(ext);
    }
  }
  rec.job_ext_li = kept_ext;

  if evicted_jobs.is_empty() {
    return None;
  }
  let evicted_rec = CompactionsRecord {
    state: CompactState {
      version: rec.state.version,
      epoch: rec.state.epoch,
      manifest_fence: rec.state.manifest_fence,
      next_job_id: rec.state.next_job_id,
      job_li: evicted_jobs,
      watermark: rec.state.watermark,
    },
    protected_sst_li: Vec::new(),
    next_sst_id: rec.next_sst_id,
    next_group_id: rec.next_group_id,
    job_ext_li: evicted_ext,
  };
  Some((max_ts_ms, evicted_rec))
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

pub(crate) fn validate_manifest_publish_fence(
  state: &CompactState,
  exclude_ids: &[JobId],
  job_manifest_ver: u64,
  base_manifest_ver: u64,
  published_manifest_ver: u64,
) -> CompactResult<()> {
  let version_claimed = anydb_spi_compact::is_publish_version_claimed(
    &state.job_li,
    exclude_ids,
    base_manifest_ver,
    published_manifest_ver,
  );
  anydb_spi_compact::validate_manifest_publish_fence(anydb_spi_compact::ManifestPublishFenceReq {
    cur_manifest_ver: state.manifest_fence.manifest_ver,
    min_wm_ver: state.watermark.min_manifest_ver,
    job_manifest_ver,
    base_manifest_ver,
    published_manifest_ver,
    version_claimed,
  })
}

pub(crate) fn max_sst_id_in_state(state: &CompactState) -> u64 {
  state
    .job_li
    .iter()
    .flat_map(|j| j.input_sst_li.iter().chain(j.output_sst_li.iter()))
    .fold(0_u64, |acc, id| acc.max(id.0))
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
    let domain = JobTierSpec::domain(spec.tier_spec);
    spec.key_range.validate_subcompaction_boundary(domain)?;
    if idx > 0 {
      if domain != JobTierSpec::domain(specs[idx - 1].tier_spec) {
        return Err(CompactErr::InvalidInput(
          "mixed subcompaction key domains".into(),
        ));
      }
      let prev_end = specs[idx - 1].key_range.end_key.as_deref();
      let cur_start = spec.key_range.start_key.as_deref();
      match (prev_end, cur_start) {
        (Some(pe), Some(cs)) if !domain.cmp_keys(pe, cs).is_gt() => {}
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

pub(crate) fn validate_manifest_publish_fence(
  state: &CompactState,
  exclude_ids: &[JobId],
  job_manifest_ver: u64,
  base_manifest_ver: u64,
  published_manifest_ver: u64,
) -> CompactResult<()> {
  let version_claimed = anydb_spi_compact::is_publish_version_claimed(
    &state.job_li,
    exclude_ids,
    base_manifest_ver,
    published_manifest_ver,
  );
  anydb_spi_compact::validate_manifest_publish_fence(anydb_spi_compact::ManifestPublishFenceReq {
    cur_manifest_ver: state.manifest_fence.manifest_ver,
    min_wm_ver: state.watermark.min_manifest_ver,
    job_manifest_ver,
    base_manifest_ver,
    published_manifest_ver,
    version_claimed,
  })
}

pub(crate) fn max_sst_id_in_state(state: &CompactState) -> u64 {
  state
    .job_li
    .iter()
    .flat_map(|j| j.input_sst_li.iter().chain(j.output_sst_li.iter()))
    .fold(0_u64, |acc, id| acc.max(id.0))
}
