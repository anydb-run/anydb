//! Optimistic CAS `.compactions` store directly implementing `anydb_spi_compact::CompactScheduler`.

use std::collections::{BTreeMap, BTreeSet};

use anydb_spi_compact::{
  CompactErr, CompactProgress, CompactResult, CompactScheduler, CompactState, CompactionJob,
  CompactionJobState, CompactionManifestFence, GcWatermark, PublishedManifestProof, SstId,
};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond, PutMatch};
use anydb_spi_type::{Epoch, JobId, ShardId};

use crate::codec::{CompactionsRecord, decode_record, encode_record};

const ALLOC_CAS_RETRY_LIMIT: u32 = 32;
const TERMINAL_AUDIT_WINDOW: usize = 64;

/// Coordinates stateless compaction workers using monotonic `.compactions` CAS versions.
///
/// Header fields (`compactor_epoch`, `manifest_ver`, `min_l0_ulid_ms`) are persisted
/// inside every `.compactions` CAS object and verified on load/commit without an
/// in-memory `FenceState` cache that could drift from object storage.
#[derive(Clone)]
pub struct CompactionsStore<B> {
  store: B,
  scope: Box<str>,
  prefix: Box<str>,
  shard: ShardId,
  epoch: Epoch,
  init_manifest_ver: u64,
  init_min_l0_ulid_ms: u64,
}

impl<B: ObjStore> CompactionsStore<B> {
  /// Builds a coordination store bound to `scope`.
  pub fn new(store: B, scope: impl Into<Box<str>>) -> Self {
    let scope: Box<str> = scope.into();
    let prefix: Box<str> = format!("compactions/{scope}/").into();
    Self {
      store,
      scope,
      prefix,
      shard: ShardId::new(1),
      epoch: Epoch(1),
      init_manifest_ver: 0,
      init_min_l0_ulid_ms: 0,
    }
  }

  /// Configures the default shard identifier owned by this coordination store.
  #[must_use]
  pub const fn with_shard(mut self, shard: ShardId) -> Self {
    self.shard = shard;
    self
  }

  /// Configures initial manifest fencing bounds used before the first persisted CAS record.
  #[must_use]
  pub const fn with_manifest_fence(mut self, manifest_ver: u64, min_l0_ulid_ms: u64) -> Self {
    self.init_manifest_ver = manifest_ver;
    self.init_min_l0_ulid_ms = min_l0_ulid_ms;
    self
  }

  /// Borrows the underlying object store.
  pub fn inner(&self) -> &B {
    &self.store
  }

  /// Logical scope managed by this store.
  pub fn scope(&self) -> &str {
    &self.scope
  }

  /// Default shard identifier bound to this store.
  pub const fn shard(&self) -> ShardId {
    self.shard
  }

  /// Active fencing epoch held by this store.
  pub const fn epoch(&self) -> Epoch {
    self.epoch
  }

  /// Advances the fencing epoch monotonically via object storage and CAS `.compactions` header.
  pub async fn advance_epoch(&mut self, epoch: Epoch) -> CompactResult<Epoch> {
    let next_epoch = self
      .store
      .fence_epoch(&self.scope, epoch)
      .await
      .map_err(map_obj_err)?;
    let (obj_ver, mut rec) = self.load_record_raw_with_obj_ver().await?;
    if rec.state.version > 0 && rec.state.epoch >= next_epoch {
      return Err(CompactErr::StaleEpoch {
        expected: Epoch(rec.state.epoch.0.saturating_add(1)),
        actual: next_epoch,
      });
    }
    self.epoch = next_epoch;
    rec.state.epoch = next_epoch;
    rec.state.manifest_fence.compactor_epoch = next_epoch;
    let ver = rec.state.version;
    self.commit_record_cas(ver, obj_ver, rec).await?;
    Ok(next_epoch)
  }

  /// Loads the latest persisted `.compactions` record (or v0 baseline when absent).
  pub async fn load_record(&self) -> CompactResult<CompactionsRecord> {
    let (_, rec) = self.load_record_with_obj_ver().await?;
    Ok(rec)
  }

  /// Loads the latest persisted `.compactions` state without modifying it.
  pub async fn load_latest(&self) -> CompactResult<CompactState> {
    let (_, rec) = self.load_record_raw_with_obj_ver().await?;
    Ok(rec.state)
  }

  pub(crate) async fn load_record_with_obj_ver(&self) -> CompactResult<(u64, CompactionsRecord)> {
    let (obj_ver, rec) = self.load_record_raw_with_obj_ver().await?;
    if rec.state.version > 0 && rec.state.epoch > self.epoch {
      return Err(CompactErr::StaleEpoch {
        expected: rec.state.epoch,
        actual: self.epoch,
      });
    }
    Ok((obj_ver, rec))
  }

  async fn load_record_raw_with_obj_ver(&self) -> CompactResult<(u64, CompactionsRecord)> {
    let key = self.head_key()?;
    match self.store.get(&key).await {
      Ok(raw) => Ok((raw.meta.version, decode_record(&raw.data)?)),
      Err(ObjErr::NotFound) => Ok((
        0,
        CompactionsRecord {
          state: CompactState {
            version: 0,
            epoch: self.epoch,
            manifest_fence: CompactionManifestFence {
              compactor_epoch: self.epoch,
              manifest_ver: self.init_manifest_ver,
              min_l0_ulid_ms: self.init_min_l0_ulid_ms,
            },
            next_job_id: 1,
            job_li: Vec::new(),
            watermark: GcWatermark::default(),
          },
          protected_sst_li: Vec::new(),
          next_sst_id: 1,
          next_group_id: 1,
          job_ext_li: Vec::new(),
        },
      )),
      Err(err) => Err(map_obj_err(err)),
    }
  }

  /// Commits `next_state` strictly as `expected_ver + 1` using single-object CAS preconditions.
  pub async fn commit_state(
    &self,
    expected_ver: u64,
    next_state: CompactState,
  ) -> CompactResult<CompactState> {
    let (obj_ver, current) = self.load_record_with_obj_ver().await?;
    if current.state.version != expected_ver {
      return Err(CompactErr::CasConflict);
    }
    let rec = CompactionsRecord {
      next_sst_id: current
        .next_sst_id
        .max(max_sst_id_in_state(&next_state).saturating_add(1))
        .max(1),
      state: next_state,
      protected_sst_li: current.protected_sst_li,
      next_group_id: current.next_group_id,
      job_ext_li: current.job_ext_li,
    };
    Ok(
      self
        .commit_record_cas(expected_ver, obj_ver, rec)
        .await?
        .state,
    )
  }

  /// Atomically reserves and persists a unique monotonic output [`SstId`] >= `min_floor_id`
  /// without scanning `sst/` prefixes.
  pub async fn alloc_output_sst_id(&self, min_floor_id: u64) -> CompactResult<u64> {
    for _ in 0..ALLOC_CAS_RETRY_LIMIT {
      let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
      let ver = rec.state.version;
      let floor = max_sst_id_in_state(&rec.state)
        .saturating_add(1)
        .max(min_floor_id)
        .max(1);
      let alloc_id = rec.next_sst_id.max(floor);
      rec.next_sst_id = alloc_id.saturating_add(1);
      match self.commit_record_cas(ver, obj_ver, rec).await {
        Ok(_) => return Ok(alloc_id),
        Err(CompactErr::CasConflict) => continue,
        Err(err) => return Err(err),
      }
    }
    Err(CompactErr::CasConflict)
  }

  pub(crate) async fn commit_record_cas(
    &self,
    expected_ver: u64,
    expected_obj_ver: u64,
    mut rec: CompactionsRecord,
  ) -> CompactResult<CompactionsRecord> {
    let next_ver = expected_ver.saturating_add(1);
    rec.state.version = next_ver;
    rec.next_sst_id = rec
      .next_sst_id
      .max(max_sst_id_in_state(&rec.state).saturating_add(1))
      .max(1);
    prune_terminal_records(&mut rec);
    let payload = encode_record(&rec)?;
    let key = self.head_key()?;
    let match_cond = if expected_obj_ver == 0 {
      PutMatch::IfAbsent
    } else {
      PutMatch::IfVersion(expected_obj_ver)
    };
    let cond = PutCond::fence(self.scope.as_ref(), self.epoch).with_match(match_cond);
    match self.store.put(&key, &payload, cond).await {
      Ok(_) => Ok(rec),
      Err(ObjErr::AlreadyExists | ObjErr::VersionConflict { .. }) => Err(CompactErr::CasConflict),
      Err(err) => Err(map_obj_err(err)),
    }
  }

  /// Updates explicit pinned SSTs protected from garbage collection.
  pub async fn set_protected_sst_li(&self, protected_sst_li: Vec<SstId>) -> CompactResult<()> {
    let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
    let ver = rec.state.version;
    rec.protected_sst_li = protected_sst_li;
    self.commit_record_cas(ver, obj_ver, rec).await?;
    Ok(())
  }

  /// Releases all `Running` jobs owned by `worker_id` during graceful shutdown.
  pub async fn release_worker_jobs(&self, worker_id: &str) -> CompactResult<usize> {
    let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
    let ver = rec.state.version;
    let mut released = 0_usize;
    for job in &mut rec.state.job_li {
      if job.state == CompactionJobState::Running && job.worker_id.as_deref() == Some(worker_id) {
        job.state = CompactionJobState::Submitted;
        job.worker_id = None;
        job.epoch = Epoch(job.epoch.0.saturating_add(1));
        released += 1;
      }
    }
    if released > 0 {
      self.commit_record_cas(ver, obj_ver, rec).await?;
    }
    Ok(released)
  }

  /// Transitions a confirmed stale-baseline `Compacted` job to terminal `Failed`
  /// without rewriting its original `manifest_ver` baseline.
  pub async fn discard_stale_compacted_job(
    &self,
    job_id: JobId,
    expected_epoch: Epoch,
    reason: &str,
    now_ms: u64,
  ) -> CompactResult<CompactionJob> {
    let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
    let ver = rec.state.version;
    let cur_manifest_ver = rec.state.manifest_fence.manifest_ver;
    let job = rec
      .state
      .job_li
      .iter_mut()
      .find(|j| j.id == job_id)
      .ok_or(CompactErr::JobNotFound(job_id))?;
    if job.epoch != expected_epoch {
      return Err(CompactErr::StaleEpoch {
        expected: job.epoch,
        actual: expected_epoch,
      });
    }
    if job.state != CompactionJobState::Compacted {
      return Err(CompactErr::InvalidInput(
        "compaction job is not compacted".into(),
      ));
    }
    if job.published_manifest_ver.is_some() || job.manifest_ver >= cur_manifest_ver {
      return Err(CompactErr::ManifestVersionMismatch {
        expected: cur_manifest_ver,
        actual: job.manifest_ver,
      });
    }
    job.state = CompactionJobState::Failed;
    job.err_msg = Some(reason.into());
    job.heartbeat_ms = now_ms;
    let updated = job.clone();
    self.commit_record_cas(ver, obj_ver, rec).await?;
    Ok(updated)
  }

  fn head_key(&self) -> CompactResult<ObjKey> {
    let raw = format!("{}head.acmp", self.prefix);
    ObjKey::parse(&raw).map_err(map_obj_err)
  }
}

impl<B: ObjStore> CompactScheduler for CompactionsStore<B> {
  async fn plan_jobs(
    &self,
    shard: ShardId,
    input_sst_li: Vec<SstId>,
    target_level: u8,
    fence: CompactionManifestFence,
    now_ms: u64,
  ) -> CompactResult<CompactionJob> {
    if input_sst_li.is_empty() {
      return Err(CompactErr::InvalidInput(
        "input_sst_li must not be empty".into(),
      ));
    }
    let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
    fence.validate_epoch(rec.state.epoch)?;
    fence.validate_ulid_monotonic(rec.state.manifest_fence.min_l0_ulid_ms)?;
    if fence.manifest_ver < rec.state.manifest_fence.manifest_ver {
      return Err(CompactErr::ManifestVersionMismatch {
        expected: rec.state.manifest_fence.manifest_ver,
        actual: fence.manifest_ver,
      });
    }

    let id = JobId::new(rec.state.next_job_id)
      .ok_or_else(|| CompactErr::Internal("job id exhausted".into()))?;
    rec.state.next_job_id = rec.state.next_job_id.saturating_add(1);
    rec.state.manifest_fence = fence;

    let job = CompactionJob {
      id,
      shard,
      input_sst_li,
      output_sst_li: Vec::new(),
      target_level,
      state: CompactionJobState::Submitted,
      worker_id: None,
      epoch: rec.state.epoch,
      manifest_ver: fence.manifest_ver,
      published_manifest_ver: None,
      heartbeat_ms: now_ms,
      err_msg: None,
    };
    let ver = rec.state.version;
    rec.state.job_li.push(job.clone());
    self.commit_record_cas(ver, obj_ver, rec).await?;
    Ok(job)
  }

  async fn claim_job(&self, worker_id: &str, now_ms: u64) -> CompactResult<Option<CompactionJob>> {
    let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
    let ver = rec.state.version;
    let Some(job) = rec
      .state
      .job_li
      .iter_mut()
      .find(|j| j.state == CompactionJobState::Submitted)
    else {
      return Ok(None);
    };
    job.state = CompactionJobState::Running;
    job.worker_id = Some(worker_id.into());
    job.epoch = Epoch(job.epoch.0.saturating_add(1));
    job.heartbeat_ms = now_ms;
    job.err_msg = None;
    let claimed = job.clone();
    self.commit_record_cas(ver, obj_ver, rec).await?;
    Ok(Some(claimed))
  }

  async fn heartbeat_job(
    &self,
    job_id: JobId,
    worker_id: &str,
    expected_epoch: Epoch,
    progress: CompactProgress,
  ) -> CompactResult<CompactionJob> {
    let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
    let ver = rec.state.version;
    let job = find_owned_running(&mut rec.state, job_id, worker_id, expected_epoch)?;
    job.heartbeat_ms = progress.updated_ms;
    job.output_sst_li = progress.output_sst_li;
    let updated = job.clone();
    self.commit_record_cas(ver, obj_ver, rec).await?;
    Ok(updated)
  }

  async fn reclaim_stale_jobs(
    &self,
    now_ms: u64,
    lease_timeout_ms: u64,
  ) -> CompactResult<Vec<JobId>> {
    let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
    let ver = rec.state.version;
    let mut reclaimed = Vec::new();
    for job in &mut rec.state.job_li {
      if job.state == CompactionJobState::Running
        && now_ms.saturating_sub(job.heartbeat_ms) >= lease_timeout_ms
      {
        job.state = CompactionJobState::Submitted;
        job.worker_id = None;
        job.epoch = Epoch(job.epoch.0.saturating_add(1));
        job.heartbeat_ms = now_ms;
        reclaimed.push(job.id);
      }
    }
    if !reclaimed.is_empty() {
      self.commit_record_cas(ver, obj_ver, rec).await?;
    }
    Ok(reclaimed)
  }

  async fn mark_compacted(
    &self,
    job_id: JobId,
    worker_id: &str,
    expected_epoch: Epoch,
    output_sst_li: Vec<SstId>,
    now_ms: u64,
  ) -> CompactResult<CompactionJob> {
    let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
    let ver = rec.state.version;
    let job = find_owned_running(&mut rec.state, job_id, worker_id, expected_epoch)?;
    job.state = CompactionJobState::Compacted;
    job.output_sst_li = output_sst_li;
    job.heartbeat_ms = now_ms;
    let updated = job.clone();
    self.commit_record_cas(ver, obj_ver, rec).await?;
    Ok(updated)
  }

  async fn mark_failed(
    &self,
    job_id: JobId,
    worker_id: &str,
    expected_epoch: Epoch,
    reason: &str,
    now_ms: u64,
  ) -> CompactResult<CompactionJob> {
    let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
    let ver = rec.state.version;
    let job = find_owned_running(&mut rec.state, job_id, worker_id, expected_epoch)?;
    job.state = CompactionJobState::Failed;
    job.err_msg = Some(reason.into());
    job.heartbeat_ms = now_ms;
    let updated = job.clone();
    self.commit_record_cas(ver, obj_ver, rec).await?;
    Ok(updated)
  }

  async fn commit_job(
    &self,
    proof: PublishedManifestProof,
    now_ms: u64,
  ) -> CompactResult<CompactionJob> {
    let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
    let ver = rec.state.version;
    let cur_manifest_ver = rec.state.manifest_fence.manifest_ver;
    let version_claimed = rec.state.job_li.iter().any(|j| {
      j.id != proof.job_id
        && j.state == CompactionJobState::Committed
        && (j.published_manifest_ver == Some(proof.published_manifest_ver)
          || j.manifest_ver == proof.base_manifest_ver)
    });
    enum Outcome {
      Replay(CompactionJob),
      Committed(CompactionJob),
    }
    let outcome = {
      let job = rec
        .state
        .job_li
        .iter_mut()
        .find(|j| j.id == proof.job_id)
        .ok_or(CompactErr::JobNotFound(proof.job_id))?;
      if job.shard != proof.shard {
        return Err(CompactErr::InvalidInput(
          "published manifest proof shard does not match job".into(),
        ));
      }
      if job.epoch != proof.job_epoch {
        return Err(CompactErr::StaleEpoch {
          expected: job.epoch,
          actual: proof.job_epoch,
        });
      }
      if job.output_sst_li != proof.output_sst_li {
        return Err(CompactErr::InvalidInput(
          "published manifest proof output_sst_li does not match job".into(),
        ));
      }
      if job.state == CompactionJobState::Committed {
        match job.published_manifest_ver {
          Some(prev_ver)
            if prev_ver == proof.published_manifest_ver
              && job.manifest_ver == proof.base_manifest_ver =>
          {
            Outcome::Replay(job.clone())
          }
          Some(prev_ver) if prev_ver != proof.published_manifest_ver => {
            return Err(CompactErr::ManifestVersionMismatch {
              expected: prev_ver,
              actual: proof.published_manifest_ver,
            });
          }
          Some(_) => {
            return Err(CompactErr::ManifestVersionMismatch {
              expected: job.manifest_ver,
              actual: proof.base_manifest_ver,
            });
          }
          None => return Err(CompactErr::DuplicateCommit),
        }
      } else {
        if proof.base_manifest_ver != job.manifest_ver {
          let (expected, actual) = if proof.base_manifest_ver == cur_manifest_ver {
            (cur_manifest_ver, job.manifest_ver)
          } else {
            (job.manifest_ver, proof.base_manifest_ver)
          };
          return Err(CompactErr::ManifestVersionMismatch { expected, actual });
        }
        if proof.published_manifest_ver <= proof.base_manifest_ver {
          return Err(CompactErr::InvalidInput(
            "published_manifest_ver must advance beyond base_manifest_ver".into(),
          ));
        }
        let is_fresh_publish = job.manifest_ver == cur_manifest_ver;
        let is_catchup_publish = job.manifest_ver < cur_manifest_ver
          && proof.published_manifest_ver <= cur_manifest_ver
          && !version_claimed;
        if !is_fresh_publish && !is_catchup_publish {
          return Err(CompactErr::ManifestVersionMismatch {
            expected: cur_manifest_ver,
            actual: job.manifest_ver,
          });
        }
        if job.state != CompactionJobState::Compacted {
          return Err(CompactErr::InvalidInput(
            "compaction job is not compacted".into(),
          ));
        }
        job.state = CompactionJobState::Committed;
        job.published_manifest_ver = Some(proof.published_manifest_ver);
        job.heartbeat_ms = now_ms;
        Outcome::Committed(job.clone())
      }
    };
    match outcome {
      Outcome::Replay(job) => Ok(job),
      Outcome::Committed(committed) => {
        rec.state.manifest_fence.manifest_ver = cur_manifest_ver.max(proof.published_manifest_ver);
        self.commit_record_cas(ver, obj_ver, rec).await?;
        Ok(committed)
      }
    }
  }

  async fn update_gc_watermark(&self, watermark: GcWatermark) -> CompactResult<GcWatermark> {
    let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
    let ver = rec.state.version;
    rec.state.watermark.validate_advance(watermark)?;
    rec.state.watermark = watermark;
    self.commit_record_cas(ver, obj_ver, rec).await?;
    Ok(watermark)
  }

  async fn load_state(&self) -> CompactResult<CompactState> {
    self.load_latest().await
  }
}

pub(crate) fn find_owned_running<'a>(
  state: &'a mut CompactState,
  job_id: JobId,
  worker_id: &str,
  expected_epoch: Epoch,
) -> CompactResult<&'a mut CompactionJob> {
  let job = state
    .job_li
    .iter_mut()
    .find(|j| j.id == job_id)
    .ok_or(CompactErr::JobNotFound(job_id))?;
  // Check fencing epoch before state so reclaimed zombie workers receive StaleEpoch.
  if job.epoch != expected_epoch {
    return Err(CompactErr::StaleEpoch {
      expected: job.epoch,
      actual: expected_epoch,
    });
  }
  if job.state != CompactionJobState::Running {
    return Err(CompactErr::InvalidInput(
      "compaction job is not running".into(),
    ));
  }
  if job.worker_id.as_deref() != Some(worker_id) {
    return Err(CompactErr::NotOwned);
  }
  Ok(job)
}

/// Maps an [`ObjErr`] into [`CompactErr`], preserving stale epoch, CAS, format, and input errors.
pub fn map_obj_err(err: ObjErr) -> CompactErr {
  match err {
    ObjErr::StaleEpoch { expected, actual } => CompactErr::StaleEpoch { expected, actual },
    ObjErr::AlreadyExists | ObjErr::VersionConflict { .. } => CompactErr::CasConflict,
    ObjErr::Corrupt { .. }
    | ObjErr::ChecksumAlgMismatch { .. }
    | ObjErr::UnknownChecksumAlg { .. } => CompactErr::CorruptFormat,
    ObjErr::InvalidKey
    | ObjErr::InvalidRange
    | ObjErr::InvalidArg(_)
    | ObjErr::PayloadTooLarge { .. } => CompactErr::InvalidInput(err.to_string().into()),
    other => CompactErr::Unavailable(other.to_string().into()),
  }
}

fn prune_terminal_records(rec: &mut CompactionsRecord) {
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
      CompactionJobState::Submitted
        | CompactionJobState::Running
        | CompactionJobState::Compacted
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

fn max_sst_id_in_state(state: &CompactState) -> u64 {
  let mut max_id = 0_u64;
  for job in &state.job_li {
    for id in &job.input_sst_li {
      max_id = max_id.max(id.0);
    }
    for id in &job.output_sst_li {
      max_id = max_id.max(id.0);
    }
  }
  max_id
}
