//! Optimistic CAS `.compactions` store directly implementing `anydb_spi_compact::CompactScheduler`.

use anydb_spi_compact::{
  CompactErr, CompactProgress, CompactResult, CompactScheduler, CompactState, CompactionJob,
  CompactionJobState, CompactionManifestFence, GcWatermark, PublishedManifestProof, SstId,
};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond, PutMatch};
use anydb_spi_type::{Epoch, JobId, ShardId};

use crate::{
  codec::{CompactionsRecord, decode_record, encode_record},
  store_subtask::prune_terminal_records,
  subtask::JobExtMeta,
};

const ALLOC_CAS_RETRY_LIMIT: u32 = 32;

/// Claimed compaction job paired with its extended coordination metadata from the same snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedJob {
  /// Claimed job transitioned into `Running` state.
  pub job: CompactionJob,
  /// Optional extended metadata (`key_range`, `tier_spec`, `checkpoint`) from the same record.
  pub ext: Option<JobExtMeta>,
}

/// Coordinates stateless compaction workers using monotonic `.compactions` CAS versions.
///
/// Header fields (`compactor_epoch`, `manifest_ver`, `min_l0_ulid_ms`) are persisted
/// inside every `.compactions` CAS object and verified on load/commit without an
/// in-memory `FenceState` cache that could drift from object storage.
#[derive(Clone)]
pub struct CompactionsStore<B> {
  store: B,
  scope: Box<str>,
  fence_scope: Box<str>,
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
    let fence_scope: Box<str> = format!("compact:{scope}").into();
    let prefix: Box<str> = format!("compactions/{scope}/").into();
    Self {
      store,
      scope,
      fence_scope,
      prefix,
      shard: ShardId::new(1),
      epoch: Epoch(1),
      init_manifest_ver: 0,
      init_min_l0_ulid_ms: 0,
    }
  }

  /// Binds an explicit compactor fencing epoch without advancing the remote store fence.
  #[must_use]
  pub const fn with_epoch(mut self, epoch: Epoch) -> Self {
    self.epoch = epoch;
    self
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

  /// Orthogonal object-store fencing scope dedicated to compaction coordination and SST uploads.
  pub fn fence_scope(&self) -> &str {
    &self.fence_scope
  }

  /// Default shard identifier bound to this store.
  pub const fn shard(&self) -> ShardId {
    self.shard
  }

  /// Active fencing epoch held by this store.
  pub const fn epoch(&self) -> Epoch {
    self.epoch
  }

  /// Synchronizes `self.epoch` with the authoritative persisted `compactor_epoch` without
  /// advancing the remote object-store fence.
  pub async fn sync_epoch(&mut self) -> CompactResult<Epoch> {
    let (_, rec) = self.load_record_raw_with_obj_ver().await?;
    if rec.state.version > 0 && rec.state.epoch > self.epoch {
      self.epoch = rec.state.epoch;
    }
    Ok(self.epoch)
  }

  /// Advances the fencing epoch monotonically via object storage and CAS `.compactions` header.
  pub async fn advance_epoch(&mut self, epoch: Epoch) -> CompactResult<Epoch> {
    let next_epoch = self
      .store
      .fence_epoch(&self.fence_scope, epoch)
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
    for _ in 0..ALLOC_CAS_RETRY_LIMIT {
      let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
      let ver = rec.state.version;
      let floor = max_sst_id_in_state(&rec.state)
        .saturating_add(1)
        .max(min_floor_id)
        .max(1);
      let alloc_id = rec.next_sst_id.max(floor);
      rec.next_sst_id = alloc_id.saturating_add(1);
      {
        let job = find_owned_running(&mut rec.state, job_id, worker_id, expected_epoch)?;
        let sid = SstId(alloc_id);
        if !job.output_sst_li.contains(&sid) {
          job.output_sst_li.push(sid);
        }
      }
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
    let cond = PutCond::fence(self.fence_scope.as_ref(), self.epoch).with_match(match_cond);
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

  /// Claims the next `Submitted` job together with its extended metadata in one GET + one CAS PUT.
  pub async fn claim_job_with_ext(
    &self,
    worker_id: &str,
    now_ms: u64,
  ) -> CompactResult<Option<ClaimedJob>> {
    self.reclaim_and_claim_inner(worker_id, now_ms, None).await
  }

  /// Atomically reclaims expired `Running` leases and claims the next `Submitted` job in a single
  /// GET (plus at most one CAS PUT), returning its extended metadata without extra reads.
  pub async fn reclaim_and_claim_job(
    &self,
    worker_id: &str,
    now_ms: u64,
    lease_timeout_ms: u64,
  ) -> CompactResult<Option<ClaimedJob>> {
    self
      .reclaim_and_claim_inner(worker_id, now_ms, Some(lease_timeout_ms))
      .await
  }

  async fn reclaim_and_claim_inner(
    &self,
    worker_id: &str,
    now_ms: u64,
    lease_timeout_ms: Option<u64>,
  ) -> CompactResult<Option<ClaimedJob>> {
    let (obj_ver, mut rec) = self.load_record_with_obj_ver().await?;
    let ver = rec.state.version;
    let mut reclaimed_any = false;
    if let Some(timeout_ms) = lease_timeout_ms {
      for job in &mut rec.state.job_li {
        if job.state == CompactionJobState::Running
          && now_ms.saturating_sub(job.heartbeat_ms) >= timeout_ms
        {
          job.state = CompactionJobState::Submitted;
          job.worker_id = None;
          job.epoch = Epoch(job.epoch.0.saturating_add(1));
          job.heartbeat_ms = now_ms;
          reclaimed_any = true;
        }
      }
    }
    let Some(job) = rec
      .state
      .job_li
      .iter_mut()
      .find(|j| j.state == CompactionJobState::Submitted)
    else {
      if reclaimed_any {
        self.commit_record_cas(ver, obj_ver, rec).await?;
      }
      return Ok(None);
    };
    job.state = CompactionJobState::Running;
    job.worker_id = Some(worker_id.into());
    job.epoch = Epoch(job.epoch.0.saturating_add(1));
    job.heartbeat_ms = now_ms;
    job.err_msg = None;
    let claimed = job.clone();
    let updated = self.commit_record_cas(ver, obj_ver, rec).await?;
    let ext = updated
      .job_ext_li
      .into_iter()
      .find(|e| e.job_id == claimed.id);
    Ok(Some(ClaimedJob { job: claimed, ext }))
  }

  fn head_key(&self) -> CompactResult<ObjKey> {
    let raw = format!("{}head.acmp", self.prefix);
    ObjKey::parse(&raw).map_err(map_obj_err)
  }
}

impl<B: ObjStore> CompactScheduler for CompactionsStore<B> {
  /// Plans a coordination job without `JobExtMeta` (`input_level_li`).
  ///
  /// Multi-SST merge execution requires authoritative `input_level_li` supplied through
  /// [`CompactionsStore::plan_job_with_meta`] or [`CompactionsStore::plan_subcompaction_jobs`].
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
    Ok(
      self
        .claim_job_with_ext(worker_id, now_ms)
        .await?
        .map(|claimed| claimed.job),
    )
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
    enum Outcome {
      Replay(CompactionJob),
      Committed(CompactionJob),
    }
    let outcome = {
      let idx = rec
        .state
        .job_li
        .iter()
        .position(|j| j.id == proof.job_id)
        .ok_or(CompactErr::JobNotFound(proof.job_id))?;
      let job = &rec.state.job_li[idx];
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
        validate_manifest_publish_fence(
          &rec.state,
          &[proof.job_id],
          job.manifest_ver,
          proof.base_manifest_ver,
          proof.published_manifest_ver,
        )?;
        let job = &mut rec.state.job_li[idx];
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

pub(crate) fn validate_manifest_publish_fence(
  state: &CompactState,
  exclude_ids: &[JobId],
  job_manifest_ver: u64,
  base_manifest_ver: u64,
  published_manifest_ver: u64,
) -> CompactResult<()> {
  let cur_manifest_ver = state.manifest_fence.manifest_ver;
  if base_manifest_ver != job_manifest_ver {
    let (expected, actual) = if base_manifest_ver == cur_manifest_ver {
      (cur_manifest_ver, job_manifest_ver)
    } else {
      (job_manifest_ver, base_manifest_ver)
    };
    return Err(CompactErr::ManifestVersionMismatch { expected, actual });
  }
  if published_manifest_ver <= base_manifest_ver {
    return Err(CompactErr::InvalidInput(
      "published_manifest_ver must advance beyond base_manifest_ver".into(),
    ));
  }
  let min_wm_ver = state.watermark.min_manifest_ver;
  let version_claimed = state.job_li.iter().any(|j| {
    !exclude_ids.contains(&j.id)
      && j.state == CompactionJobState::Committed
      && (j.published_manifest_ver == Some(published_manifest_ver)
        || j.manifest_ver == base_manifest_ver)
  });
  let is_fresh_publish = job_manifest_ver == cur_manifest_ver;
  let is_catchup_publish = job_manifest_ver < cur_manifest_ver
    && published_manifest_ver <= cur_manifest_ver
    && published_manifest_ver > min_wm_ver
    && base_manifest_ver >= min_wm_ver
    && !version_claimed;
  if !is_fresh_publish && !is_catchup_publish {
    return Err(CompactErr::ManifestVersionMismatch {
      expected: cur_manifest_ver,
      actual: job_manifest_ver,
    });
  }
  Ok(())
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
