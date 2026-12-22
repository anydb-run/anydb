//! Optimistic CAS `.compactions` store built over `anydb_spi_obj::ObjStore`.

use anydb_spi_obj::{Epoch, ListPageReq, ObjErr, ObjKey, ObjStore, PutMode};

use crate::{
  codec::{decode_state, encode_state},
  error::{CompactErr, CompactResult},
  types::{CompactionId, CompactionJob, CompactionStatus, CompactionsState, GcWatermark, SstId},
};

const MAX_LIST_LIMIT: usize = 4096;

/// Coordinates stateless compaction workers using monotonic `.compactions` versions.
#[derive(Clone)]
pub struct CompactionsStore<B> {
  store: B,
  scope: Box<str>,
  prefix: Box<str>,
  epoch: Epoch,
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
      epoch: Epoch(1),
    }
  }

  /// Borrows the underlying object store.
  pub fn inner(&self) -> &B {
    &self.store
  }

  /// Logical scope managed by this store.
  pub fn scope(&self) -> &str {
    &self.scope
  }

  /// Active fencing epoch held by this store.
  pub fn epoch(&self) -> Epoch {
    self.epoch
  }

  /// Advances the fencing epoch monotonically via the underlying `ObjStore`.
  pub async fn advance_epoch(&mut self, epoch: Epoch) -> CompactResult<Epoch> {
    let fenced = self.store.fence_epoch(&self.scope, epoch).await?;
    self.epoch = fenced;
    Ok(fenced)
  }

  /// Loads the latest persisted `.compactions` version across all pages, or v0 if absent.
  pub async fn load_latest(&self) -> CompactResult<CompactionsState> {
    let mut cursor = None;
    let mut latest = None;
    loop {
      let page = self
        .store
        .list_page(&ListPageReq {
          prefix: self.prefix.clone(),
          start_after: cursor,
          limit: MAX_LIST_LIMIT,
        })
        .await?;
      if let Some(last) = page.item_li.into_iter().last() {
        latest = Some(last);
      }
      if !page.truncated {
        break;
      }
      cursor = page.next_cursor;
      if cursor.is_none() {
        break;
      }
    }
    let Some(latest) = latest else {
      return Ok(CompactionsState {
        version: 0,
        next_job_id: 1,
        job_li: Vec::new(),
        watermark: GcWatermark::default(),
      });
    };
    let raw = self.store.get(&latest.key).await?;
    decode_state(&raw)
  }

  /// Commits `next_state` strictly as `expected_ver + 1` using `PutMode::IfAbsent`.
  pub async fn commit_state(
    &self,
    expected_ver: u64,
    mut next_state: CompactionsState,
  ) -> CompactResult<CompactionsState> {
    let next_ver = expected_ver.saturating_add(1);
    next_state.version = next_ver;
    let payload = encode_state(&next_state)?;
    let key = self.version_key(next_ver)?;
    match self.store.put(&key, &payload, PutMode::IfAbsent).await {
      Ok(_) => Ok(next_state),
      Err(ObjErr::AlreadyExists) => Err(CompactErr::CasConflict),
      Err(err) => Err(CompactErr::Obj(err)),
    }
  }

  /// Enqueues a new compaction job in `Submitted` status.
  pub async fn submit_job(
    &self,
    input_sst_li: Vec<SstId>,
    target_level: u8,
    now_ms: u64,
  ) -> CompactResult<CompactionJob> {
    let mut state = self.load_latest().await?;
    let id = CompactionId(state.next_job_id);
    state.next_job_id = state.next_job_id.saturating_add(1);
    let job = CompactionJob {
      id,
      scope: self.scope.clone(),
      input_sst_li,
      output_sst_li: Vec::new(),
      target_level,
      status: CompactionStatus::Submitted,
      worker_id: None,
      epoch: self.epoch,
      heartbeat_ms: now_ms,
      err_msg: None,
    };
    state.job_li.push(job.clone());
    self.commit_state(state.version, state).await?;
    Ok(job)
  }

  /// Claims the oldest `Submitted` job for `worker_id`, transitioning it to `Running`.
  pub async fn claim_job(
    &self,
    worker_id: &str,
    now_ms: u64,
  ) -> CompactResult<Option<CompactionJob>> {
    let mut state = self.load_latest().await?;
    let ver = state.version;
    let Some(job) = state
      .job_li
      .iter_mut()
      .find(|j| j.status == CompactionStatus::Submitted)
    else {
      return Ok(None);
    };
    job.status = CompactionStatus::Running;
    job.worker_id = Some(worker_id.into());
    job.epoch = Epoch(job.epoch.0.saturating_add(1));
    job.heartbeat_ms = now_ms;
    job.err_msg = None;
    let claimed = job.clone();
    self.commit_state(ver, state).await?;
    Ok(Some(claimed))
  }

  /// Refreshes worker lease liveness and persists intermediate output SST progress.
  pub async fn heartbeat_job(
    &self,
    job_id: CompactionId,
    worker_id: &str,
    expected_epoch: Epoch,
    output_sst_li: Vec<SstId>,
    now_ms: u64,
  ) -> CompactResult<CompactionJob> {
    let mut state = self.load_latest().await?;
    let ver = state.version;
    let job = find_owned_running(&mut state, job_id, worker_id, expected_epoch)?;
    job.heartbeat_ms = now_ms;
    job.output_sst_li = output_sst_li;
    let updated = job.clone();
    self.commit_state(ver, state).await?;
    Ok(updated)
  }

  /// Marks a running job `Compacted` once all output SSTs are durably written.
  pub async fn mark_compacted(
    &self,
    job_id: CompactionId,
    worker_id: &str,
    expected_epoch: Epoch,
    output_sst_li: Vec<SstId>,
    now_ms: u64,
  ) -> CompactResult<CompactionJob> {
    let mut state = self.load_latest().await?;
    let ver = state.version;
    let job = find_owned_running(&mut state, job_id, worker_id, expected_epoch)?;
    job.status = CompactionStatus::Compacted;
    job.output_sst_li = output_sst_li;
    job.heartbeat_ms = now_ms;
    let updated = job.clone();
    self.commit_state(ver, state).await?;
    Ok(updated)
  }

  /// Records a terminal failure for a running job owned by `worker_id`.
  pub async fn mark_failed(
    &self,
    job_id: CompactionId,
    worker_id: &str,
    expected_epoch: Epoch,
    reason: &str,
    now_ms: u64,
  ) -> CompactResult<CompactionJob> {
    let mut state = self.load_latest().await?;
    let ver = state.version;
    let job = find_owned_running(&mut state, job_id, worker_id, expected_epoch)?;
    job.status = CompactionStatus::Failed;
    job.err_msg = Some(reason.into());
    job.heartbeat_ms = now_ms;
    let updated = job.clone();
    self.commit_state(ver, state).await?;
    Ok(updated)
  }

  /// Moves stale `Running` jobs whose heartbeat expired back to `Submitted`.
  pub async fn reclaim_stale_jobs(
    &self,
    now_ms: u64,
    lease_timeout_ms: u64,
  ) -> CompactResult<Vec<CompactionId>> {
    let mut state = self.load_latest().await?;
    let ver = state.version;
    let mut reclaimed = Vec::new();
    for job in &mut state.job_li {
      if job.status == CompactionStatus::Running
        && now_ms.saturating_sub(job.heartbeat_ms) >= lease_timeout_ms
      {
        job.status = CompactionStatus::Submitted;
        job.worker_id = None;
        job.epoch = Epoch(job.epoch.0.saturating_add(1));
        job.heartbeat_ms = now_ms;
        reclaimed.push(job.id);
      }
    }
    if !reclaimed.is_empty() {
      self.commit_state(ver, state).await?;
    }
    Ok(reclaimed)
  }

  /// Releases all `Running` jobs owned by `worker_id` during graceful shutdown.
  pub async fn release_worker_jobs(&self, worker_id: &str) -> CompactResult<usize> {
    let mut state = self.load_latest().await?;
    let ver = state.version;
    let mut released = 0_usize;
    for job in &mut state.job_li {
      if job.status == CompactionStatus::Running && job.worker_id.as_deref() == Some(worker_id) {
        job.status = CompactionStatus::Submitted;
        job.worker_id = None;
        released += 1;
      }
    }
    if released > 0 {
      self.commit_state(ver, state).await?;
    }
    Ok(released)
  }

  /// Marks a `Compacted` job as `Committed` after the coordinator updates its manifest.
  pub async fn commit_job(&self, job_id: CompactionId) -> CompactResult<CompactionJob> {
    let mut state = self.load_latest().await?;
    let ver = state.version;
    let job = state
      .job_li
      .iter_mut()
      .find(|j| j.id == job_id)
      .ok_or(CompactErr::NotFound)?;
    if job.status != CompactionStatus::Compacted {
      return Err(CompactErr::InvalidState);
    }
    job.status = CompactionStatus::Committed;
    let committed = job.clone();
    self.commit_state(ver, state).await?;
    Ok(committed)
  }

  /// Advances the GC safety low-watermark monotonically and atomically.
  pub async fn update_gc_watermark(&self, watermark: GcWatermark) -> CompactResult<GcWatermark> {
    let mut state = self.load_latest().await?;
    let ver = state.version;
    state.watermark.validate_advance(&watermark)?;
    state.watermark = watermark.clone();
    self.commit_state(ver, state).await?;
    Ok(watermark)
  }

  fn version_key(&self, ver: u64) -> CompactResult<ObjKey> {
    let raw = format!("{}{ver:020}.acmp", self.prefix);
    Ok(ObjKey::parse(&raw)?)
  }
}

fn find_owned_running<'a>(
  state: &'a mut CompactionsState,
  job_id: CompactionId,
  worker_id: &str,
  expected_epoch: Epoch,
) -> CompactResult<&'a mut CompactionJob> {
  let job = state
    .job_li
    .iter_mut()
    .find(|j| j.id == job_id)
    .ok_or(CompactErr::NotFound)?;
  // Check fencing epoch before status so reclaimed zombie workers receive StaleEpoch.
  if job.epoch != expected_epoch {
    return Err(CompactErr::StaleEpoch {
      expected: job.epoch,
      actual: expected_epoch,
    });
  }
  if job.status != CompactionStatus::Running {
    return Err(CompactErr::InvalidState);
  }
  if job.worker_id.as_deref() != Some(worker_id) {
    return Err(CompactErr::JobNotOwned);
  }
  Ok(job)
}
