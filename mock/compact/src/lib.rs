//! Deterministic fault-injecting remote compaction scheduler double.

#![forbid(unsafe_code)]

pub mod conformance;

use std::{
  cell::RefCell,
  collections::{BTreeSet, VecDeque},
};

use anydb_spi_compact::{
  CompactErr, CompactProgress, CompactResult, CompactScheduler, CompactState, CompactionJob,
  CompactionJobState, CompactionManifestFence, GcWatermark, PublishedManifestProof, SstId,
};
use anydb_spi_type::{Epoch, JobId, ShardId};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

/// Fault-injection knobs for [`MockCompactScheduler`].
#[derive(Debug, Clone, Default)]
pub struct MockCompactFault {
  /// Overrides the active manifest version checked during `commit_job`.
  pub manifest_ver_override: Option<u64>,
  /// Returns `Unavailable` on the next `N` `heartbeat_job` calls.
  pub hang_progress_cnt: u64,
  /// Persists the partial progress snapshot even when a heartbeat hang fires.
  pub hang_keep_partial: bool,
  /// Returns `Unavailable` before applying state changes on the next `N` `commit_job` calls.
  pub fail_before_commit_cnt: u64,
  /// Persists the commit transition and then returns `Unavailable` on the next `N` `commit_job` calls.
  pub drop_commit_ack_cnt: u64,
  /// Forces all scheduler calls to return `Unavailable` with this message.
  pub unavailable_msg: Option<Box<str>>,
}

struct SchedulerState {
  clock_ms: u64,
  version: u64,
  epoch: Epoch,
  manifest_fence: CompactionManifestFence,
  next_job_id: u64,
  watermark: GcWatermark,
  job_map: HashMap<JobId, CompactionJob>,
  job_order_li: Vec<JobId>,
  submitted_q: VecDeque<JobId>,
  running_set: BTreeSet<JobId>,
  committed_base_ver_set: HashSet<u64>,
  committed_pub_ver_set: HashSet<u64>,
  progress_map: HashMap<JobId, CompactProgress>,
  fault: MockCompactFault,
}

impl SchedulerState {
  fn ensure_available(&self) -> CompactResult<()> {
    if let Some(msg) = &self.fault.unavailable_msg {
      return Err(CompactErr::Unavailable(msg.clone()));
    }
    Ok(())
  }

  fn bump_version(&mut self) {
    self.version = self.version.saturating_add(1);
  }

  fn owned_job_mut(
    &mut self,
    job_id: JobId,
    worker_id: &str,
    expected_epoch: Epoch,
  ) -> CompactResult<&mut CompactionJob> {
    let job = self
      .job_map
      .get_mut(&job_id)
      .ok_or(CompactErr::JobNotFound(job_id))?;
    // Check fencing epoch before state so reclaimed jobs report StaleEpoch.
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
}

/// Per-core `!Send` in-memory [`CompactScheduler`] with fault injection.
pub struct MockCompactScheduler {
  state: RefCell<SchedulerState>,
}

impl Default for MockCompactScheduler {
  fn default() -> Self {
    Self::new(Epoch(1), 1, 0)
  }
}

impl MockCompactScheduler {
  /// Creates a scheduler initialized at `epoch`, `manifest_ver`, and `min_l0_ulid_ms`.
  pub fn new(epoch: Epoch, manifest_ver: u64, min_l0_ulid_ms: u64) -> Self {
    Self {
      state: RefCell::new(SchedulerState {
        clock_ms: 0,
        version: 0,
        epoch,
        manifest_fence: CompactionManifestFence {
          compactor_epoch: epoch,
          manifest_ver,
          min_l0_ulid_ms,
        },
        next_job_id: 1,
        watermark: GcWatermark::default(),
        job_map: HashMap::new(),
        job_order_li: Vec::new(),
        submitted_q: VecDeque::new(),
        running_set: BTreeSet::new(),
        committed_base_ver_set: HashSet::new(),
        committed_pub_ver_set: HashSet::new(),
        progress_map: HashMap::new(),
        fault: MockCompactFault::default(),
      }),
    }
  }

  /// Returns the current deterministic logical clock timestamp in milliseconds.
  pub fn clock_ms(&self) -> u64 {
    self.state.borrow().clock_ms
  }

  /// Advances the deterministic logical clock by `delta_ms`.
  pub fn advance_ms(&self, delta_ms: u64) -> u64 {
    let mut state = self.state.borrow_mut();
    state.clock_ms = state.clock_ms.saturating_add(delta_ms);
    state.clock_ms
  }

  /// Advances the coordinator fencing epoch strictly monotonically.
  pub fn advance_epoch(&self, epoch: Epoch) -> CompactResult<Epoch> {
    let mut state = self.state.borrow_mut();
    if epoch <= state.epoch {
      return Err(CompactErr::StaleEpoch {
        expected: Epoch(state.epoch.0.saturating_add(1)),
        actual: epoch,
      });
    }
    state.epoch = epoch;
    state.manifest_fence.compactor_epoch = epoch;
    state.bump_version();
    Ok(epoch)
  }

  /// Advances the active manifest version strictly monotonically.
  pub fn advance_manifest_ver(&self, ver: u64) -> CompactResult<u64> {
    let mut state = self.state.borrow_mut();
    if ver <= state.manifest_fence.manifest_ver {
      return Err(CompactErr::ManifestVersionMismatch {
        expected: state.manifest_fence.manifest_ver.saturating_add(1),
        actual: ver,
      });
    }
    state.manifest_fence.manifest_ver = ver;
    state.bump_version();
    Ok(ver)
  }

  /// Replaces the active fault-injection knobs.
  pub fn set_fault(&self, fault: MockCompactFault) {
    self.state.borrow_mut().fault = fault;
  }

  /// Returns a snapshot of the active fault-injection knobs.
  pub fn fault(&self) -> MockCompactFault {
    self.state.borrow().fault.clone()
  }

  /// Returns the latest recorded progress snapshot for `job_id`, if any.
  pub fn progress(&self, job_id: JobId) -> Option<CompactProgress> {
    self.state.borrow().progress_map.get(&job_id).cloned()
  }
}

impl CompactScheduler for MockCompactScheduler {
  async fn plan_jobs(
    &self,
    shard: ShardId,
    input_sst_li: Vec<SstId>,
    target_level: u8,
    fence: CompactionManifestFence,
    now_ms: u64,
  ) -> CompactResult<CompactionJob> {
    let mut state = self.state.borrow_mut();
    state.ensure_available()?;
    if input_sst_li.is_empty() {
      return Err(CompactErr::InvalidInput(
        "input_sst_li must not be empty".into(),
      ));
    }
    fence.validate_epoch(state.epoch)?;
    fence.validate_ulid_monotonic(state.manifest_fence.min_l0_ulid_ms)?;
    if fence.manifest_ver < state.manifest_fence.manifest_ver {
      return Err(CompactErr::ManifestVersionMismatch {
        expected: state.manifest_fence.manifest_ver,
        actual: fence.manifest_ver,
      });
    }

    let id = JobId::new(state.next_job_id)
      .ok_or_else(|| CompactErr::Internal("job id exhausted".into()))?;
    state.next_job_id = state.next_job_id.saturating_add(1);
    state.manifest_fence = fence;
    state.clock_ms = state.clock_ms.max(now_ms);
    state.bump_version();

    let job = CompactionJob {
      id,
      shard,
      input_sst_li,
      output_sst_li: Vec::new(),
      target_level,
      state: CompactionJobState::Submitted,
      worker_id: None,
      epoch: state.epoch,
      manifest_ver: fence.manifest_ver,
      published_manifest_ver: None,
      heartbeat_ms: now_ms,
      err_msg: None,
    };
    state.job_order_li.push(id);
    state.submitted_q.push_back(id);
    state.job_map.insert(id, job.clone());
    Ok(job)
  }

  async fn claim_job(&self, worker_id: &str, now_ms: u64) -> CompactResult<Option<CompactionJob>> {
    let mut state = self.state.borrow_mut();
    state.ensure_available()?;
    let mut target_id = None;
    while let Some(id) = state.submitted_q.pop_front() {
      if state
        .job_map
        .get(&id)
        .is_some_and(|job| job.state == CompactionJobState::Submitted)
      {
        target_id = Some(id);
        break;
      }
    }
    let Some(job_id) = target_id else {
      return Ok(None);
    };
    let claimed = {
      let job = state
        .job_map
        .get_mut(&job_id)
        .ok_or(CompactErr::JobNotFound(job_id))?;
      job.state = CompactionJobState::Running;
      job.worker_id = Some(worker_id.into());
      job.epoch = Epoch(job.epoch.0.saturating_add(1));
      job.heartbeat_ms = now_ms;
      job.err_msg = None;
      job.clone()
    };
    state.running_set.insert(job_id);
    state.clock_ms = state.clock_ms.max(now_ms);
    state.bump_version();
    Ok(Some(claimed))
  }

  async fn heartbeat_job(
    &self,
    job_id: JobId,
    worker_id: &str,
    expected_epoch: Epoch,
    progress: CompactProgress,
  ) -> CompactResult<CompactionJob> {
    let mut state = self.state.borrow_mut();
    state.ensure_available()?;
    let _ = state.owned_job_mut(job_id, worker_id, expected_epoch)?;

    if state.fault.hang_progress_cnt > 0 {
      state.fault.hang_progress_cnt -= 1;
      if state.fault.hang_keep_partial {
        state.progress_map.insert(job_id, progress);
      }
      return Err(CompactErr::Unavailable("partial progress hang".into()));
    }

    let updated_ms = progress.updated_ms;
    let output_sst_li = progress.output_sst_li.clone();
    state.progress_map.insert(job_id, progress);
    let updated = {
      let job = state
        .job_map
        .get_mut(&job_id)
        .ok_or(CompactErr::JobNotFound(job_id))?;
      job.heartbeat_ms = updated_ms;
      job.output_sst_li = output_sst_li;
      job.clone()
    };
    state.clock_ms = state.clock_ms.max(updated_ms);
    state.bump_version();
    Ok(updated)
  }

  async fn reclaim_stale_jobs(
    &self,
    now_ms: u64,
    lease_timeout_ms: u64,
  ) -> CompactResult<Vec<JobId>> {
    let mut state = self.state.borrow_mut();
    let st = &mut *state;
    st.ensure_available()?;
    let mut reclaimed = Vec::new();
    for &id in &st.running_set {
      if let Some(job) = st.job_map.get_mut(&id)
        && job.state == CompactionJobState::Running
        && now_ms.saturating_sub(job.heartbeat_ms) >= lease_timeout_ms
      {
        job.state = CompactionJobState::Submitted;
        job.worker_id = None;
        job.epoch = Epoch(job.epoch.0.saturating_add(1));
        job.heartbeat_ms = now_ms;
        reclaimed.push(id);
      }
    }
    for &id in &reclaimed {
      st.running_set.remove(&id);
      st.submitted_q.push_back(id);
    }
    if !reclaimed.is_empty() {
      st.clock_ms = st.clock_ms.max(now_ms);
      st.bump_version();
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
    let mut state = self.state.borrow_mut();
    state.ensure_available()?;
    let updated = {
      let job = state.owned_job_mut(job_id, worker_id, expected_epoch)?;
      job.state = CompactionJobState::Compacted;
      job.output_sst_li = output_sst_li;
      job.heartbeat_ms = now_ms;
      job.clone()
    };
    state.running_set.remove(&job_id);
    state.clock_ms = state.clock_ms.max(now_ms);
    state.bump_version();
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
    let mut state = self.state.borrow_mut();
    state.ensure_available()?;
    let updated = {
      let job = state.owned_job_mut(job_id, worker_id, expected_epoch)?;
      job.state = CompactionJobState::Failed;
      job.err_msg = Some(reason.into());
      job.heartbeat_ms = now_ms;
      job.clone()
    };
    state.running_set.remove(&job_id);
    state.clock_ms = state.clock_ms.max(now_ms);
    state.bump_version();
    Ok(updated)
  }

  async fn commit_job(
    &self,
    proof: PublishedManifestProof,
    now_ms: u64,
  ) -> CompactResult<CompactionJob> {
    let mut state = self.state.borrow_mut();
    state.ensure_available()?;
    if state.fault.fail_before_commit_cnt > 0 {
      state.fault.fail_before_commit_cnt -= 1;
      return Err(CompactErr::Unavailable(
        "injected pre-commit failure".into(),
      ));
    }
    let override_ver = state.fault.manifest_ver_override;
    let cur_manifest_ver = state.manifest_fence.manifest_ver;
    let version_claimed = state
      .committed_pub_ver_set
      .contains(&proof.published_manifest_ver)
      || state
        .committed_base_ver_set
        .contains(&proof.base_manifest_ver);
    enum Outcome {
      Replay(CompactionJob),
      Committed(CompactionJob),
    }
    let outcome = {
      let job = state
        .job_map
        .get_mut(&proof.job_id)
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
        if let Some(expected_ver) = override_ver {
          if proof.base_manifest_ver != expected_ver {
            return Err(CompactErr::ManifestVersionMismatch {
              expected: expected_ver,
              actual: proof.base_manifest_ver,
            });
          }
          if job.manifest_ver != expected_ver {
            return Err(CompactErr::ManifestVersionMismatch {
              expected: expected_ver,
              actual: job.manifest_ver,
            });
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
        }
        if proof.published_manifest_ver <= proof.base_manifest_ver {
          return Err(CompactErr::InvalidInput(
            "published_manifest_ver must advance beyond base_manifest_ver".into(),
          ));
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
        state.running_set.remove(&committed.id);
        state.committed_base_ver_set.insert(committed.manifest_ver);
        if let Some(pub_ver) = committed.published_manifest_ver {
          state.committed_pub_ver_set.insert(pub_ver);
        }
        if override_ver.is_none() {
          state.manifest_fence.manifest_ver = cur_manifest_ver.max(proof.published_manifest_ver);
        }
        state.clock_ms = state.clock_ms.max(now_ms);
        state.bump_version();
        if state.fault.drop_commit_ack_cnt > 0 {
          state.fault.drop_commit_ack_cnt -= 1;
          return Err(CompactErr::Unavailable(
            "injected commit ack loss after state transition".into(),
          ));
        }
        Ok(committed)
      }
    }
  }

  async fn update_gc_watermark(&self, watermark: GcWatermark) -> CompactResult<GcWatermark> {
    let mut state = self.state.borrow_mut();
    state.ensure_available()?;
    state.watermark.validate_advance(watermark)?;
    state.watermark = watermark;
    state.bump_version();
    Ok(watermark)
  }

  async fn load_state(&self) -> CompactResult<CompactState> {
    let state = self.state.borrow();
    state.ensure_available()?;
    let job_li = state
      .job_order_li
      .iter()
      .filter_map(|id| state.job_map.get(id).cloned())
      .collect();
    Ok(CompactState {
      version: state.version,
      epoch: state.epoch,
      manifest_fence: state.manifest_fence,
      next_job_id: state.next_job_id,
      job_li,
      watermark: state.watermark,
    })
  }
}
