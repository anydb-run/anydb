//! Adapter implementing `anydb_spi_compact::CompactScheduler` over [`CompactionsStore`].

use core::{cell::RefCell, num::NonZeroU64};
use std::collections::BTreeMap;

use anydb_spi_compact::{
  CompactErr as SpiCompactErr, CompactProgress, CompactResult as SpiCompactResult,
  CompactScheduler, CompactState, CompactionJob as SpiCompactionJob, CompactionJobState,
  CompactionManifestFence, GcWatermark as SpiGcWatermark, SstId as SpiSstId,
};
use anydb_spi_obj::{Epoch, ObjErr, ObjStore};
use anydb_spi_type::{Epoch as SpiEpoch, JobId, ShardId};

use crate::{
  error::CompactErr,
  store::CompactionsStore,
  types::{CompactionId, CompactionJob, CompactionStatus, GcWatermark, SstId},
};

#[derive(Debug, Clone, Copy)]
struct JobMeta {
  shard: ShardId,
  manifest_ver: u64,
}

struct FenceState {
  manifest_ver: u64,
  min_l0_ulid_ms: u64,
  job_meta_map: BTreeMap<u64, JobMeta>,
}

/// Zero-overhead per-core `!Send` adapter bridging [`CompactionsStore`] to [`CompactScheduler`].
pub struct SpiCompactionsStore<B> {
  store: CompactionsStore<B>,
  fence: RefCell<FenceState>,
}

impl<B: ObjStore> SpiCompactionsStore<B> {
  /// Wraps `store` with initial `manifest_ver` and `min_l0_ulid_ms` fence floors.
  pub fn new(store: CompactionsStore<B>, manifest_ver: u64, min_l0_ulid_ms: u64) -> Self {
    Self {
      store,
      fence: RefCell::new(FenceState {
        manifest_ver,
        min_l0_ulid_ms,
        job_meta_map: BTreeMap::new(),
      }),
    }
  }

  /// Borrows the underlying [`CompactionsStore`].
  pub fn inner(&self) -> &CompactionsStore<B> {
    &self.store
  }

  fn convert_job(&self, job: CompactionJob) -> SpiCompactResult<SpiCompactionJob> {
    let fallback_shard = ShardId::new(1);
    let id = JobId::new(job.id.0).ok_or_else(|| SpiCompactErr::Internal("zero job id".into()))?;
    let (shard, manifest_ver) = {
      let cur = self.fence.borrow();
      match cur.job_meta_map.get(&job.id.0) {
        Some(m) => (m.shard, m.manifest_ver),
        None => (fallback_shard, cur.manifest_ver),
      }
    };
    Ok(SpiCompactionJob {
      id,
      shard,
      input_sst_li: job.input_sst_li.into_iter().map(|s| SpiSstId(s.0)).collect(),
      output_sst_li: job
        .output_sst_li
        .into_iter()
        .map(|s| SpiSstId(s.0))
        .collect(),
      target_level: job.target_level,
      state: to_spi_state(job.status),
      worker_id: job.worker_id,
      epoch: SpiEpoch(job.epoch.0),
      manifest_ver,
      heartbeat_ms: job.heartbeat_ms,
      err_msg: job.err_msg,
    })
  }
}

impl<B: ObjStore> CompactScheduler for SpiCompactionsStore<B> {
  async fn plan_jobs(
    &self,
    shard: ShardId,
    input_sst_li: Vec<SpiSstId>,
    target_level: u8,
    fence: CompactionManifestFence,
    now_ms: u64,
  ) -> SpiCompactResult<SpiCompactionJob> {
    if input_sst_li.is_empty() {
      return Err(SpiCompactErr::InvalidInput(
        "input_sst_li must not be empty".into(),
      ));
    }
    let state_epoch = SpiEpoch(self.store.epoch().0);
    fence.validate_epoch(state_epoch)?;
    {
      let cur = self.fence.borrow();
      fence.validate_ulid_monotonic(cur.min_l0_ulid_ms)?;
      if fence.manifest_ver < cur.manifest_ver {
        return Err(SpiCompactErr::ManifestVersionMismatch {
          expected: cur.manifest_ver,
          actual: fence.manifest_ver,
        });
      }
    }

    let raw_input = input_sst_li.into_iter().map(|s| SstId(s.0)).collect();
    let job = self
      .store
      .submit_job(raw_input, target_level, now_ms)
      .await
      .map_err(|err| map_err(None, err))?;

    {
      let mut cur = self.fence.borrow_mut();
      cur.manifest_ver = fence.manifest_ver;
      cur.min_l0_ulid_ms = fence.min_l0_ulid_ms;
      cur.job_meta_map.insert(
        job.id.0,
        JobMeta {
          shard,
          manifest_ver: fence.manifest_ver,
        },
      );
    }
    self.convert_job(job)
  }

  async fn claim_job(
    &self,
    worker_id: &str,
    now_ms: u64,
  ) -> SpiCompactResult<Option<SpiCompactionJob>> {
    let Some(job) = self
      .store
      .claim_job(worker_id, now_ms)
      .await
      .map_err(|err| map_err(None, err))?
    else {
      return Ok(None);
    };
    Ok(Some(self.convert_job(job)?))
  }

  async fn heartbeat_job(
    &self,
    job_id: JobId,
    worker_id: &str,
    expected_epoch: SpiEpoch,
    progress: CompactProgress,
  ) -> SpiCompactResult<SpiCompactionJob> {
    let raw_out = progress
      .output_sst_li
      .into_iter()
      .map(|s| SstId(s.0))
      .collect();
    let job = self
      .store
      .heartbeat_job(
        CompactionId(job_id.get()),
        worker_id,
        Epoch(expected_epoch.0),
        raw_out,
        progress.updated_ms,
      )
      .await
      .map_err(|err| map_err(Some(job_id), err))?;
    self.convert_job(job)
  }

  async fn reclaim_stale_jobs(
    &self,
    now_ms: u64,
    lease_timeout_ms: u64,
  ) -> SpiCompactResult<Vec<JobId>> {
    let reclaimed = self
      .store
      .reclaim_stale_jobs(now_ms, lease_timeout_ms)
      .await
      .map_err(|err| map_err(None, err))?;
    reclaimed
      .into_iter()
      .map(|id| JobId::new(id.0).ok_or_else(|| SpiCompactErr::Internal("zero job id".into())))
      .collect()
  }

  async fn mark_compacted(
    &self,
    job_id: JobId,
    worker_id: &str,
    expected_epoch: SpiEpoch,
    output_sst_li: Vec<SpiSstId>,
    now_ms: u64,
  ) -> SpiCompactResult<SpiCompactionJob> {
    let raw_out = output_sst_li.into_iter().map(|s| SstId(s.0)).collect();
    let job = self
      .store
      .mark_compacted(
        CompactionId(job_id.get()),
        worker_id,
        Epoch(expected_epoch.0),
        raw_out,
        now_ms,
      )
      .await
      .map_err(|err| map_err(Some(job_id), err))?;
    self.convert_job(job)
  }

  async fn mark_failed(
    &self,
    job_id: JobId,
    worker_id: &str,
    expected_epoch: SpiEpoch,
    reason: &str,
    now_ms: u64,
  ) -> SpiCompactResult<SpiCompactionJob> {
    let job = self
      .store
      .mark_failed(
        CompactionId(job_id.get()),
        worker_id,
        Epoch(expected_epoch.0),
        reason,
        now_ms,
      )
      .await
      .map_err(|err| map_err(Some(job_id), err))?;
    self.convert_job(job)
  }

  async fn commit_job(
    &self,
    job_id: JobId,
    expected_epoch: SpiEpoch,
    expected_manifest_ver: u64,
    now_ms: u64,
  ) -> SpiCompactResult<SpiCompactionJob> {
    let mut state = self
      .store
      .load_latest()
      .await
      .map_err(|err| map_err(Some(job_id), err))?;
    let ver = state.version;
    let cur_manifest_ver = self.fence.borrow().manifest_ver;
    let committed = {
      let job = state
        .job_li
        .iter_mut()
        .find(|j| j.id.0 == job_id.get())
        .ok_or(SpiCompactErr::JobNotFound(job_id))?;
      if job.status == CompactionStatus::Committed {
        return Err(SpiCompactErr::DuplicateCommit);
      }
      if job.epoch.0 != expected_epoch.0 {
        return Err(SpiCompactErr::StaleEpoch {
          expected: SpiEpoch(job.epoch.0),
          actual: expected_epoch,
        });
      }
      if expected_manifest_ver != cur_manifest_ver {
        return Err(SpiCompactErr::ManifestVersionMismatch {
          expected: cur_manifest_ver,
          actual: expected_manifest_ver,
        });
      }
      if job.status != CompactionStatus::Compacted {
        return Err(SpiCompactErr::InvalidInput(
          "compaction job is not compacted".into(),
        ));
      }
      job.status = CompactionStatus::Committed;
      job.heartbeat_ms = now_ms;
      job.clone()
    };
    self
      .store
      .commit_state(ver, state)
      .await
      .map_err(|err| map_err(Some(job_id), err))?;
    self.fence.borrow_mut().manifest_ver = cur_manifest_ver.saturating_add(1);
    self.convert_job(committed)
  }

  async fn update_gc_watermark(
    &self,
    watermark: SpiGcWatermark,
  ) -> SpiCompactResult<SpiGcWatermark> {
    let mut state = self
      .store
      .load_latest()
      .await
      .map_err(|err| map_err(None, err))?;
    let ver = state.version;
    let next = GcWatermark {
      min_wal_seq: watermark.min_wal_seq,
      min_manifest_ver: watermark.min_manifest_ver,
      protected_sst_li: Vec::new(),
    };
    state
      .watermark
      .validate_advance(&next)
      .map_err(|err| map_err(None, err))?;
    state.watermark.min_wal_seq = watermark.min_wal_seq;
    state.watermark.min_manifest_ver = watermark.min_manifest_ver;
    self
      .store
      .commit_state(ver, state)
      .await
      .map_err(|err| map_err(None, err))?;
    Ok(watermark)
  }

  async fn load_state(&self) -> SpiCompactResult<CompactState> {
    let state = self
      .store
      .load_latest()
      .await
      .map_err(|err| map_err(None, err))?;
    let epoch = SpiEpoch(self.store.epoch().0);
    let manifest_fence = {
      let cur = self.fence.borrow();
      CompactionManifestFence {
        compactor_epoch: epoch,
        manifest_ver: cur.manifest_ver,
        min_l0_ulid_ms: cur.min_l0_ulid_ms,
      }
    };
    let job_li = state
      .job_li
      .into_iter()
      .map(|job| self.convert_job(job))
      .collect::<SpiCompactResult<Vec<_>>>()?;
    Ok(CompactState {
      version: state.version,
      epoch,
      manifest_fence,
      next_job_id: state.next_job_id,
      job_li,
      watermark: SpiGcWatermark {
        min_wal_seq: state.watermark.min_wal_seq,
        min_manifest_ver: state.watermark.min_manifest_ver,
      },
    })
  }
}

const fn to_spi_state(status: CompactionStatus) -> CompactionJobState {
  match status {
    CompactionStatus::Submitted => CompactionJobState::Submitted,
    CompactionStatus::Running => CompactionJobState::Running,
    CompactionStatus::Compacted => CompactionJobState::Compacted,
    CompactionStatus::Committed => CompactionJobState::Committed,
    CompactionStatus::Failed => CompactionJobState::Failed,
  }
}

fn map_err(job_id: Option<JobId>, err: CompactErr) -> SpiCompactErr {
  match err {
    CompactErr::StaleEpoch { expected, actual } => SpiCompactErr::StaleEpoch {
      expected: SpiEpoch(expected.0),
      actual: SpiEpoch(actual.0),
    },
    CompactErr::WatermarkRegression => SpiCompactErr::WatermarkRegression,
    CompactErr::NotFound => {
      let id = job_id.unwrap_or_else(|| JobId::from_nonzero(NonZeroU64::MIN));
      SpiCompactErr::JobNotFound(id)
    }
    CompactErr::JobNotOwned => SpiCompactErr::NotOwned,
    CompactErr::InvalidState => SpiCompactErr::InvalidInput("invalid compaction job state".into()),
    CompactErr::CasConflict => SpiCompactErr::Unavailable("compactions cas conflict".into()),
    CompactErr::CorruptFormat => SpiCompactErr::Internal("corrupt compactions payload".into()),
    CompactErr::Obj(ObjErr::StaleEpoch { expected, actual }) => SpiCompactErr::StaleEpoch {
      expected: SpiEpoch(expected.0),
      actual: SpiEpoch(actual.0),
    },
    CompactErr::Obj(obj_err) => SpiCompactErr::Unavailable(obj_err.to_string().into()),
  }
}
