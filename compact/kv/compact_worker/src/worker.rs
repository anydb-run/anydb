//! Stateless remote compaction worker facade delegating execution to the unified runner path.

use std::path::PathBuf;

use anydb_kv_compact_spi::CompactionsStore;
use anydb_spi_compact::{CompactErr, CompactResult, SstId};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::JobId;

use crate::runner_exec::{ClockOverride, JobExecOpts, StagingDir, WallMs, execute_one_job};

/// Configuration for one stateless compaction worker instance.
#[derive(Debug, Clone)]
pub struct WorkerCfg {
  /// Stable worker identity written into claimed `.compactions` leases.
  pub worker_id: Box<str>,
  /// LSM level at or above which final tombstones may be dropped safely.
  pub bottommost_level: u8,
  /// Starting monotonic SST ID assigned to newly merged outputs.
  pub next_output_sst_id: u64,
}

/// Summary of one `run_once` execution cycle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerOutcome {
  /// No `Submitted` job was available.
  Idle,
  /// One job finished merging and transitioned to `Compacted`.
  Compacted {
    /// Completed job ID.
    job_id: JobId,
    /// Output SST written to object storage.
    output_sst_id: SstId,
    /// Number of KV entries written after deduplication.
    entry_cnt: usize,
  },
}

/// Stateless worker that merges input SSTs from `ObjStore` without local state.
pub struct CompactionWorker<B> {
  store: CompactionsStore<B>,
  cfg: WorkerCfg,
  next_out_id: u64,
  staging_dir: Option<StagingDir>,
}

impl<B: ObjStore + ObjStreamStore> CompactionWorker<B> {
  /// Constructs a worker attached to `store`.
  pub fn new(store: CompactionsStore<B>, cfg: WorkerCfg) -> Self {
    let next_out_id = cfg.next_output_sst_id;
    Self {
      store,
      cfg,
      next_out_id,
      staging_dir: None,
    }
  }

  /// Binds the local directory used when SST output parts spill to disk.
  pub fn with_staging_dir(mut self, staging_dir: PathBuf) -> Self {
    self.staging_dir = Some(StagingDir::new(staging_dir));
    self
  }

  /// Claims one pending job, merges its input SSTs, writes the merged SST, and marks `Compacted`.
  pub async fn run_once(&mut self, now_ms: u64) -> CompactResult<WorkerOutcome> {
    let Some(claimed) = self
      .store
      .claim_job_with_ext(&self.cfg.worker_id, now_ms)
      .await?
    else {
      return Ok(WorkerOutcome::Idle);
    };
    let job = claimed.job;
    let explicit_id = self.next_out_id;
    self.next_out_id = self.next_out_id.saturating_add(1);
    let opts = JobExecOpts {
      bottommost_level: self.cfg.bottommost_level,
      heartbeat_ms: 0,
      explicit_out_id: Some(explicit_id),
      clock_override: ClockOverride {
        wall: Some(WallMs(now_ms)),
        mono: None,
      },
      released: None,
      retry_cas: false,
      ext: claimed.ext,
      staging_dir: self.staging_dir.as_ref(),
    };
    let Some((output_sst_id, entry_cnt)) =
      execute_one_job(&self.store, &job, &self.cfg.worker_id, &opts).await?
    else {
      return Err(CompactErr::Internal(
        "single-job worker aborted unexpectedly".into(),
      ));
    };
    if output_sst_id.0 >= self.next_out_id {
      self.next_out_id = output_sst_id.0.saturating_add(1);
    }
    Ok(WorkerOutcome::Compacted {
      job_id: job.id,
      output_sst_id,
      entry_cnt,
    })
  }
}
