//! Stateless remote compaction worker executing jobs claimed from `.compactions`.

use anydb_kv_compact_spi::{CompactionsStore, map_obj_err};
use anydb_spi_compact::{CompactProgress, CompactResult, CompactScheduler, SstId};
use anydb_spi_obj::{CodecKind, ObjStore, PutCond};
use anydb_spi_type::JobId;

use crate::sst::{decode_sst, encode_sst, merge_sst_li, sst_obj_key};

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
}

impl<B: ObjStore> CompactionWorker<B> {
  /// Constructs a worker attached to `store`.
  pub fn new(store: CompactionsStore<B>, cfg: WorkerCfg) -> Self {
    let next_out_id = cfg.next_output_sst_id;
    Self {
      store,
      cfg,
      next_out_id,
    }
  }

  /// Claims one pending job, merges its input SSTs, writes the merged SST, and marks `Compacted`.
  pub async fn run_once(&mut self, now_ms: u64) -> CompactResult<WorkerOutcome> {
    let Some(job) = self.store.claim_job(&self.cfg.worker_id, now_ms).await? else {
      return Ok(WorkerOutcome::Idle);
    };

    let scope = self.store.scope();
    let mut decoded_li = Vec::with_capacity(job.input_sst_li.len());
    for sst_id in &job.input_sst_li {
      let key = sst_obj_key(scope, *sst_id)?;
      let raw = match self.store.inner().get(&key).await {
        Ok(raw) => raw,
        Err(err) => {
          let _ = self
            .store
            .mark_failed(
              job.id,
              &self.cfg.worker_id,
              job.epoch,
              &err.to_string(),
              now_ms,
            )
            .await;
          return Err(map_obj_err(err));
        }
      };
      decoded_li.push(decode_sst(&raw.data)?);
    }

    let drop_tombstone = job.target_level >= self.cfg.bottommost_level;
    let merged = merge_sst_li(&decoded_li, drop_tombstone);
    let entry_cnt = merged.len();
    let payload = encode_sst(&merged)?;

    let out_id = SstId(self.next_out_id);
    self.next_out_id = self.next_out_id.saturating_add(1);
    let out_key = sst_obj_key(scope, out_id)?;
    self
      .store
      .inner()
      .put(
        &out_key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .map_err(map_obj_err)?;

    self
      .store
      .heartbeat_job(
        job.id,
        &self.cfg.worker_id,
        job.epoch,
        CompactProgress {
          job_id: job.id,
          processed_byte: payload.len() as u64,
          total_byte: payload.len() as u64,
          output_sst_li: vec![out_id],
          updated_ms: now_ms,
        },
      )
      .await?;
    self
      .store
      .mark_compacted(job.id, &self.cfg.worker_id, job.epoch, vec![out_id], now_ms)
      .await?;

    Ok(WorkerOutcome::Compacted {
      job_id: job.id,
      output_sst_id: out_id,
      entry_cnt,
    })
  }

  /// Releases all running leases owned by this worker during graceful shutdown.
  pub async fn shutdown_release(&self) -> CompactResult<usize> {
    self.store.release_worker_jobs(&self.cfg.worker_id).await
  }
}
