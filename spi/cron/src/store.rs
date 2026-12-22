//! Per-core `!Send` static-dispatch traits for shard-local cron scheduling.

use core::future::Future;

use anydb_spi_type::{Epoch, JobId, TenantId};

use crate::{
  error::CronResult,
  types::{CronJobMeta, CronRunRecord},
};

/// Persistent shard-local cron metadata, due-time index, and run history store.
pub trait CronStore {
  /// Inserts or replaces a job and updates its due-time index entry.
  fn upsert_job(&self, job: CronJobMeta) -> impl Future<Output = CronResult<()>>;

  /// Deletes a job and removes its due-time index entry.
  fn remove_job(&self, tenant_id: TenantId, job_id: JobId) -> impl Future<Output = CronResult<bool>>;

  /// Reads one job by `(tenant_id, job_id)`.
  fn get_job(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
  ) -> impl Future<Output = CronResult<Option<CronJobMeta>>>;

  /// Lists jobs owned by `tenant_id`.
  fn list_jobs(&self, tenant_id: TenantId) -> impl Future<Output = CronResult<Vec<CronJobMeta>>>;

  /// Polls enabled jobs whose `next_fire_sec <= now_sec`, ordered by fire time.
  fn poll_due(
    &self,
    now_sec: i64,
    limit: usize,
  ) -> impl Future<Output = CronResult<Vec<CronJobMeta>>>;

  /// Atomically moves a job's due index from `old_fire_sec` to `next_fire_sec` under `owner_epoch`.
  ///
  /// Must return [`crate::CronErr::EpochFenced`] when the store epoch exceeds `owner_epoch`.
  fn advance_schedule(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
    old_fire_sec: i64,
    next_fire_sec: i64,
    owner_epoch: Epoch,
  ) -> impl Future<Output = CronResult<()>>;

  /// Appends an execution history record.
  fn record_run(&self, rec: CronRunRecord) -> impl Future<Output = CronResult<()>>;

  /// Lists recent execution records for `job_id`.
  fn list_runs(
    &self,
    job_id: JobId,
    limit: usize,
  ) -> impl Future<Output = CronResult<Vec<CronRunRecord>>>;
}

/// Target executor invoked when a cron job fires.
pub trait CronTarget {
  /// Executes `job` for scheduled timestamp `fire_sec`.
  fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> impl Future<Output = CronResult<()>>;
}
