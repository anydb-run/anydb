//! Per-core `!Send` static-dispatch traits for shard-local cron scheduling.

use core::{fmt::Debug, future::Future, ops::Deref};

use anydb_spi_type::{JobId, TenantId};

use crate::{
  error::CronResult,
  types::{CronClaim, CronClaimReq, CronExecOutcome, CronJobMeta, CronRunRecord, CronRunStatus},
};

/// Persistent shard-local cron metadata, due-time index, and run history store.
pub trait CronStore {
  /// Store-issued read-only claim credential returned by [`Self::claim_due`]
  /// and accepted only by [`Self::complete_run`].
  type Claim: Deref<Target = CronClaim> + Debug;

  /// Inserts or replaces a job and updates its due-time index entry.
  fn upsert_job(&self, job: CronJobMeta) -> impl Future<Output = CronResult<()>>;

  /// Deletes a job and removes its due-time index entry.
  fn remove_job(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
  ) -> impl Future<Output = CronResult<bool>>;

  /// Reads one job by `(tenant_id, job_id)`.
  fn get_job(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
  ) -> impl Future<Output = CronResult<Option<CronJobMeta>>>;

  /// Lists jobs owned by `tenant_id`.
  fn list_job(&self, tenant_id: TenantId) -> impl Future<Output = CronResult<Vec<CronJobMeta>>>;

  /// Polls enabled jobs whose `next_fire_sec <= now_sec`, ordered by fire time.
  fn poll_due(
    &self,
    now_sec: i64,
    limit: usize,
  ) -> impl Future<Output = CronResult<Vec<CronJobMeta>>>;

  /// Polls in-flight `Running` runs whose lease expired at or before `now_ms`.
  fn poll_expired_run(
    &self,
    now_ms: u64,
    limit: usize,
  ) -> impl Future<Output = CronResult<Vec<CronRunRecord>>>;

  /// Atomically claims one due firing or takes over an expired `Running` lease in a shard txn.
  ///
  /// Advances `CronJobMeta.next_fire_sec` on a fresh due claim and writes/updates the
  /// `(tenant_id, job_id, fire_sec)` run row in `Running` state with incremented `claim_gen`.
  /// Returns [`crate::CronErr::EpochFenced`] when the tenant shard epoch differs from `req.owner_epoch`.
  fn claim_due(&self, req: CronClaimReq) -> impl Future<Output = CronResult<Option<Self::Claim>>>;

  /// Completes a running attempt only under its original storage shard, holder and epoch,
  /// with the same executing node and claim generation.
  fn complete_run(
    &self,
    claim: &Self::Claim,
    finished_sec: i64,
    status: CronRunStatus,
    err_msg: Option<Box<str>>,
  ) -> impl Future<Output = CronResult<()>>;

  /// Lists recent execution records for `(tenant_id, job_id)` ordered by `fire_sec` descending,
  /// optionally resuming strictly before `before_fire_sec`.
  fn list_run(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
    before_fire_sec: Option<i64>,
    limit: usize,
  ) -> impl Future<Output = CronResult<Vec<CronRunRecord>>>;

  /// Completes a running attempt and records the engine outcome.
  ///
  /// Implementations that store `job_pid` and `return_message` should override this method;
  /// the default delegates to [`Self::complete_run`] so existing stores remain valid.
  fn complete_run_with_outcome(
    &self,
    claim: &Self::Claim,
    finished_sec: i64,
    status: CronRunStatus,
    outcome: CronExecOutcome,
  ) -> impl Future<Output = CronResult<()>> {
    let err_msg = if status == CronRunStatus::Failed && !outcome.return_message.is_empty() {
      Some(outcome.return_message)
    } else {
      None
    };
    async move {
      self
        .complete_run(claim, finished_sec, status, err_msg)
        .await
    }
  }
}

/// Target executor invoked when a cron job fires.
///
/// The idempotency key for each invocation is `(job.tenant_id, job.job_id, fire_sec)`.
/// Note: lease-based atomic claim does NOT guarantee external side-effect exactly-once
/// if a worker crashes mid-execution and lease takeover occurs.
pub trait CronTarget {
  /// Executes `job` for scheduled timestamp `fire_sec`.
  fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> impl Future<Output = CronResult<()>>;

  /// Executes `job` and returns structured engine execution details.
  ///
  /// Targets that only report success or failure keep the default empty outcome.
  fn execute_outcome(
    &self,
    job: &CronJobMeta,
    fire_sec: i64,
  ) -> impl Future<Output = CronResult<CronExecOutcome>> {
    async move {
      self.execute(job, fire_sec).await?;
      Ok(CronExecOutcome::default())
    }
  }
}

/// Statically dispatched executor for one cron engine kind.
pub trait CronEngineExecutor {
  /// Executes one claimed job firing and returns its process id and return message.
  fn execute(
    &self,
    job: &CronJobMeta,
    fire_sec: i64,
  ) -> impl Future<Output = CronResult<CronExecOutcome>>;
}
