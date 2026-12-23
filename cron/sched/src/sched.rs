//! Per-core Epoch-fenced shard cron scheduler loop step.

use std::cell::Cell;

use anydb_spi_cron::{
  CronAction, CronClaim, CronClaimReq, CronErr, CronJobMeta, CronResult, CronRunStatus, CronStore,
  CronTarget,
};
use anydb_spi_type::{Epoch, TenantId as WorkerTenantId};
use anydb_spi_worker::{ErrorRecord, ErrorSink};
use cron_tick::CronExpr;
use hlc_clock::HlcTs;

const DEFAULT_LEASE_MS: u64 = 30_000;

/// Summary counters returned by one [`ShardCronSched::tick`] pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TickStats {
  /// Number of due or expired-lease jobs polled for dispatch.
  pub polled: usize,
  /// Number of jobs successfully dispatched and executed.
  pub succeeded: usize,
  /// Number of jobs whose target returned an error (and emitted to `ErrorSink`).
  pub failed: usize,
}

/// Decentralized shard-local cron scheduler guarded by an owner epoch and execution node id.
pub struct ShardCronSched<C, T, E> {
  owner_epoch: Cell<u64>,
  owner_node: Cell<u64>,
  lease_ms: u64,
  store: C,
  target: T,
  err_sink: E,
}

impl<C: CronStore, T: CronTarget, E: ErrorSink> ShardCronSched<C, T, E> {
  /// Constructs a scheduler owned at `owner_epoch` with default node id `1`.
  pub fn new(owner_epoch: u64, store: C, target: T, err_sink: E) -> Self {
    Self {
      owner_epoch: Cell::new(owner_epoch),
      owner_node: Cell::new(1),
      lease_ms: DEFAULT_LEASE_MS,
      store,
      target,
      err_sink,
    }
  }

  /// Sets the compute node identifier recorded on claimed `CronRunRow`s.
  #[must_use]
  pub fn with_owner_node(self, node_id: u64) -> Self {
    self.owner_node.set(node_id);
    self
  }

  /// Sets the lease duration in milliseconds for claimed runs.
  #[must_use]
  pub fn with_lease_ms(mut self, lease_ms: u64) -> Self {
    self.lease_ms = lease_ms.max(1);
    self
  }

  /// Updates the active owner epoch after shard failover or takeover.
  pub fn set_owner_epoch(&self, epoch: u64) {
    self.owner_epoch.set(epoch);
  }

  /// Returns the current owner epoch held by this scheduler instance.
  pub fn owner_epoch(&self) -> u64 {
    self.owner_epoch.get()
  }

  /// Updates the executing node identifier held by this scheduler instance.
  pub fn set_owner_node(&self, node_id: u64) {
    self.owner_node.set(node_id);
  }

  /// Returns the executing node identifier held by this scheduler instance.
  pub fn owner_node(&self) -> u64 {
    self.owner_node.get()
  }

  async fn execute_and_complete(
    &self,
    job: &CronJobMeta,
    claim: &CronClaim,
    now_sec: i64,
    stats: &mut TickStats,
  ) -> CronResult<()> {
    let res = self.target.execute(job, claim.fire_sec).await;
    let (status, err_msg) = match res {
      Ok(()) => {
        stats.succeeded += 1;
        (CronRunStatus::Succeeded, None)
      }
      Err(err) => {
        stats.failed += 1;
        let msg: Box<str> = err.to_string().into();
        let target_path: Box<str> = match &job.action {
          CronAction::WorkerFn { target, .. } => format!("/{target}").into(),
          CronAction::DbCmd { db_name, .. } => format!("db://{db_name}").into(),
        };
        self
          .err_sink
          .record_error(ErrorRecord {
            event_id: job.job_id.get(),
            tenant_id: WorkerTenantId::from_nonzero(job.tenant_id.nonzero()),
            target_path,
            err_code: Box::from("CRON_EXEC_FAILED"),
            err_msg: msg.clone(),
            ts: HlcTs::new(u64::try_from(now_sec).unwrap_or(0).saturating_mul(1000), 0),
            attempt: claim.attempt,
          })
          .await
          .map_err(|sink_err| CronErr::Store(format!("cron error sink failed: {sink_err}").into()))?;
        (CronRunStatus::Failed, Some(msg))
      }
    };
    self
      .store
      .complete_run(claim, now_sec, status, err_msg)
      .await
  }

  /// Polls expired in-flight leases and due jobs `<= now_sec`, atomically claims them,
  /// executes targets, propagates error-sink failures, and completes run records.
  pub async fn tick(&self, now_sec: i64, limit: usize) -> CronResult<TickStats> {
    if limit == 0 {
      return Ok(TickStats::default());
    }
    let now_ms = u64::try_from(now_sec).unwrap_or(0).saturating_mul(1000);
    let epoch = self.owner_epoch.get();
    let owner_node = self.owner_node.get();
    let mut stats = TickStats::default();

    let expired_li = self.store.poll_expired_run(now_ms, limit).await?;
    for run in expired_li {
      if stats.polled >= limit {
        break;
      }
      let Some(job) = self.store.get_job(run.tenant_id, run.job_id).await? else {
        continue;
      };
      let Some(claim) = self
        .store
        .claim_due(CronClaimReq {
          tenant_id: run.tenant_id,
          job_id: run.job_id,
          fire_sec: run.fire_sec,
          next_fire_sec: job.next_fire_sec,
          now_ms,
          lease_ms: self.lease_ms,
          owner_node,
          owner_epoch: Epoch::new(epoch),
        })
        .await?
      else {
        continue;
      };
      stats.polled += 1;
      self
        .execute_and_complete(&job, &claim, now_sec, &mut stats)
        .await?;
    }

    let remaining = limit.saturating_sub(stats.polled);
    if remaining == 0 {
      return Ok(stats);
    }

    let due_li = self.store.poll_due(now_sec, remaining).await?;
    for job in due_li {
      let expr = CronExpr::parse(&job.expr)?;
      let next_fire_sec = expr.next_fire_sec(now_sec, job.tz_offset_sec)?;
      let fire_sec = job.next_fire_sec;

      let Some(claim) = self
        .store
        .claim_due(CronClaimReq {
          tenant_id: job.tenant_id,
          job_id: job.job_id,
          fire_sec,
          next_fire_sec,
          now_ms,
          lease_ms: self.lease_ms,
          owner_node,
          owner_epoch: Epoch::new(epoch),
        })
        .await?
      else {
        continue;
      };
      stats.polled += 1;
      self
        .execute_and_complete(&job, &claim, now_sec, &mut stats)
        .await?;
    }

    Ok(stats)
  }
}
