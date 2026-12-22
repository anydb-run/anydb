//! Per-core Epoch-fenced shard cron scheduler loop step.

use std::cell::Cell;

use anydb_spi_cron::{CronAction, CronResult, CronRunRecord, CronRunStatus, CronStore, CronTarget};
use anydb_spi_tenant::TenantId as WorkerTenantId;
use anydb_spi_type::Epoch;
use anydb_spi_worker::{ErrorRecord, ErrorSink};
use cron_tick::CronExpr;
use hlc_clock::HlcTs;

/// Summary counters returned by one [`ShardCronSched::tick`] pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TickStats {
  /// Number of due jobs polled from the ordered time index.
  pub polled: usize,
  /// Number of jobs successfully dispatched and executed.
  pub succeeded: usize,
  /// Number of jobs whose target returned an error (and emitted to `ErrorSink`).
  pub failed: usize,
}

/// Decentralized shard-local cron scheduler guarded by an owner epoch.
pub struct ShardCronSched<C, T, E> {
  owner_epoch: Cell<u64>,
  store: C,
  target: T,
  err_sink: E,
}

impl<C: CronStore, T: CronTarget, E: ErrorSink> ShardCronSched<C, T, E> {
  /// Constructs a scheduler owned at `owner_epoch`.
  pub fn new(owner_epoch: u64, store: C, target: T, err_sink: E) -> Self {
    Self {
      owner_epoch: Cell::new(owner_epoch),
      store,
      target,
      err_sink,
    }
  }

  /// Updates the active owner epoch after shard failover or takeover.
  pub fn set_owner_epoch(&self, epoch: u64) {
    self.owner_epoch.set(epoch);
  }

  /// Returns the current owner epoch held by this scheduler instance.
  pub fn owner_epoch(&self) -> u64 {
    self.owner_epoch.get()
  }

  /// Polls due jobs `<= now_sec`, fences before dispatch, runs targets, and logs results.
  pub async fn tick(&self, now_sec: i64, limit: usize) -> CronResult<TickStats> {
    let due_li = self.store.poll_due(now_sec, limit).await?;
    let mut stats = TickStats {
      polled: due_li.len(),
      ..TickStats::default()
    };
    let epoch = self.owner_epoch.get();

    for job in due_li {
      let expr = CronExpr::parse(&job.expr)?;
      let next_fire_sec = expr.next_fire_sec(now_sec, job.tz_offset_sec)?;
      let fire_sec = job.next_fire_sec;

      // Fence and advance the due-time index BEFORE executing the target to prevent double-fire.
      self
        .store
        .advance_schedule(
          job.tenant_id,
          job.job_id,
          fire_sec,
          next_fire_sec,
          Epoch::new(epoch),
        )
        .await?;

      let res = self.target.execute(&job, fire_sec).await;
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
          let _ = self
            .err_sink
            .record_error(ErrorRecord {
              event_id: job.job_id.get(),
              tenant_id: WorkerTenantId::from_nonzero(job.tenant_id.nonzero()),
              target_path,
              err_code: Box::from("CRON_EXEC_FAILED"),
              err_msg: msg.clone(),
              ts: HlcTs::new(now_sec.max(0) as u64 * 1000, 0),
              attempt: 1,
            })
            .await;
          (CronRunStatus::Failed, Some(msg))
        }
      };

      self
        .store
        .record_run(CronRunRecord {
          job_id: job.job_id,
          tenant_id: job.tenant_id,
          fire_sec,
          finished_sec: now_sec,
          status,
          err_msg,
        })
        .await?;
    }

    Ok(stats)
  }
}
