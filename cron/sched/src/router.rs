//! Static cron action router dispatching by [`CronEngineKind`].

use anydb_spi_cron::{
  CronAction, CronEngineExecutor, CronEngineKind, CronExecOutcome, CronJobMeta, CronResult,
  CronTarget,
};

/// Statically dispatched router holding one executor per [`CronEngineKind`].
pub struct CronDispatchRouter<Pg, Worker, Trigger> {
  pg: Pg,
  worker: Worker,
  trigger: Trigger,
}

impl<Pg, Worker, Trigger> CronDispatchRouter<Pg, Worker, Trigger> {
  /// Creates a router from PostgreSQL, worker, and trigger-event executors.
  pub const fn new(pg: Pg, worker: Worker, trigger: Trigger) -> Self {
    Self {
      pg,
      worker,
      trigger,
    }
  }
}

impl<Pg, Worker, Trigger> CronEngineExecutor for CronDispatchRouter<Pg, Worker, Trigger>
where
  Pg: CronEngineExecutor,
  Worker: CronEngineExecutor,
  Trigger: CronEngineExecutor,
{
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<CronExecOutcome> {
    let kind = match &job.action {
      CronAction::EngineCmd { engine, .. } => *engine,
      CronAction::WorkerFn { .. } => CronEngineKind::Worker,
      CronAction::TriggerEvent { .. } => CronEngineKind::TriggerEvent,
    };
    match kind {
      CronEngineKind::Pg => self.pg.execute(job, fire_sec).await,
      CronEngineKind::Worker => self.worker.execute(job, fire_sec).await,
      CronEngineKind::TriggerEvent => self.trigger.execute(job, fire_sec).await,
    }
  }
}

impl<Pg, Worker, Trigger> CronTarget for CronDispatchRouter<Pg, Worker, Trigger>
where
  Pg: CronEngineExecutor,
  Worker: CronEngineExecutor,
  Trigger: CronEngineExecutor,
{
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    CronEngineExecutor::execute(self, job, fire_sec).await?;
    Ok(())
  }

  async fn execute_outcome(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<CronExecOutcome> {
    CronEngineExecutor::execute(self, job, fire_sec).await
  }
}
