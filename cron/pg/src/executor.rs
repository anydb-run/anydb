//! PostgreSQL cron execution adapter over real SQL sessions.

use core::future::Future;

use anydb_spi_cron::{
  CronAction, CronEngineExecutor, CronEngineKind, CronErr, CronExecOutcome, CronJobMeta,
  CronResult, WORKER_ACTION_PREFIX,
};

/// Per-session SQL execution seam used by [`PgCronExecutor`].
///
/// Implementations execute `command` in a real session authenticated as `username`
/// against `database`, so DML fires `BEFORE`/`AFTER` triggers, indexes, constraints,
/// and CDC just like ordinary SQL statements.
pub trait PgCronSqlSession {
  /// Executes one cron command in the requested database and role context.
  fn execute_sql(
    &self,
    database: &str,
    username: &str,
    command: &str,
  ) -> impl Future<Output = CronResult<CronExecOutcome>>;
}

/// PostgreSQL cron engine executor backed by a SQL session implementation.
pub struct PgCronExecutor<S> {
  session: S,
}

impl<S> PgCronExecutor<S> {
  /// Wraps a SQL session provider.
  pub const fn new(session: S) -> Self {
    Self { session }
  }

  /// Borrows the underlying session provider.
  pub const fn session(&self) -> &S {
    &self.session
  }
}

impl<S: PgCronSqlSession> CronEngineExecutor for PgCronExecutor<S> {
  async fn execute(&self, job: &CronJobMeta, _fire_sec: i64) -> CronResult<CronExecOutcome> {
    match &job.action {
      CronAction::EngineCmd {
        engine,
        db_name,
        cmd,
      } => {
        if *engine != CronEngineKind::Pg {
          return Err(CronErr::Target(
            format!("pg_cron executor cannot run {engine:?} engine jobs").into(),
          ));
        }
        if cmd.trim_start().starts_with(WORKER_ACTION_PREFIX) {
          return Err(CronErr::Target(Box::from(
            "worker:/// commands must be stored as CronAction::WorkerFn",
          )));
        }
        self
          .session
          .execute_sql(db_name, job.username.as_ref(), cmd)
          .await
      }
      CronAction::WorkerFn { target, .. } => Err(CronErr::Target(
        format!("worker action `{target}` must be routed to the worker executor").into(),
      )),
      CronAction::TriggerEvent { .. } => Err(CronErr::Target(Box::from(
        "trigger-event actions must be routed to the trigger outbox executor",
      ))),
    }
  }
}
