//! Execution-path alignment tests for the `pg_cron` adapter.

use core::future::Future;
use std::{
  cell::RefCell,
  error::Error as StdError,
  io::Error as IoError,
  pin::Pin,
  rc::Rc,
  task::{Context, Poll, Waker},
};

use anydb_pg_cron::{PgCronExecutor, PgCronSqlSession};
use anydb_spi_cron::{
  CronAction, CronEngineExecutor, CronEngineKind, CronErr, CronExecOutcome, CronJobMeta, CronResult,
};
use anydb_spi_type::{JobId, TenantId};

type TestResult = Result<(), Box<dyn StdError>>;

fn fail(msg: impl Into<String>) -> Box<dyn StdError> {
  Box::new(IoError::other(msg.into()))
}

fn tenant(raw: u64) -> Result<TenantId, Box<dyn StdError>> {
  match TenantId::new(raw) {
    Some(id) => Ok(id),
    None => Err(fail("tenant id must be positive")),
  }
}

fn job_id(raw: u64) -> Result<JobId, Box<dyn StdError>> {
  match JobId::new(raw) {
    Some(id) => Ok(id),
    None => Err(fail("job id must be positive")),
  }
}

fn block_on<F: Future>(mut fut: Pin<Box<F>>) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
  }
}

#[derive(Default)]
struct SessionState {
  calls: Vec<(Box<str>, Box<str>, Box<str>)>,
  fail: bool,
}

#[derive(Clone, Default)]
struct TestSession {
  state: Rc<RefCell<SessionState>>,
}

impl TestSession {
  fn calls(&self) -> Vec<(Box<str>, Box<str>, Box<str>)> {
    self.state.borrow().calls.clone()
  }

  fn set_fail(&self, fail: bool) {
    self.state.borrow_mut().fail = fail;
  }
}

impl PgCronSqlSession for TestSession {
  async fn execute_sql(
    &self,
    database: &str,
    username: &str,
    command: &str,
  ) -> CronResult<CronExecOutcome> {
    let mut state = self.state.borrow_mut();
    if state.fail {
      return Err(CronErr::Target(Box::from("session failed")));
    }
    state
      .calls
      .push((Box::from(database), Box::from(username), Box::from(command)));
    Ok(CronExecOutcome {
      job_pid: 4242,
      return_message: Box::from("ok"),
    })
  }
}

fn job_with(tenant_id: TenantId, action: CronAction) -> Result<CronJobMeta, Box<dyn StdError>> {
  Ok(CronJobMeta {
    job_id: job_id(9)?,
    tenant_id,
    username: Box::from("alice"),
    name: Box::from("exec_job"),
    expr: Box::from("* * * * *"),
    tz_offset_sec: 0,
    action,
    enabled: true,
    next_fire_sec: 100,
  })
}

fn engine_job(
  tenant_id: TenantId,
  engine: CronEngineKind,
  command: &str,
) -> Result<CronJobMeta, Box<dyn StdError>> {
  job_with(
    tenant_id,
    CronAction::EngineCmd {
      engine,
      db_name: Box::from("app"),
      cmd: Box::from(command),
    },
  )
}

#[test]
fn executor_runs_sql_in_target_session_and_rejects_other_actions() -> TestResult {
  let tenant_id = tenant(5)?;
  let session = TestSession::default();
  let executor = PgCronExecutor::new(session.clone());
  assert!(executor.session().calls().is_empty());

  let job = engine_job(tenant_id, CronEngineKind::Pg, "INSERT INTO t VALUES (1)")?;
  let outcome = block_on(Box::pin(executor.execute(&job, 1_000)))?;
  assert_eq!(
    outcome,
    CronExecOutcome {
      job_pid: 4242,
      return_message: Box::from("ok"),
    }
  );
  let calls = session.calls();
  assert_eq!(calls.len(), 1);
  assert_eq!(calls[0].0.as_ref(), "app");
  assert_eq!(calls[0].1.as_ref(), "alice");
  assert_eq!(calls[0].2.as_ref(), "INSERT INTO t VALUES (1)");

  let worker_cmd = engine_job(tenant_id, CronEngineKind::Pg, "worker:///ops/cert/scan")?;
  match block_on(Box::pin(executor.execute(&worker_cmd, 1_000))) {
    Err(CronErr::Target(msg)) => assert!(msg.contains("WorkerFn")),
    other => return Err(fail(format!("expected Target error, got {other:?}"))),
  }

  let wrong_engine = engine_job(tenant_id, CronEngineKind::Worker, "SELECT 1")?;
  match block_on(Box::pin(executor.execute(&wrong_engine, 1_000))) {
    Err(CronErr::Target(msg)) => assert!(msg.contains("cannot run")),
    other => return Err(fail(format!("expected Target error, got {other:?}"))),
  }

  let worker_job = job_with(
    tenant_id,
    CronAction::WorkerFn {
      target: Box::from("ops/cert/scan"),
      payload: Vec::new(),
    },
  )?;
  match block_on(Box::pin(executor.execute(&worker_job, 1_000))) {
    Err(CronErr::Target(msg)) => assert!(msg.contains("worker executor")),
    other => return Err(fail(format!("expected Target error, got {other:?}"))),
  }

  let trigger_job = job_with(
    tenant_id,
    CronAction::TriggerEvent {
      topic: Box::from("ops.topic"),
      payload: Vec::new(),
    },
  )?;
  match block_on(Box::pin(executor.execute(&trigger_job, 1_000))) {
    Err(CronErr::Target(msg)) => assert!(msg.contains("trigger outbox")),
    other => return Err(fail(format!("expected Target error, got {other:?}"))),
  }
  assert_eq!(session.calls().len(), 1);

  session.set_fail(true);
  let failed = engine_job(tenant_id, CronEngineKind::Pg, "SELECT 2")?;
  match block_on(Box::pin(executor.execute(&failed, 1_000))) {
    Err(CronErr::Target(msg)) => assert_eq!(msg.as_ref(), "session failed"),
    other => return Err(fail(format!("expected session failure, got {other:?}"))),
  }
  Ok(())
}
