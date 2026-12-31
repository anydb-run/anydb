//! Bidirectional trigger linkage tests for scheduled DML and trigger-body scheduling.

use core::future::Future;
use std::{
  borrow::Cow,
  cell::RefCell,
  error::Error as StdError,
  io::Error as IoError,
  pin::Pin,
  rc::Rc,
  task::{Context, Poll, Waker},
};

use anydb_pg_cron::{PgCronBackend, PgCronContext, PgCronExecutor, PgCronPlugin, PgCronSqlSession};
use anydb_spi_cron::{
  CronAction, CronAlterReq, CronEngineExecutor, CronEngineKind, CronErr, CronExecOutcome,
  CronJobMeta, CronPruneReq, CronResult, CronRunRecord, CronScheduleReq, WORKER_ACTION_PREFIX,
  parse_action_with_user,
};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginHost, PluginResult, PluginSqlResult, PluginSqlRow,
};
use anydb_spi_type::{DatabaseId, Datum, JobId, OwnedDatum, SqlType, TenantId};
use cron_tick::CronExpr;
use hio_sync::{AbortSource, AbortToken};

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

fn plugin_error(err: PluginErr) -> CronErr {
  CronErr::Target(format!("pg_cron plugin error: {err}").into())
}

fn datum_to_job_id(datum: OwnedDatum) -> CronResult<JobId> {
  match datum {
    OwnedDatum::Int8(raw) => {
      let raw =
        u64::try_from(raw).map_err(|_| CronErr::Target(Box::from("job id conversion overflow")))?;
      JobId::new(raw).ok_or_else(|| CronErr::Target(Box::from("job id must be positive")))
    }
    other => Err(CronErr::Target(
      format!("expected Int8 job id, got {other:?}").into(),
    )),
  }
}

#[derive(Default)]
struct LinkState {
  next_id: u64,
  now_sec: i64,
  jobs: Vec<CronJobMeta>,
  target_rows: Vec<Box<str>>,
  audit_rows: Vec<Box<str>>,
  trigger_events: Vec<Box<str>>,
  scheduled_by_trigger: Vec<JobId>,
}

#[derive(Clone, Default)]
struct LinkBackend {
  state: Rc<RefCell<LinkState>>,
}

impl LinkBackend {
  fn set_now(&self, now_sec: i64) {
    self.state.borrow_mut().now_sec = now_sec;
  }

  fn record_event(&self, event: &str) {
    self
      .state
      .borrow_mut()
      .trigger_events
      .push(Box::from(event));
  }

  fn push_target(&self, row: Box<str>) {
    self.state.borrow_mut().target_rows.push(row);
  }

  fn push_audit(&self, row: Box<str>) {
    self.state.borrow_mut().audit_rows.push(row);
  }

  fn record_scheduled(&self, job_id: JobId) {
    self.state.borrow_mut().scheduled_by_trigger.push(job_id);
  }

  fn jobs(&self) -> Vec<CronJobMeta> {
    self.state.borrow().jobs.clone()
  }

  fn target_rows(&self) -> Vec<Box<str>> {
    self.state.borrow().target_rows.clone()
  }

  fn audit_rows(&self) -> Vec<Box<str>> {
    self.state.borrow().audit_rows.clone()
  }

  fn events(&self) -> Vec<Box<str>> {
    self.state.borrow().trigger_events.clone()
  }

  fn scheduled_by_trigger(&self) -> Vec<JobId> {
    self.state.borrow().scheduled_by_trigger.clone()
  }

  fn schedule_raw(&self, req: CronScheduleReq) -> CronResult<JobId> {
    let mut state = self.state.borrow_mut();
    CronExpr::validate_tz_offset(req.tz_offset_sec)?;
    let expr = CronExpr::parse(&req.expr)?;
    let next_fire_sec = expr.next_fire_sec(req.now_sec, req.tz_offset_sec)?;
    state.next_id = state.next_id.saturating_add(1);
    let raw = state.next_id;
    let Some(job_id) = JobId::new(raw) else {
      return Err(CronErr::Store(Box::from("job id exhausted")));
    };
    let name = match req.name {
      Some(name) => name,
      // Unnamed jobs mirror the upstream NULL jobname column.
      None => Box::from(""),
    };
    state.jobs.push(CronJobMeta {
      job_id,
      tenant_id: req.tenant_id,
      username: req.username,
      name,
      expr: req.expr,
      tz_offset_sec: req.tz_offset_sec,
      action: req.action,
      enabled: req.active,
      next_fire_sec,
    });
    Ok(job_id)
  }
}

impl PgCronBackend for LinkBackend {
  fn schedule(&self, ctx: &PgCronContext, req: CronScheduleReq) -> CronResult<JobId> {
    if req.tenant_id != ctx.tenant_id {
      return Err(CronErr::Store(Box::from("tenant mismatch")));
    }
    self.schedule_raw(req)
  }

  fn alter_job(&self, _ctx: &PgCronContext, _req: CronAlterReq) -> CronResult<()> {
    Ok(())
  }

  fn unschedule_by_id(&self, _ctx: &PgCronContext, _job_id: JobId) -> CronResult<bool> {
    Ok(false)
  }

  fn unschedule_by_name(
    &self,
    _ctx: &PgCronContext,
    _username: &str,
    _name: &str,
  ) -> CronResult<bool> {
    Ok(false)
  }

  fn list_jobs(&self, tenant_id: TenantId) -> CronResult<Vec<CronJobMeta>> {
    Ok(
      self
        .state
        .borrow()
        .jobs
        .iter()
        .filter(|job| job.tenant_id == tenant_id)
        .cloned()
        .collect(),
    )
  }

  fn list_runs(
    &self,
    _tenant_id: TenantId,
    _job_id: JobId,
    _before_fire_sec: Option<i64>,
    _limit: usize,
  ) -> CronResult<Vec<CronRunRecord>> {
    Ok(Vec::new())
  }

  fn prune_runs(&self, _req: CronPruneReq) -> CronResult<u64> {
    Ok(0)
  }

  fn now_sec(&self) -> i64 {
    self.state.borrow().now_sec
  }
}

struct LinkHost {
  tenant_id: TenantId,
  abort: AbortToken,
}

impl LinkHost {
  fn new(tenant_id: TenantId) -> Self {
    Self {
      tenant_id,
      abort: AbortSource::new().token(),
    }
  }
}

fn text_result(value: Box<str>) -> PluginSqlResult {
  PluginSqlResult {
    col_name_li: vec![Box::from("v")],
    col_ty_li: vec![SqlType::Text],
    row_li: vec![PluginSqlRow {
      value_li: vec![OwnedDatum::Text(value)],
    }],
    affected_row_cnt: 1,
  }
}

fn bool_result(value: bool) -> PluginSqlResult {
  PluginSqlResult {
    col_name_li: vec![Box::from("v")],
    col_ty_li: vec![SqlType::Bool],
    row_li: vec![PluginSqlRow {
      value_li: vec![OwnedDatum::Bool(value)],
    }],
    affected_row_cnt: 1,
  }
}

impl PluginHost for LinkHost {
  fn exec_sql(
    &mut self,
    sql: &str,
    _read_only: bool,
    _max_row: u64,
  ) -> PluginResult<PluginSqlResult> {
    let trimmed = sql.trim();
    if trimmed.eq_ignore_ascii_case("SELECT current_user") {
      return Ok(text_result(Box::from("alice")));
    }
    if trimmed.eq_ignore_ascii_case("SELECT current_database()") {
      return Ok(text_result(Box::from("app")));
    }
    if trimmed.eq_ignore_ascii_case("SELECT current_setting('is_superuser')") {
      return Ok(text_result(Box::from("on")));
    }
    if trimmed.contains("has_function_privilege") {
      return Ok(bool_result(true));
    }
    Err(PluginErr::diag(
      "XX000",
      format!("unexpected SQL in LinkHost: {sql}"),
    ))
  }

  fn get_guc(&self, _name: &str) -> Option<Cow<'_, str>> {
    None
  }

  fn set_guc(&mut self, _name: &str, _value: &str) {}

  fn abort_token(&self) -> AbortToken {
    self.abort.clone()
  }

  fn tenant_id(&self) -> TenantId {
    self.tenant_id
  }

  fn db_id(&self) -> DatabaseId {
    DatabaseId::new(1)
  }
}

#[derive(Clone)]
struct LinkSession {
  backend: LinkBackend,
  plugin: PgCronPlugin,
  tenant_id: TenantId,
  now_sec: i64,
}

impl LinkSession {
  fn trigger_job(&self, name: &str, schedule_expr: &str, command: &str) -> CronResult<JobId> {
    let mut host = LinkHost::new(self.tenant_id);
    let datum = self
      .plugin
      .invoke_scalar(
        "schedule",
        &[
          Datum::Text(name),
          Datum::Text(schedule_expr),
          Datum::Text(command),
        ],
        &mut host,
      )
      .map_err(plugin_error)?;
    let job_id = datum_to_job_id(datum)?;
    self.backend.record_scheduled(job_id);
    Ok(job_id)
  }

  fn fire_after_trigger(&self) -> CronResult<()> {
    let at_sec = self.now_sec + 60;
    let at_expr = format!("at {at_sec}");
    self.trigger_job("trigger_once", &at_expr, "INSERT INTO audit VALUES (1)")?;
    self.trigger_job("trigger_worker", "0 0 * * *", "worker:///ops/cert/scan")?;
    Ok(())
  }
}

impl PgCronSqlSession for LinkSession {
  async fn execute_sql(
    &self,
    database: &str,
    username: &str,
    command: &str,
  ) -> CronResult<CronExecOutcome> {
    if database != "app" || username != "alice" {
      return Err(CronErr::Target(
        format!("unexpected session {database} / {username}").into(),
      ));
    }
    let trimmed = command.trim();
    if trimmed.starts_with("INSERT INTO target") {
      self.backend.record_event("before_target");
      self.backend.push_target(Box::from("target:1"));
      self.backend.record_event("after_target");
      self.fire_after_trigger()?;
      Ok(CronExecOutcome {
        job_pid: 111,
        return_message: Box::from("INSERT 0 1"),
      })
    } else if trimmed.starts_with("INSERT INTO audit") {
      self.backend.push_audit(Box::from("audit:1"));
      Ok(CronExecOutcome {
        job_pid: 111,
        return_message: Box::from("INSERT 0 1"),
      })
    } else {
      Err(CronErr::Target(
        format!("unexpected SQL command: {trimmed}").into(),
      ))
    }
  }
}

struct RecordingWorker {
  fired: Rc<RefCell<Vec<Box<str>>>>,
}

impl CronEngineExecutor for RecordingWorker {
  async fn execute(&self, job: &CronJobMeta, _fire_sec: i64) -> CronResult<CronExecOutcome> {
    match &job.action {
      CronAction::WorkerFn { target, .. } => {
        self.fired.borrow_mut().push(target.clone());
        Ok(CronExecOutcome {
          job_pid: 222,
          return_message: Box::from("worker ok"),
        })
      }
      other => Err(CronErr::Target(
        format!("worker executor cannot run {other:?}").into(),
      )),
    }
  }
}

fn dispatch_job(
  executor: &PgCronExecutor<LinkSession>,
  worker: &RecordingWorker,
  job: &CronJobMeta,
) -> CronResult<CronExecOutcome> {
  match job.action.engine_kind() {
    CronEngineKind::Pg => block_on(Box::pin(executor.execute(job, job.next_fire_sec))),
    CronEngineKind::Worker => block_on(Box::pin(worker.execute(job, job.next_fire_sec))),
    CronEngineKind::TriggerEvent => Err(CronErr::Target(Box::from(
      "unexpected trigger-event follow-up",
    ))),
  }
}

fn scheduled_dml_job(tenant_id: TenantId) -> Result<CronJobMeta, Box<dyn StdError>> {
  Ok(CronJobMeta {
    job_id: job_id(99)?,
    tenant_id,
    username: Box::from("alice"),
    name: Box::from("scheduled_dml"),
    expr: Box::from("* * * * *"),
    tz_offset_sec: 0,
    action: CronAction::EngineCmd {
      engine: CronEngineKind::Pg,
      db_name: Box::from("app"),
      cmd: Box::from("INSERT INTO target VALUES (1)"),
    },
    enabled: true,
    next_fire_sec: 160,
  })
}

#[test]
fn scheduled_dml_fires_table_triggers_and_trigger_body_schedules_jobs() -> TestResult {
  let tenant_id = tenant(8)?;
  let backend = LinkBackend::default();
  backend.set_now(100);
  let plugin = PgCronPlugin::from_backend(backend.clone());
  let session = LinkSession {
    backend: backend.clone(),
    plugin,
    tenant_id,
    now_sec: 100,
  };
  let executor = PgCronExecutor::new(session);
  let worker = RecordingWorker {
    fired: Rc::new(RefCell::new(Vec::new())),
  };

  // Executing a scheduled DML job runs through the SQL session and fires table triggers.
  let job = scheduled_dml_job(tenant_id)?;
  let outcome = dispatch_job(&executor, &worker, &job)?;
  assert_eq!(outcome.job_pid, 111);
  assert_eq!(outcome.return_message.as_ref(), "INSERT 0 1");
  assert_eq!(backend.target_rows(), vec![Box::from("target:1")]);
  let events = backend.events();
  assert_eq!(events.len(), 2);
  assert_eq!(events[0].as_ref(), "before_target");
  assert_eq!(events[1].as_ref(), "after_target");

  // The AFTER trigger body scheduled one one-shot `at` job and one `worker:///` job.
  let jobs = backend.jobs();
  assert_eq!(jobs.len(), 2);
  let at_job = jobs
    .iter()
    .find(|candidate| candidate.name.as_ref() == "trigger_once")
    .ok_or_else(|| fail("missing one-shot trigger job"))?;
  assert_eq!(at_job.username.as_ref(), "alice");
  assert_eq!(at_job.expr.as_ref(), "at 160");
  assert_eq!(at_job.next_fire_sec, 160);
  match &at_job.action {
    CronAction::EngineCmd {
      engine,
      db_name,
      cmd,
    } => {
      assert_eq!(*engine, CronEngineKind::Pg);
      assert_eq!(db_name.as_ref(), "app");
      assert_eq!(cmd.as_ref(), "INSERT INTO audit VALUES (1)");
    }
    other => return Err(fail(format!("expected EngineCmd, got {other:?}"))),
  }
  let worker_job = jobs
    .iter()
    .find(|candidate| candidate.name.as_ref() == "trigger_worker")
    .ok_or_else(|| fail("missing worker trigger job"))?;
  match &worker_job.action {
    CronAction::WorkerFn { target, .. } => assert_eq!(target.as_ref(), "ops/cert/scan"),
    other => return Err(fail(format!("expected WorkerFn, got {other:?}"))),
  }
  assert_eq!(
    backend.scheduled_by_trigger(),
    vec![at_job.job_id, worker_job.job_id]
  );

  // The scheduler executes the one-shot job and its DML persists in the audit table.
  let follow_up = dispatch_job(&executor, &worker, at_job)?;
  assert_eq!(follow_up.return_message.as_ref(), "INSERT 0 1");
  assert_eq!(backend.audit_rows(), vec![Box::from("audit:1")]);
  assert_eq!(backend.jobs().len(), 2);

  // The scheduler routes the worker follow-up through the worker executor.
  let worker_outcome = dispatch_job(&executor, &worker, worker_job)?;
  assert_eq!(worker_outcome.job_pid, 222);
  assert_eq!(
    worker.fired.borrow().as_slice(),
    &[Box::from("ops/cert/scan")]
  );
  let routed = parse_action_with_user(
    CronEngineKind::Pg,
    "app",
    &format!("{WORKER_ACTION_PREFIX}ops/cert/scan"),
  )?;
  assert!(matches!(routed, CronAction::WorkerFn { .. }));
  Ok(())
}
