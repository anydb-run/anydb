//! Shared test backend and plugin host for `pg_cron` adapter tests.

use core::{cmp::Reverse, future::Future};
use std::{
  borrow::Cow,
  cell::RefCell,
  error::Error as StdError,
  io::Error as IoError,
  pin::Pin,
  rc::Rc,
  task::{Context, Poll, Waker},
};

use anydb_pg_cron::{PgCronBackend, PgCronContext};
use anydb_spi_cron::{
  CronAlterReq, CronErr, CronJobMeta, CronPruneReq, CronResult, CronRunRecord, CronScheduleReq,
  CronService,
};
use anydb_spi_plugin::{PluginErr, PluginHost, PluginResult, PluginSqlResult, PluginSqlRow};
use anydb_spi_type::{DatabaseId, JobId, OwnedDatum, SqlType, TenantId};
use cron_tick::CronExpr;
use hio_sync::{AbortSource, AbortToken};

pub type TestResult = Result<(), Box<dyn StdError>>;

pub fn fail(msg: impl Into<String>) -> Box<dyn StdError> {
  Box::new(IoError::other(msg.into()))
}

pub fn tenant(raw: u64) -> Result<TenantId, Box<dyn StdError>> {
  match TenantId::new(raw) {
    Some(id) => Ok(id),
    None => Err(fail("tenant id must be positive")),
  }
}

pub fn job_id(raw: u64) -> Result<JobId, Box<dyn StdError>> {
  match JobId::new(raw) {
    Some(id) => Ok(id),
    None => Err(fail("job id must be positive")),
  }
}

pub fn int_of(datum: OwnedDatum) -> Result<i64, Box<dyn StdError>> {
  match datum {
    OwnedDatum::Int8(value) => Ok(value),
    other => Err(fail(format!("expected Int8, got {other:?}"))),
  }
}

pub fn bool_of(datum: OwnedDatum) -> Result<bool, Box<dyn StdError>> {
  match datum {
    OwnedDatum::Bool(value) => Ok(value),
    other => Err(fail(format!("expected Bool, got {other:?}"))),
  }
}

/// Extracts the SQLSTATE and message of a structured plugin diagnostic.
pub fn diag_of(
  res: PluginResult<OwnedDatum>,
) -> Result<(&'static str, Box<str>), Box<dyn StdError>> {
  match res {
    Err(PluginErr::Diag(diag)) => Ok((diag.sqlstate, diag.msg.clone())),
    Err(err) => Err(fail(format!("expected structured diagnostic, got {err:?}"))),
    Ok(value) => Err(fail(format!("expected error, got {value:?}"))),
  }
}

/// Extracts the first quoted string following `key` in one probe SQL statement.
fn quoted_after<'a>(sql: &'a str, key: &str) -> Option<&'a str> {
  let rest = sql.split_once(key)?.1;
  let start = rest.find('\'')? + 1;
  let end = rest[start..].find('\'')? + start;
  Some(&rest[start..end])
}

#[derive(Default)]
struct BackendState {
  next_id: u64,
  now_sec: i64,
  jobs: Vec<CronJobMeta>,
  runs: Vec<CronRunRecord>,
}

#[derive(Clone, Default)]
pub struct TestBackend {
  state: Rc<RefCell<BackendState>>,
}

impl TestBackend {
  pub fn set_now(&self, now_sec: i64) {
    self.state.borrow_mut().now_sec = now_sec;
  }

  pub fn push_run(&self, run: CronRunRecord) {
    self.state.borrow_mut().runs.push(run);
  }

  pub fn jobs(&self) -> Vec<CronJobMeta> {
    self.state.borrow().jobs.clone()
  }

  pub fn runs(&self) -> Vec<CronRunRecord> {
    self.state.borrow().runs.clone()
  }

  fn schedule_raw(&self, req: CronScheduleReq) -> CronResult<JobId> {
    let mut state = self.state.borrow_mut();
    CronExpr::validate_tz_offset(req.tz_offset_sec)?;
    let expr = CronExpr::parse(&req.expr)?;
    let next_fire_sec = expr.next_fire_sec(req.now_sec, req.tz_offset_sec)?;
    let existing_idx = match &req.name {
      Some(name) => state.jobs.iter().position(|job| {
        job.tenant_id == req.tenant_id
          && job.username.as_ref() == req.username.as_ref()
          && job.name.as_ref() == name.as_ref()
      }),
      None => None,
    };
    match existing_idx {
      Some(idx) => {
        let job = &mut state.jobs[idx];
        job.expr = req.expr;
        job.next_fire_sec = next_fire_sec;
        // Upstream upsert updates only schedule, command, and database for the
        // same `(jobname, username)`; the active flag keeps its stored value.
        job.action = req.action;
        Ok(job.job_id)
      }
      None => {
        state.next_id = state.next_id.saturating_add(1);
        let raw = state.next_id;
        let Some(job_id) = JobId::new(raw) else {
          return Err(CronErr::Store(Box::from("cron job_id exhausted")));
        };
        // Unnamed jobs mirror the upstream NULL jobname column.
        let name = req.name.unwrap_or_else(|| Box::from(""));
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
  }

  fn alter_raw(&self, req: CronAlterReq) -> CronResult<()> {
    let mut state = self.state.borrow_mut();
    let idx = match state
      .jobs
      .iter()
      .position(|job| job.tenant_id == req.tenant_id && job.job_id == req.job_id)
    {
      Some(idx) => idx,
      None => return Err(CronErr::JobNotFound),
    };
    let job = &mut state.jobs[idx];
    if let Some(expr_str) = &req.expr {
      let parsed = CronExpr::parse(expr_str)?;
      let next_fire_sec = parsed.next_fire_sec(req.now_sec, job.tz_offset_sec)?;
      job.expr = expr_str.clone();
      job.next_fire_sec = next_fire_sec;
    }
    req.apply_action(&mut job.action)?;
    if let Some(username) = &req.username {
      job.username = username.clone();
    }
    if let Some(active) = req.active {
      job.enabled = active;
    }
    Ok(())
  }

  fn unschedule_id_raw(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<bool> {
    let mut state = self.state.borrow_mut();
    let before = state.jobs.len();
    state
      .jobs
      .retain(|job| !(job.tenant_id == tenant_id && job.job_id == job_id));
    Ok(state.jobs.len() < before)
  }

  fn unschedule_name_raw(
    &self,
    tenant_id: TenantId,
    username: &str,
    name: &str,
  ) -> CronResult<bool> {
    let mut state = self.state.borrow_mut();
    let before = state.jobs.len();
    state.jobs.retain(|job| {
      !(job.tenant_id == tenant_id
        && job.username.as_ref() == username
        && job.name.as_ref() == name)
    });
    Ok(state.jobs.len() < before)
  }

  fn list_jobs_raw(&self, tenant_id: TenantId) -> CronResult<Vec<CronJobMeta>> {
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

  fn list_runs_raw(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
    before_fire_sec: Option<i64>,
    limit: usize,
  ) -> CronResult<Vec<CronRunRecord>> {
    let mut out: Vec<CronRunRecord> = self
      .state
      .borrow()
      .runs
      .iter()
      .filter(|run| {
        run.tenant_id == tenant_id
          && run.job_id == job_id
          && match before_fire_sec {
            Some(before) => run.fire_sec < before,
            None => true,
          }
      })
      .cloned()
      .collect();
    out.sort_by_key(|run| Reverse(run.fire_sec));
    out.truncate(limit);
    Ok(out)
  }

  fn prune_raw(&self, req: CronPruneReq) -> CronResult<u64> {
    let mut state = self.state.borrow_mut();
    let before = state.runs.len();
    state.runs.retain(|run| {
      let match_job = match req.job_id {
        Some(target) => run.job_id == target,
        None => true,
      };
      let match_before = match req.before_fire_sec {
        Some(before_sec) => run.fire_sec < before_sec,
        None => true,
      };
      !(run.tenant_id == req.tenant_id && match_job && match_before)
    });
    let removed = before.saturating_sub(state.runs.len());
    match u64::try_from(removed) {
      Ok(value) => Ok(value),
      Err(_) => Err(CronErr::Store(Box::from("prune count overflow"))),
    }
  }
}

impl PgCronBackend for TestBackend {
  fn schedule(&self, ctx: &PgCronContext, req: CronScheduleReq) -> CronResult<JobId> {
    if req.tenant_id != ctx.tenant_id {
      return Err(CronErr::Store(Box::from("tenant mismatch")));
    }
    self.schedule_raw(req)
  }

  fn alter_job(&self, ctx: &PgCronContext, req: CronAlterReq) -> CronResult<()> {
    if req.tenant_id != ctx.tenant_id {
      return Err(CronErr::Store(Box::from("tenant mismatch")));
    }
    self.alter_raw(req)
  }

  fn unschedule_by_id(&self, ctx: &PgCronContext, job_id: JobId) -> CronResult<bool> {
    self.unschedule_id_raw(ctx.tenant_id, job_id)
  }

  fn unschedule_by_name(
    &self,
    ctx: &PgCronContext,
    username: &str,
    name: &str,
  ) -> CronResult<bool> {
    self.unschedule_name_raw(ctx.tenant_id, username, name)
  }

  fn list_jobs(&self, tenant_id: TenantId) -> CronResult<Vec<CronJobMeta>> {
    self.list_jobs_raw(tenant_id)
  }

  fn list_runs(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
    before_fire_sec: Option<i64>,
    limit: usize,
  ) -> CronResult<Vec<CronRunRecord>> {
    self.list_runs_raw(tenant_id, job_id, before_fire_sec, limit)
  }

  fn prune_runs(&self, req: CronPruneReq) -> CronResult<u64> {
    self.prune_raw(req)
  }

  fn now_sec(&self) -> i64 {
    self.state.borrow().now_sec
  }
}

impl CronService for TestBackend {
  async fn schedule(&self, req: CronScheduleReq) -> CronResult<JobId> {
    self.schedule_raw(req)
  }

  async fn alter_job(&self, req: CronAlterReq) -> CronResult<()> {
    self.alter_raw(req)
  }

  async fn unschedule_by_id(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<bool> {
    self.unschedule_id_raw(tenant_id, job_id)
  }

  async fn unschedule_by_name(
    &self,
    tenant_id: TenantId,
    username: &str,
    name: &str,
  ) -> CronResult<bool> {
    self.unschedule_name_raw(tenant_id, username, name)
  }

  async fn list_jobs(&self, tenant_id: TenantId) -> CronResult<Vec<CronJobMeta>> {
    self.list_jobs_raw(tenant_id)
  }

  async fn list_runs(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
    before_fire_sec: Option<i64>,
    limit: usize,
  ) -> CronResult<Vec<CronRunRecord>> {
    self.list_runs_raw(tenant_id, job_id, before_fire_sec, limit)
  }

  async fn prune_runs(&self, req: CronPruneReq) -> CronResult<u64> {
    self.prune_raw(req)
  }
}

/// Test plugin host emulating catalog probes and session identity.
pub struct TestHost {
  tenant_id: TenantId,
  username: &'static str,
  database: &'static str,
  superuser: bool,
  superuser_probe_error: bool,
  alter_grant: bool,
  schedule_db_grant: bool,
  /// Roles visible to `pg_roles` probes as `(rolname, rolcanlogin)`.
  ///
  /// An empty list makes every role exist and able to log in.
  role_li: Vec<(&'static str, bool)>,
  /// Databases visible to `pg_database` probes as `(datname, public_connect)`.
  ///
  /// An empty list makes every database exist and connectable.
  database_li: Vec<(&'static str, bool)>,
  abort: AbortToken,
}

impl TestHost {
  pub fn new(tenant_id: TenantId, username: &'static str, database: &'static str) -> Self {
    Self {
      tenant_id,
      username,
      database,
      superuser: false,
      superuser_probe_error: false,
      alter_grant: false,
      schedule_db_grant: false,
      role_li: Vec::new(),
      database_li: Vec::new(),
      abort: AbortSource::new().token(),
    }
  }

  pub fn superuser(mut self) -> Self {
    self.superuser = true;
    self
  }

  pub fn superuser_probe_error(mut self) -> Self {
    self.superuser_probe_error = true;
    self
  }

  pub fn alter_grant(mut self) -> Self {
    self.alter_grant = true;
    self
  }

  pub fn schedule_db_grant(mut self) -> Self {
    self.schedule_db_grant = true;
    self
  }

  /// Registers a role for `pg_roles` probes, switching them to strict mode.
  pub fn with_role(mut self, name: &'static str, can_login: bool) -> Self {
    self.role_li.push((name, can_login));
    self
  }

  /// Registers a database for `pg_database` probes, switching them to strict mode.
  pub fn with_database(mut self, name: &'static str, public_connect: bool) -> Self {
    self.database_li.push((name, public_connect));
    self
  }

  fn role_exists(&self, name: &str) -> bool {
    self.role_li.is_empty() || self.role_li.iter().any(|(role, _)| *role == name)
  }

  fn role_can_login(&self, name: &str) -> bool {
    self.role_li.is_empty()
      || self
        .role_li
        .iter()
        .any(|(role, login)| *role == name && *login)
  }

  fn database_exists(&self, name: &str) -> bool {
    self.database_li.is_empty() || self.database_li.iter().any(|(db, _)| *db == name)
  }

  fn database_connect(&self, user: &str, db: &str) -> bool {
    if self.database_li.is_empty() {
      return true;
    }
    let Some((_, public_connect)) = self.database_li.iter().find(|(name, _)| *name == db) else {
      return false;
    };
    *public_connect || (self.superuser && user == self.username)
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

impl PluginHost for TestHost {
  fn exec_sql(
    &mut self,
    sql: &str,
    _read_only: bool,
    _max_row: u64,
  ) -> PluginResult<PluginSqlResult> {
    let trimmed = sql.trim();
    if trimmed.eq_ignore_ascii_case("SELECT current_user") {
      return Ok(text_result(Box::from(self.username)));
    }
    if trimmed.eq_ignore_ascii_case("SELECT current_database()") {
      return Ok(text_result(Box::from(self.database)));
    }
    if trimmed.eq_ignore_ascii_case("SELECT current_setting('is_superuser')") {
      if self.superuser_probe_error {
        return Err(PluginErr::diag(
          "XX000",
          "is_superuser probe failed in TestHost",
        ));
      }
      let value = if self.superuser {
        Box::from("on")
      } else {
        Box::from("off")
      };
      return Ok(text_result(value));
    }
    if trimmed.contains("has_function_privilege") {
      let granted = if trimmed.contains("alter_job") {
        self.alter_grant
      } else {
        self.schedule_db_grant
      };
      return Ok(bool_result(granted));
    }
    if trimmed.contains("has_database_privilege") {
      let quoted = trimmed.split('\'').collect::<Vec<_>>();
      let user = quoted.get(1).copied().unwrap_or("");
      let db = quoted.get(3).copied().unwrap_or("");
      return Ok(bool_result(self.database_connect(user, db)));
    }
    if trimmed.contains("pg_database") {
      let exists = quoted_after(trimmed, "datname = ").is_some_and(|db| self.database_exists(db));
      return Ok(bool_result(exists));
    }
    if trimmed.contains("pg_roles") {
      let role = quoted_after(trimmed, "rolname = ");
      if trimmed.contains("rolcanlogin") {
        return Ok(bool_result(
          role.is_some_and(|name| self.role_can_login(name)),
        ));
      }
      return Ok(bool_result(role.is_some_and(|name| self.role_exists(name))));
    }
    Err(PluginErr::diag(
      "XX000",
      format!("unexpected SQL in TestHost: {sql}"),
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

pub fn block_on<F: Future>(mut fut: Pin<Box<F>>) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
  }
}
