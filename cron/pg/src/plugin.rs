//! `pg_cron` 1.6 built-in `PgPlugin` implementation.

use std::{borrow::Cow, rc::Rc};

use anydb_spi_cron::{
  CronAlterReq, CronEngineKind, CronErr, CronJobMeta, CronScheduleReq, parse_action_with_user,
};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginResult,
  PluginSetBuf, PluginVolatility,
};
use anydb_spi_type::{Datum, JobId, OwnedDatum, SqlType, TenantId};
use cron_tick::CronExpr;

use crate::{
  context::{
    PgCronBackend, PgCronContext, PgCronPrivileged, require_database_connect, require_login_role,
    require_privilege,
  },
  error::{
    SQLSTATE_UNDEFINED_FUNCTION, cron_plugin_err, insufficient_privilege, internal, invalid_param,
    map_cron, unsupported,
  },
};

/// Canonical PostgreSQL schema hosting standard `pg_cron` objects.
pub const CRON_SCHEMA: &str = "cron";

/// Upstream hint attached to invalid schedule diagnostics.
const SCHEDULE_HINT: &str = "Use cron format (e.g. 5 4 * * *), or interval format '[1-59] seconds'";
/// Upstream hint attached to the empty `alter_job` call diagnostic.
const NO_UPDATES_HINT: &str =
  "You must specify at least one job attribute to change when calling alter_job";

const MANIFEST: PluginManifest = PluginManifest {
  name: Cow::Borrowed("pg_cron"),
  default_version: Cow::Borrowed("1.6"),
  comment: Cow::Borrowed("Job scheduler for PostgreSQL"),
  relocatable: false,
  superuser: true,
  schema: Some(Cow::Borrowed(CRON_SCHEMA)),
  require_li: Cow::Borrowed(&[]),
  module_pathname: Some(Cow::Borrowed("$libdir/pg_cron")),
  feature_name: Some("cron"),
};

const fn volatile_scalar(
  name: &'static str,
  arg_ty_li: &'static [SqlType],
  ret_ty: SqlType,
) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(name, arg_ty_li, ret_ty)
    .with_volatility(PluginVolatility::Volatile)
}

const fn optional_scalar(
  name: &'static str,
  arg_ty_li: &'static [SqlType],
  ret_ty: SqlType,
) -> SpiPluginFuncDef {
  volatile_scalar(name, arg_ty_li, ret_ty).with_strict(false)
}

/// All standard signatures plus omitted-default arity overloads for SQL dispatch.
///
/// The first six entries mirror the official `pg_cron` 1.6 declarations, including
/// their `STRICT` flags; the trailing entries accept omitted trailing defaults.
pub const FUNC_LI: &[SpiPluginFuncDef] = &[
  volatile_scalar("schedule", &[SqlType::Text, SqlType::Text], SqlType::Int8),
  optional_scalar(
    "schedule",
    &[SqlType::Text, SqlType::Text, SqlType::Text],
    SqlType::Int8,
  ),
  optional_scalar(
    "schedule_in_database",
    &[
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
      SqlType::Bool,
    ],
    SqlType::Int8,
  ),
  volatile_scalar("unschedule", &[SqlType::Int8], SqlType::Bool),
  optional_scalar("unschedule", &[SqlType::Int128], SqlType::Bool),
  volatile_scalar("unschedule", &[SqlType::Text], SqlType::Bool),
  optional_scalar(
    "alter_job",
    &[
      SqlType::Int8,
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
      SqlType::Bool,
    ],
    SqlType::Void,
  ),
  optional_scalar(
    "schedule_in_database",
    &[SqlType::Text, SqlType::Text, SqlType::Text, SqlType::Text],
    SqlType::Int8,
  ),
  optional_scalar(
    "schedule_in_database",
    &[
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
    ],
    SqlType::Int8,
  ),
  optional_scalar("alter_job", &[SqlType::Int8], SqlType::Void),
  optional_scalar("alter_job", &[SqlType::Int8, SqlType::Text], SqlType::Void),
  optional_scalar(
    "alter_job",
    &[SqlType::Int8, SqlType::Text, SqlType::Text],
    SqlType::Void,
  ),
  optional_scalar(
    "alter_job",
    &[SqlType::Int8, SqlType::Text, SqlType::Text, SqlType::Text],
    SqlType::Void,
  ),
  optional_scalar(
    "alter_job",
    &[
      SqlType::Int8,
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
    ],
    SqlType::Void,
  ),
];

/// Built-in `pg_cron` 1.6 extension provider.
#[derive(Clone)]
pub struct PgCronPlugin {
  backend: Option<Rc<dyn PgCronBackend>>,
}

impl Default for PgCronPlugin {
  fn default() -> Self {
    Self::new()
  }
}

impl PgCronPlugin {
  /// Creates a plugin descriptor that accepts a backend through [`Self::with_backend`].
  #[must_use]
  pub const fn new() -> Self {
    Self { backend: None }
  }

  /// Attaches a per-core synchronous cron backend.
  #[must_use]
  pub fn with_backend<B: PgCronBackend + 'static>(mut self, backend: B) -> Self {
    let backend: Rc<dyn PgCronBackend> = Rc::new(backend);
    self.backend = Some(backend);
    self
  }

  /// Builds a plugin with an attached backend.
  #[must_use]
  pub fn from_backend<B: PgCronBackend + 'static>(backend: B) -> Self {
    Self::new().with_backend(backend)
  }

  fn backend(&self) -> PluginResult<&dyn PgCronBackend> {
    match &self.backend {
      Some(backend) => Ok(backend.as_ref()),
      None => Err(unsupported("pg_cron backend is not attached")),
    }
  }

  fn schedule_call<H: PluginHost + ?Sized>(
    &self,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    let (name, schedule, command) = match arg_li {
      [schedule, command] => (
        None,
        required_text(*schedule, "schedule")?,
        required_text(*command, "command")?,
      ),
      [name, schedule, command] => (
        Some(required_text(*name, "job_name")?),
        required_text(*schedule, "schedule")?,
        required_text(*command, "command")?,
      ),
      _ => return Err(PluginErr::arity_mismatch(2, arg_li.len())),
    };
    validate_schedule(&schedule)?;
    let ctx = PgCronContext::current(host)?;
    // cron.schedule always targets the caller's own database with the caller's own
    // role, so the upstream database CONNECT probe is trivially satisfied.
    let action = parse_action_with_user(CronEngineKind::Pg, &ctx.database, &command)
      .map_err(|err| invalid_param(err.to_string()))?;
    let backend = self.backend()?;
    let req = CronScheduleReq {
      tenant_id: ctx.tenant_id,
      username: ctx.username.clone(),
      name,
      expr: schedule,
      tz_offset_sec: 0,
      action,
      active: true,
      now_sec: backend.now_sec(),
    };
    let job_id = map_cron(backend.schedule(&ctx, req))?;
    job_id_datum(job_id)
  }

  fn schedule_in_database_call<H: PluginHost + ?Sized>(
    &self,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    let (name, schedule, command, database, username, active) = match arg_li {
      [name, schedule, command, database] => (
        required_text(*name, "job_name")?,
        required_text(*schedule, "schedule")?,
        required_text(*command, "command")?,
        required_text(*database, "database")?,
        None,
        true,
      ),
      [name, schedule, command, database, username] => (
        required_text(*name, "job_name")?,
        required_text(*schedule, "schedule")?,
        required_text(*command, "command")?,
        required_text(*database, "database")?,
        opt_text(*username, "username")?,
        true,
      ),
      [name, schedule, command, database, username, active] => (
        required_text(*name, "job_name")?,
        required_text(*schedule, "schedule")?,
        required_text(*command, "command")?,
        required_text(*database, "database")?,
        opt_text(*username, "username")?,
        opt_bool(*active, "active")?.unwrap_or(true),
      ),
      _ => return Err(PluginErr::arity_mismatch(4, arg_li.len())),
    };
    validate_schedule(&schedule)?;
    let ctx = PgCronContext::current(host)?;
    require_privilege(host, &ctx, PgCronPrivileged::ScheduleInDatabase)?;
    let effective_user = match username {
      Some(value) => {
        if !ctx.superuser && value.as_ref() != ctx.username.as_ref() {
          return Err(internal(
            "must be superuser to create a job for another role",
          ));
        }
        require_login_role(host, &value)?;
        value
      }
      None => ctx.username.clone(),
    };
    require_database_connect(host, &effective_user, &database)?;
    let action = parse_action_with_user(CronEngineKind::Pg, &database, &command)
      .map_err(|err| invalid_param(err.to_string()))?;
    let backend = self.backend()?;
    let req = CronScheduleReq {
      tenant_id: ctx.tenant_id,
      username: effective_user,
      name: Some(name),
      expr: schedule,
      tz_offset_sec: 0,
      action,
      active,
      now_sec: backend.now_sec(),
    };
    let job_id = map_cron(backend.schedule(&ctx, req))?;
    job_id_datum(job_id)
  }

  fn unschedule_call<H: PluginHost + ?Sized>(
    &self,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    let [arg] = arg_li else {
      return Err(PluginErr::arity_mismatch(1, arg_li.len()));
    };
    if arg.is_null() {
      // Only the internal Int128 overload is non-strict; keep STRICT NULL semantics.
      return Ok(OwnedDatum::Null);
    }
    let ctx = PgCronContext::current(host)?;
    let backend = self.backend()?;
    match *arg {
      Datum::Text(name) => {
        // Upstream matches (jobname, username = current_user), so only the caller's
        // own jobs are reachable by name, superuser included.
        match map_cron(backend.unschedule_by_name(&ctx, ctx.username.as_ref(), name))? {
          true => Ok(OwnedDatum::Bool(true)),
          false => Err(missing_job_name(name)),
        }
      }
      other => {
        let raw = datum_i64(other).ok_or_else(|| {
          invalid_param("cron.unschedule() expects bigint job_id or text job_name")
        })?;
        let found = find_job_by_raw_id(backend, ctx.tenant_id, raw)?;
        let Some(job) = found else {
          return Err(missing_job_id(raw));
        };
        if !ctx.superuser && backend.job_username(&job).as_ref() != ctx.username.as_ref() {
          return Err(insufficient_privilege("permission denied for table job"));
        }
        let Some(job_id) = job_id_of(raw) else {
          return Err(missing_job_id(raw));
        };
        match map_cron(backend.unschedule_by_id(&ctx, job_id))? {
          true => Ok(OwnedDatum::Bool(true)),
          false => Err(missing_job_id(raw)),
        }
      }
    }
  }

  fn alter_job_call<H: PluginHost + ?Sized>(
    &self,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    if arg_li.is_empty() || arg_li.len() > 6 {
      return Err(PluginErr::arity_mismatch(1, arg_li.len()));
    }
    let ctx = PgCronContext::current(host)?;
    require_privilege(host, &ctx, PgCronPrivileged::AlterJob)?;
    let job_id_raw = match arg_li[0] {
      Datum::Null => return Err(internal("job_id can not be NULL")),
      datum => datum_i64(datum).ok_or_else(|| invalid_param("job_id must be bigint"))?,
    };
    let schedule = opt_arg_text(arg_li, 1, "schedule")?;
    let command = opt_arg_text(arg_li, 2, "command")?;
    let database = opt_arg_text(arg_li, 3, "database")?;
    let username = opt_arg_text(arg_li, 4, "username")?;
    let active = match arg_li.get(5) {
      Some(datum) => opt_bool(*datum, "active")?,
      None => None,
    };
    // Upstream AlterJob rejects an explicit username change before any other check.
    if let Some(value) = &username {
      if !ctx.superuser {
        return Err(internal("must be superuser to alter username"));
      }
      require_login_role(host, value)?;
    }
    if let Some(db) = &database {
      let effective_user = username.as_ref().unwrap_or(&ctx.username);
      require_database_connect(host, effective_user, db)?;
    }
    if let Some(expr) = &schedule {
      validate_schedule(expr)?;
    }
    if schedule.is_none()
      && command.is_none()
      && database.is_none()
      && username.is_none()
      && active.is_none()
    {
      return Err(internal(format!(
        "no updates specified\nHINT: {NO_UPDATES_HINT}"
      )));
    }
    let backend = self.backend()?;
    if !ctx.superuser {
      let found = find_job_by_raw_id(backend, ctx.tenant_id, job_id_raw)?;
      let owner_matches =
        found.is_some_and(|job| backend.job_username(&job).as_ref() == ctx.username.as_ref());
      if !owner_matches {
        return Err(missing_owned_job(job_id_raw));
      }
    }
    let Some(job_id) = job_id_of(job_id_raw) else {
      return Err(missing_owned_job(job_id_raw));
    };
    let req = CronAlterReq {
      tenant_id: ctx.tenant_id,
      job_id,
      expr: schedule,
      db_name: database,
      username,
      command,
      active,
      now_sec: backend.now_sec(),
    };
    match backend.alter_job(&ctx, req) {
      Ok(()) => Ok(OwnedDatum::Null),
      Err(CronErr::JobNotFound) => Err(missing_owned_job(job_id_raw)),
      Err(other) => Err(cron_plugin_err(other)),
    }
  }
}

impl PgPlugin for PgCronPlugin {
  fn manifest(&self) -> &PluginManifest {
    &MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    FUNC_LI
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    if name.eq_ignore_ascii_case("schedule") {
      self.schedule_call(arg_li, host)
    } else if name.eq_ignore_ascii_case("schedule_in_database") {
      self.schedule_in_database_call(arg_li, host)
    } else if name.eq_ignore_ascii_case("unschedule") {
      self.unschedule_call(arg_li, host)
    } else if name.eq_ignore_ascii_case("alter_job") {
      self.alter_job_call(arg_li, host)
    } else {
      Err(PluginErr::diag(
        SQLSTATE_UNDEFINED_FUNCTION,
        format!("pg_cron function `{name}` is not implemented"),
      ))
    }
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    Err(PluginErr::diag(
      SQLSTATE_UNDEFINED_FUNCTION,
      format!("pg_cron function `{name}` is not set-returning"),
    ))
  }
}

/// Finds one tenant job by raw `bigint` id; non-positive ids can never match.
fn find_job_by_raw_id(
  backend: &dyn PgCronBackend,
  tenant_id: TenantId,
  raw: i64,
) -> PluginResult<Option<CronJobMeta>> {
  let Some(job_id) = job_id_of(raw) else {
    return Ok(None);
  };
  let jobs = map_cron(backend.list_jobs(tenant_id))?;
  Ok(jobs.into_iter().find(|job| job.job_id == job_id))
}

/// Converts a positive `bigint` job id, returning `None` for non-positive input.
fn job_id_of(raw: i64) -> Option<JobId> {
  if raw <= 0 {
    return None;
  }
  JobId::new(raw as u64)
}

/// Upstream `could not find valid entry for job <id>` diagnostic.
fn missing_job_id(raw: i64) -> PluginErr {
  internal(format!("could not find valid entry for job {raw}"))
}

/// Upstream `could not find valid entry for job '<name>'` diagnostic.
fn missing_job_name(name: &str) -> PluginErr {
  internal(format!("could not find valid entry for job '{name}'"))
}

/// Upstream `Job <id> does not exist or you don't own it` diagnostic.
fn missing_owned_job(raw: i64) -> PluginErr {
  internal(format!("Job {raw} does not exist or you don't own it"))
}

/// Rejects schedules that upstream `ParseSchedule` would also reject, echoing the input.
fn validate_schedule(raw: &str) -> PluginResult<()> {
  if CronExpr::parse(raw).is_ok() {
    return Ok(());
  }
  Err(invalid_param(format!(
    "invalid schedule: {raw}\nHINT: {SCHEDULE_HINT}"
  )))
}

fn required_text(datum: Datum<'_>, label: &str) -> PluginResult<Box<str>> {
  match datum {
    Datum::Null => Err(internal(format!("{label} can not be NULL"))),
    Datum::Text(value) => Ok(Box::from(value)),
    other => Err(invalid_param(format!(
      "{label} must be text, got {other:?}"
    ))),
  }
}

fn opt_text(datum: Datum<'_>, label: &str) -> PluginResult<Option<Box<str>>> {
  match datum {
    Datum::Null => Ok(None),
    Datum::Text(value) => Ok(Some(Box::from(value))),
    other => Err(invalid_param(format!(
      "{label} must be text or NULL, got {other:?}"
    ))),
  }
}

fn opt_arg_text(arg_li: &[Datum<'_>], idx: usize, label: &str) -> PluginResult<Option<Box<str>>> {
  match arg_li.get(idx) {
    Some(datum) => opt_text(*datum, label),
    None => Ok(None),
  }
}

fn opt_bool(datum: Datum<'_>, label: &str) -> PluginResult<Option<bool>> {
  match datum {
    Datum::Null => Ok(None),
    Datum::Bool(value) => Ok(Some(value)),
    other => Err(invalid_param(format!(
      "{label} must be boolean or NULL, got {other:?}"
    ))),
  }
}

fn datum_i64(datum: Datum<'_>) -> Option<i64> {
  match datum {
    Datum::Int1(value) => Some(i64::from(value)),
    Datum::Int2(value) => Some(i64::from(value)),
    Datum::Int4(value) => Some(i64::from(value)),
    Datum::Int8(value) => Some(value),
    Datum::Int128(value) => i64::try_from(value.get()).ok(),
    Datum::Uint1(value) => Some(i64::from(value)),
    Datum::Uint2(value) => Some(i64::from(value)),
    Datum::Uint4(value) => Some(i64::from(value)),
    Datum::Uint8(value) => i64::try_from(value).ok(),
    Datum::Oid(value) => Some(i64::from(value)),
    _ => None,
  }
}

fn job_id_datum(job_id: JobId) -> PluginResult<OwnedDatum> {
  match i64::try_from(job_id.get()) {
    Ok(value) => Ok(OwnedDatum::Int8(value)),
    Err(_) => Err(internal("job_id conversion overflow")),
  }
}
