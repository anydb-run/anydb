//! Session context, synchronous cron backend facade, and privilege checks.

use anydb_spi_cron::{
  CronAlterReq, CronJobMeta, CronPruneReq, CronResult, CronRunRecord, CronScheduleReq,
};
use anydb_spi_plugin::{PluginErr, PluginHost, PluginResult};
use anydb_spi_type::{DatabaseId, JobId, OwnedDatum, TenantId};

use crate::error::{
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_UNDEFINED_DATABASE, insufficient_privilege, internal,
};

const CURRENT_USER_SQL: &str = "SELECT current_user";
const CURRENT_DATABASE_SQL: &str = "SELECT current_database()";
const SUPERUSER_SQL: &str = "SELECT current_setting('is_superuser')";
const ALTER_JOB_PRIV_SQL: &str =
  "SELECT has_function_privilege('cron.alter_job(bigint,text,text,text,text,boolean)', 'EXECUTE')";
const SCHEDULE_DB_PRIV_SQL: &str = "SELECT has_function_privilege('cron.schedule_in_database(text,text,text,text,text,boolean)', 'EXECUTE')";

/// Resolved session identity used by `pg_cron` function calls.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgCronContext {
  /// Tenant owning the active session.
  pub tenant_id: TenantId,
  /// Database owning the active session.
  pub db_id: DatabaseId,
  /// Logical database name of the active session.
  pub database: Box<str>,
  /// Effective `current_user` of the active session.
  pub username: Box<str>,
  /// Whether the active role is a superuser.
  pub superuser: bool,
}

impl PgCronContext {
  /// Builds the current context by evaluating session functions through `host`.
  pub fn current<H: PluginHost + ?Sized>(host: &mut H) -> PluginResult<Self> {
    let tenant_id = host.tenant_id();
    let db_id = host.db_id();
    let database = eval_text(host, CURRENT_DATABASE_SQL)?;
    let username = eval_text(host, CURRENT_USER_SQL)?;
    let superuser = eval_bool(host, SUPERUSER_SQL)?;
    Ok(Self {
      tenant_id,
      db_id,
      database,
      username,
      superuser,
    })
  }
}

/// Privileged `pg_cron` functions that require explicit `EXECUTE` grants for non-superusers.
///
/// Upstream revokes `cron.alter_job` and `cron.schedule_in_database` from `PUBLIC`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgCronPrivileged {
  /// `cron.alter_job`.
  AlterJob,
  /// `cron.schedule_in_database`.
  ScheduleInDatabase,
}

impl PgCronPrivileged {
  /// SQL function name used in privilege-denied diagnostics.
  #[must_use]
  pub const fn name(self) -> &'static str {
    match self {
      Self::AlterJob => "alter_job",
      Self::ScheduleInDatabase => "schedule_in_database",
    }
  }

  const fn privilege_sql(self) -> &'static str {
    match self {
      Self::AlterJob => ALTER_JOB_PRIV_SQL,
      Self::ScheduleInDatabase => SCHEDULE_DB_PRIV_SQL,
    }
  }
}

/// Synchronous cron service facade injected into the `pg_cron` SQL plugin.
///
/// The database engine adapts its asynchronous `CronService` implementation to this
/// single-core synchronous contract so SQL function dispatch never blocks an async runtime.
pub trait PgCronBackend {
  /// Creates or overwrites a job using the unified cron service rules.
  fn schedule(&self, ctx: &PgCronContext, req: CronScheduleReq) -> CronResult<JobId>;

  /// Applies partial job updates using the unified cron service rules.
  fn alter_job(&self, ctx: &PgCronContext, req: CronAlterReq) -> CronResult<()>;

  /// Removes a job by identifier.
  fn unschedule_by_id(&self, ctx: &PgCronContext, job_id: JobId) -> CronResult<bool>;

  /// Removes the job owned by `username` with unique `name`.
  fn unschedule_by_name(&self, ctx: &PgCronContext, username: &str, name: &str)
  -> CronResult<bool>;

  /// Lists tenant jobs backing the `cron.job` view.
  fn list_jobs(&self, tenant_id: TenantId) -> CronResult<Vec<CronJobMeta>>;

  /// Lists recent run records for one job backing the `cron.job_run_details` view.
  fn list_runs(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
    before_fire_sec: Option<i64>,
    limit: usize,
  ) -> CronResult<Vec<CronRunRecord>>;

  /// Deletes completed run history through `CronService::prune_runs`.
  fn prune_runs(&self, req: CronPruneReq) -> CronResult<u64>;

  /// Current Unix timestamp in seconds used to compute next fire times.
  ///
  /// The database supplies this time through its own time interface, mirroring
  /// upstream `pg_cron` reusing the database clock, so the extension adapter owns
  /// no wall clock and never falls back to the host time.
  fn now_sec(&self) -> i64;

  /// Job owner shown in `cron.job.username` and enforced by row-level isolation.
  fn job_username(&self, job: &CronJobMeta) -> Box<str> {
    job.username.clone()
  }
}

/// Quotes one string literal for the internal probe SQL.
fn sql_quote(raw: &str) -> String {
  raw.replace('\'', "''")
}

/// Evaluates one boolean SQL expression through the active plugin host.
fn eval_bool<H: PluginHost + ?Sized>(host: &mut H, sql: &str) -> PluginResult<bool> {
  match host.eval_expr(sql)? {
    OwnedDatum::Bool(value) => Ok(value),
    OwnedDatum::Text(raw) => match raw.as_ref() {
      "on" | "ON" | "true" | "TRUE" | "t" | "T" | "1" => Ok(true),
      "off" | "OFF" | "false" | "FALSE" | "f" | "F" | "0" => Ok(false),
      other => Err(PluginErr::diag(
        SQLSTATE_INTERNAL_ERROR,
        format!("boolean expected from `{sql}`, got `{other}`"),
      )),
    },
    other => Err(PluginErr::diag(
      SQLSTATE_INTERNAL_ERROR,
      format!("boolean expected from `{sql}`, got {other:?}"),
    )),
  }
}

/// Evaluates one text SQL expression through the active plugin host.
fn eval_text<H: PluginHost + ?Sized>(host: &mut H, sql: &str) -> PluginResult<Box<str>> {
  match host.eval_expr(sql)? {
    OwnedDatum::Text(value) => Ok(value),
    other => Err(PluginErr::diag(
      SQLSTATE_INTERNAL_ERROR,
      format!("text expected from `{sql}`, got {other:?}"),
    )),
  }
}

/// Checks that `ctx` may execute a privileged `pg_cron` function.
pub fn require_privilege<H: PluginHost + ?Sized>(
  host: &mut H,
  ctx: &PgCronContext,
  func: PgCronPrivileged,
) -> PluginResult<()> {
  if ctx.superuser {
    return Ok(());
  }
  if eval_bool(host, func.privilege_sql())? {
    Ok(())
  } else {
    let func_name = func.name();
    Err(insufficient_privilege(format!(
      "permission denied for function {func_name}"
    )))
  }
}

/// Verifies the role exists and may log in, mirroring upstream `GetRoleOidIfCanLogin`.
pub fn require_login_role<H: PluginHost + ?Sized>(
  host: &mut H,
  username: &str,
) -> PluginResult<()> {
  let quoted = sql_quote(username);
  let exists = eval_bool(
    host,
    &format!("SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{quoted}')"),
  )?;
  if !exists {
    return Err(internal(format!("role \"{username}\" does not exist")));
  }
  let can_login = eval_bool(
    host,
    &format!(
      "SELECT COALESCE((SELECT rolcanlogin FROM pg_roles WHERE rolname = '{quoted}'), false)"
    ),
  )?;
  if !can_login {
    return Err(internal(format!(
      "role \"{username}\" can not log in\nDETAIL: Jobs may only be run by roles that have the LOGIN attribute."
    )));
  }
  Ok(())
}

/// Verifies `database` exists and `username` may connect, mirroring the upstream
/// `pg_database_aclcheck` gate applied before scheduling or altering a job.
pub fn require_database_connect<H: PluginHost + ?Sized>(
  host: &mut H,
  username: &str,
  database: &str,
) -> PluginResult<()> {
  let quoted_db = sql_quote(database);
  let exists = eval_bool(
    host,
    &format!("SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = '{quoted_db}')"),
  )?;
  if !exists {
    return Err(PluginErr::diag(
      SQLSTATE_UNDEFINED_DATABASE,
      format!("database \"{database}\" does not exist"),
    ));
  }
  let quoted_user = sql_quote(username);
  let can_connect = eval_bool(
    host,
    &format!("SELECT has_database_privilege('{quoted_user}', '{quoted_db}', 'CONNECT')"),
  )?;
  if !can_connect {
    return Err(internal(format!(
      "User {username} does not have CONNECT privilege on {database}"
    )));
  }
  Ok(())
}
