//! Cron job metadata, actions, and run history types.

use anydb_spi_worker::FnPath;

use crate::error::{CronErr, CronResult};

/// Explicit URI prefix selecting a worker function invocation instead of a DB command.
pub const WORKER_ACTION_PREFIX: &str = "worker:///";

/// Action executed when a cron job fires.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CronAction {
  /// Database-native command (for example SQL statement in `db_name`).
  DbCmd {
    /// Logical database name.
    db_name: Box<str>,
    /// Command text executed by the database engine.
    cmd: Box<str>,
  },
  /// Direct asynchronous invocation of a worker function path in object storage.
  WorkerFn {
    /// Target worker function path.
    path: FnPath,
    /// Optional opaque payload bytes forwarded to the worker.
    payload: Vec<u8>,
  },
}

/// Parses a `pg_cron`-style command string into either `WorkerFn` or `DbCmd`.
pub fn parse_action(db_name: &str, cmd: &str, tenant_id: u64) -> CronResult<CronAction> {
  if let Some(rest) = cmd.trim().strip_prefix(WORKER_ACTION_PREFIX) {
    let path = FnPath::parse_single(tenant_id, rest, None)
      .map_err(|e| CronErr::InvalidExpr(e.to_string().into()))?;
    return Ok(CronAction::WorkerFn {
      path,
      payload: Vec::new(),
    });
  }
  Ok(CronAction::DbCmd {
    db_name: Box::from(db_name),
    cmd: Box::from(cmd),
  })
}

/// Persistent metadata describing one scheduled job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronJobMeta {
  /// Unique job identifier.
  pub job_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Human-readable job name.
  pub name: Box<str>,
  /// Raw 5-field or 6-field cron expression.
  pub expr: Box<str>,
  /// Fixed timezone offset in seconds from UTC.
  pub tz_offset_sec: i32,
  /// Action executed on each fire.
  pub action: CronAction,
  /// Disabled jobs stay registered without occupying the due index.
  pub enabled: bool,
  /// Next scheduled Unix timestamp in seconds.
  pub next_fire_sec: i64,
}

/// Final outcome of one cron execution attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CronRunStatus {
  /// Execution finished without error.
  Succeeded,
  /// Execution failed and emitted an error summary record.
  Failed,
}

/// Execution history row corresponding to `cron.job_run_details`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronRunRecord {
  /// Job identifier.
  pub job_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Scheduled Unix fire timestamp in seconds.
  pub fire_sec: i64,
  /// Completion Unix timestamp in seconds.
  pub finished_sec: i64,
  /// Execution outcome.
  pub status: CronRunStatus,
  /// Error message when `status == CronRunStatus::Failed`.
  pub err_msg: Option<Box<str>>,
}
