//! Cron job metadata, actions, and run history types.

use anydb_spi_type::{JobId, TenantId};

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
  /// Direct asynchronous invocation of a target path (parsed by the upper worker layer).
  WorkerFn {
    /// Relative target path stripped of `worker:///`.
    target: Box<str>,
    /// Optional opaque payload bytes forwarded to the worker.
    payload: Vec<u8>,
  },
}

/// Validates a relative worker target path without coupling to `anydb_spi_worker`.
fn validate_target(raw: &str) -> CronResult<&str> {
  let trimmed = raw.trim();
  if trimmed.is_empty() || trimmed.starts_with('/') || trimmed.ends_with('/') {
    return Err(CronErr::InvalidExpr(Box::from("invalid worker target")));
  }
  if trimmed.as_bytes().iter().any(|b| *b == 0 || *b == b'\\') {
    return Err(CronErr::InvalidExpr(Box::from("invalid worker target")));
  }
  if trimmed
    .split('/')
    .any(|seg| seg.is_empty() || seg == "." || seg == "..")
  {
    return Err(CronErr::InvalidExpr(Box::from("invalid worker target")));
  }
  Ok(trimmed)
}

/// Parses a `pg_cron`-style command string into either `WorkerFn` or `DbCmd`.
pub fn parse_action(db_name: &str, cmd: &str) -> CronResult<CronAction> {
  if let Some(rest) = cmd.trim().strip_prefix(WORKER_ACTION_PREFIX) {
    let target = validate_target(rest)?;
    return Ok(CronAction::WorkerFn {
      target: Box::from(target),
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
  pub job_id: JobId,
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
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
  pub job_id: JobId,
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Scheduled Unix fire timestamp in seconds.
  pub fire_sec: i64,
  /// Completion Unix timestamp in seconds.
  pub finished_sec: i64,
  /// Execution outcome.
  pub status: CronRunStatus,
  /// Error message when `status == CronRunStatus::Failed`.
  pub err_msg: Option<Box<str>>,
}
