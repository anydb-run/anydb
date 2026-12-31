//! Cron job metadata, actions, and run history types.

use anydb_spi_type::{
  COLOCATION_KEY_TAG, Epoch, JobId, NodeId, ShardId, TenantId, validate_fn_module_path,
};
use cron_tick::CronExpr;

use crate::error::{CronErr, CronResult};

/// Explicit URI prefix selecting a worker function invocation instead of a DB command.
pub const WORKER_ACTION_PREFIX: &str = "worker:///";

/// Shared colocation prefix of the tenant's job, run, and secondary index keys.
#[must_use]
pub fn cron_shard_key(tenant_id: TenantId) -> [u8; 10] {
  let mut key = [0; 10];
  key[0] = COLOCATION_KEY_TAG;
  key[1] = 8;
  key[2..].copy_from_slice(&tenant_id.get().to_be_bytes());
  key
}

/// Target engine family that executes a cron action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum CronEngineKind {
  /// PostgreSQL-compatible SQL engine.
  Pg,
  /// Worker runtime handler invocation.
  Worker,
  /// Trigger-rule outbox event delivery.
  TriggerEvent,
}

impl CronEngineKind {
  /// Stable row-encoding discriminant shared with `anydb_rel_sys::CronJobRow`.
  #[must_use]
  pub const fn as_u8(self) -> u8 {
    match self {
      Self::Pg => 1,
      Self::Worker => 2,
      Self::TriggerEvent => 3,
    }
  }

  /// Decodes the stable row-encoding discriminant.
  #[must_use]
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      1 => Some(Self::Pg),
      2 => Some(Self::Worker),
      3 => Some(Self::TriggerEvent),
      _ => None,
    }
  }

  /// Returns the engine kind that owns `action` for static dispatch.
  #[must_use]
  pub fn of_action(action: &CronAction) -> Self {
    match action {
      CronAction::EngineCmd { engine, .. } => *engine,
      CronAction::WorkerFn { .. } => Self::Worker,
      CronAction::TriggerEvent { .. } => Self::TriggerEvent,
    }
  }
}

/// Action executed when a cron job fires.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CronAction {
  /// Database-native command routed to a specific database engine.
  EngineCmd {
    /// Target database engine family.
    engine: CronEngineKind,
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
  /// Trigger-rule outbox event delivered without running a database command.
  TriggerEvent {
    /// Trigger topic or routing key written to the outbox.
    topic: Box<str>,
    /// Opaque event payload bytes.
    payload: Vec<u8>,
  },
}

impl CronAction {
  /// Returns the engine kind used to route this action.
  #[must_use]
  pub fn engine_kind(&self) -> CronEngineKind {
    CronEngineKind::of_action(self)
  }

  /// Returns the logical database name when the action targets a database engine.
  #[must_use]
  pub fn db_name(&self) -> &str {
    match self {
      Self::EngineCmd { db_name, .. } => db_name,
      Self::WorkerFn { .. } | Self::TriggerEvent { .. } => "",
    }
  }

  /// Validates action-specific fields before scheduling or persisting a job.
  pub fn validate(&self) -> CronResult<()> {
    match self {
      Self::EngineCmd { .. } | Self::TriggerEvent { .. } => Ok(()),
      Self::WorkerFn { target, .. } => {
        validate_target(target)?;
        Ok(())
      }
    }
  }

  /// Returns the display command aligned with the `cron.job.command` view column.
  #[must_use]
  pub fn command_text(&self) -> String {
    match self {
      Self::EngineCmd { cmd, .. } => cmd.to_string(),
      Self::WorkerFn { target, .. } => format!("{WORKER_ACTION_PREFIX}{target}"),
      Self::TriggerEvent { topic, .. } => topic.to_string(),
    }
  }
}

/// Outcome returned by a single cron engine execution attempt.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CronExecOutcome {
  /// Execution process identifier reported in `cron.job_run_details.job_pid`.
  pub job_pid: i32,
  /// Engine return message; empty when execution produced no output.
  pub return_message: Box<str>,
}

/// Validates a relative worker target path via the shared SPI path validator.
fn validate_target(raw: &str) -> CronResult<&str> {
  let trimmed = raw.trim();
  if trimmed.is_empty() || trimmed.starts_with('/') || trimmed.ends_with('/') {
    return Err(CronErr::InvalidExpr(Box::from("invalid worker target")));
  }
  validate_fn_module_path(trimmed)
    .map_err(|_| CronErr::InvalidExpr(Box::from("invalid worker target")))?;
  Ok(trimmed)
}

/// Parses a `pg_cron`-style command string into either `WorkerFn` or a PG `EngineCmd`.
pub fn parse_action(db_name: &str, cmd: &str) -> CronResult<CronAction> {
  parse_action_with_user(CronEngineKind::Pg, db_name, cmd)
}

/// Parses a command string for an explicit engine and database context.
pub fn parse_action_with_user(
  engine: CronEngineKind,
  db_name: &str,
  cmd: &str,
) -> CronResult<CronAction> {
  if let Some(rest) = cmd.trim().strip_prefix(WORKER_ACTION_PREFIX) {
    let target = validate_target(rest)?;
    return Ok(CronAction::WorkerFn {
      target: Box::from(target),
      payload: Vec::new(),
    });
  }
  Ok(CronAction::EngineCmd {
    engine,
    db_name: Box::from(db_name),
    cmd: Box::from(cmd),
  })
}

/// Returns whether `expr` is a one-shot `at <unix_sec>` schedule.
#[must_use]
pub fn is_one_shot_expr(expr: &str) -> bool {
  let mut token_li = expr.split_ascii_whitespace();
  let Some(head) = token_li.next() else {
    return false;
  };
  head.eq_ignore_ascii_case("at") && token_li.next().is_some() && token_li.next().is_none()
}

/// Validates a non-empty cron job name.
pub fn validate_cron_job_name(name: &str) -> CronResult<()> {
  if name.trim().is_empty() {
    return Err(CronErr::InvalidParam(Box::from(
      "cron job name cannot be empty",
    )));
  }
  Ok(())
}

/// Validates non-empty cron job name and cron schedule syntax.
pub fn validate_cron_job_spec(name: &str, expr: &str) -> CronResult<()> {
  validate_cron_job_name(name)?;
  CronExpr::parse(expr)?;
  Ok(())
}

/// Resolves the persisted owner and enabled state for a same-name schedule request.
///
/// Jobs are unique per `(tenant_id, username, name)`, so an existing same-name
/// job only contributes its `enabled` state when it belongs to the requesting
/// `username`. Re-scheduling an owned job preserves its active flag, matching
/// pg_cron's `ON CONFLICT (jobname, username) DO UPDATE` semantics.
#[must_use]
pub fn resolve_schedule_owner(
  existing: Option<(&str, bool)>,
  req_username: &str,
  req_active: bool,
) -> (Box<str>, bool) {
  let enabled = match existing {
    Some((owner, enabled)) if owner == req_username => enabled,
    _ => req_active,
  };
  (Box::from(req_username), enabled)
}

/// Persistent metadata describing one scheduled job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronJobMeta {
  /// Unique job identifier.
  pub job_id: JobId,
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Owner role name enforced by row-level isolation.
  pub username: Box<str>,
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

impl CronJobMeta {
  /// Rejects offsets outside the range supported by the schedule evaluator.
  pub fn validate_tz_offset(&self) -> CronResult<()> {
    CronExpr::validate_tz_offset(self.tz_offset_sec).map_err(Into::into)
  }
}

/// Execution lifecycle state of one cron run attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CronRunStatus {
  /// Claimed and currently executing under an active lease.
  Running,
  /// Execution finished without error.
  Succeeded,
  /// Execution failed and emitted an error summary record.
  Failed,
}

/// Read-only lease-backed claim metadata authorizing one scheduler attempt for
/// `(tenant_id, job_id, fire_sec)`.
///
/// Store implementations return an opaque [`crate::CronStore::Claim`] token that dereferences
/// to `CronClaim` without `DerefMut` and is accepted only by that store's `complete_run`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CronClaim {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Scheduled job identifier.
  pub job_id: JobId,
  /// Scheduled Unix fire timestamp in seconds.
  pub fire_sec: i64,
  /// Executing compute node identifier.
  pub owner_node: NodeId,
  /// Storage shard and lease holder at commit, independent of the executing node.
  pub shard: ShardId,
  /// Node holding the storage shard when claimed.
  pub shard_owner: NodeId,
  /// Authoritative shard owner epoch when claimed.
  pub owner_epoch: Epoch,
  /// Monotonic claim generation fenced on takeover and completion.
  pub claim_gen: u64,
  /// Execution attempt number starting at `1`.
  pub attempt: u32,
}

/// Request parameters for [`crate::CronStore::claim_due`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CronClaimReq {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Target job identifier.
  pub job_id: JobId,
  /// Scheduled fire timestamp being claimed or taken over.
  pub fire_sec: i64,
  /// Next scheduled fire timestamp written to `CronJobMeta` on fresh due claim.
  pub next_fire_sec: i64,
  /// Current wall-clock timestamp in epoch milliseconds.
  pub now_ms: u64,
  /// Lease duration in milliseconds.
  pub lease_ms: u64,
  /// Executing compute node identifier.
  pub owner_node: NodeId,
  /// Caller's authoritative shard owner epoch.
  pub owner_epoch: Epoch,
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
  /// Completion Unix timestamp in seconds (`0` while running).
  pub finished_sec: i64,
  /// Execution outcome or in-flight state.
  pub status: CronRunStatus,
  /// Attempt count starting at `1`.
  pub attempt: u32,
  /// Executing compute node identifier.
  pub node_id: NodeId,
  /// Monotonic claim generation.
  pub claim_gen: u64,
  /// Error message when `status == CronRunStatus::Failed`.
  pub err_msg: Option<Box<str>>,
  /// Process identifier reported by the executing engine (`0` while running).
  pub job_pid: i32,
  /// Engine return message; empty when execution produced no output.
  pub return_message: Box<str>,
}
