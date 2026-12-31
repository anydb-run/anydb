//! Cross-engine cron service write contract shared by database adapters.

use core::future::Future;

use anydb_spi_type::{JobId, TenantId};

use crate::{
  error::{CronErr, CronResult},
  types::{CronAction, CronEngineKind, CronJobMeta, CronRunRecord, parse_action_with_user},
};

/// Request to create or overwrite a scheduled job by optional unique name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronScheduleReq {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Owner role name persisted with the job.
  pub username: Box<str>,
  /// Unique job name within the tenant; `None` allocates a generated name.
  pub name: Option<Box<str>>,
  /// Cron schedule expression.
  pub expr: Box<str>,
  /// Fixed timezone offset east of UTC in seconds.
  pub tz_offset_sec: i32,
  /// Action executed when the job fires.
  pub action: CronAction,
  /// Whether the job is active immediately after scheduling.
  pub active: bool,
  /// Current Unix timestamp in seconds used to compute the next fire time.
  pub now_sec: i64,
}

/// Partial update request for an existing cron job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronAlterReq {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Target job identifier.
  pub job_id: JobId,
  /// Replacement cron expression.
  pub expr: Option<Box<str>>,
  /// Replacement logical database name for engine commands.
  pub db_name: Option<Box<str>>,
  /// Replacement database user context for engine commands.
  pub username: Option<Box<str>>,
  /// Replacement command text (or worker target for `worker:///` actions).
  pub command: Option<Box<str>>,
  /// Replacement active flag mapped onto `CronJobMeta::enabled`.
  pub active: Option<bool>,
  /// Current Unix timestamp in seconds used when the schedule changes.
  pub now_sec: i64,
}

impl CronAlterReq {
  /// Applies requested database and command updates onto `action` without
  /// mutating `action` if validation fails.
  pub fn apply_action(&self, action: &mut CronAction) -> CronResult<()> {
    match action {
      CronAction::EngineCmd { db_name, cmd, .. } => {
        if let Some(value) = &self.db_name {
          *db_name = value.clone();
        }
        if let Some(value) = &self.command {
          *cmd = value.clone();
        }
        Ok(())
      }
      CronAction::WorkerFn { target, .. } => {
        if self.db_name.is_some() {
          return Err(CronErr::InvalidExpr(Box::from(
            "worker jobs have no database",
          )));
        }
        let Some(raw) = &self.command else {
          return Ok(());
        };
        let CronAction::WorkerFn {
          target: next_target,
          ..
        } = parse_action_with_user(CronEngineKind::Worker, "", raw)?
        else {
          return Err(CronErr::InvalidExpr(Box::from(
            "worker command must start with worker:///",
          )));
        };
        *target = next_target;
        Ok(())
      }
      CronAction::TriggerEvent { topic, .. } => {
        if self.db_name.is_some() {
          return Err(CronErr::InvalidExpr(Box::from(
            "trigger events have no database",
          )));
        }
        if let Some(value) = &self.command {
          *topic = value.clone();
        }
        Ok(())
      }
    }
  }
}

/// Request to prune completed run history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CronPruneReq {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Restrict pruning to one job; `None` prunes every job in the tenant.
  pub job_id: Option<JobId>,
  /// Delete only runs with `fire_sec < before_fire_sec` when set.
  pub before_fire_sec: Option<i64>,
}

/// Unified cross-engine cron write and management service.
pub trait CronService {
  /// Validates the expression and action, creates or overwrites same-name jobs,
  /// and retries unique-key races before returning the job identifier.
  fn schedule(&self, req: CronScheduleReq) -> impl Future<Output = CronResult<JobId>>;

  /// Applies partial field updates to an existing job.
  fn alter_job(&self, req: CronAlterReq) -> impl Future<Output = CronResult<()>>;

  /// Removes a job by identifier, returning whether it existed.
  fn unschedule_by_id(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
  ) -> impl Future<Output = CronResult<bool>>;

  /// Removes the job owned by `username` with unique `name`, returning whether it existed.
  fn unschedule_by_name(
    &self,
    tenant_id: TenantId,
    username: &str,
    name: &str,
  ) -> impl Future<Output = CronResult<bool>>;

  /// Lists all jobs owned by `tenant_id`.
  fn list_jobs(&self, tenant_id: TenantId) -> impl Future<Output = CronResult<Vec<CronJobMeta>>>;

  /// Lists recent run history for `(tenant_id, job_id)` ordered newest first.
  fn list_runs(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
    before_fire_sec: Option<i64>,
    limit: usize,
  ) -> impl Future<Output = CronResult<Vec<CronRunRecord>>>;

  /// Deletes completed run history matching `req`, preserving in-flight runs.
  fn prune_runs(&self, req: CronPruneReq) -> impl Future<Output = CronResult<u64>>;
}
