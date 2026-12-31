//! `cron.job` and `cron.job_run_details` view definitions and run-history deletion.

use anydb_spi_cron::{CronJobMeta, CronPruneReq, CronResult, CronService};
pub use anydb_spi_cron::{
  JOB_RUN_DETAILS_VIEW_COL_LI, JOB_RUN_DETAILS_VIEW_SQL, JOB_VIEW_COL_LI, JOB_VIEW_SQL,
};
use anydb_spi_type::{JobId, TenantId};

/// Deletes owned `cron.job_run_details` rows through [`CronService::prune_runs`].
pub async fn delete_job_run_details<S: CronService>(
  service: &S,
  tenant_id: TenantId,
  current_user: &str,
  superuser: bool,
  job_id: Option<JobId>,
  before_fire_sec: Option<i64>,
) -> CronResult<u64> {
  let jobs = service.list_jobs(tenant_id).await?;
  if let Some(target) = job_id {
    let owned = superuser
      || jobs
        .iter()
        .any(|job| job.job_id == target && action_visible(job, current_user, superuser));
    if !owned {
      return Ok(0);
    }
    return service
      .prune_runs(CronPruneReq {
        tenant_id,
        job_id: Some(target),
        before_fire_sec,
      })
      .await;
  }
  if superuser {
    return service
      .prune_runs(CronPruneReq {
        tenant_id,
        job_id: None,
        before_fire_sec,
      })
      .await;
  }
  let mut deleted = 0_u64;
  for job in jobs
    .iter()
    .filter(|job| action_visible(job, current_user, superuser))
  {
    let count = service
      .prune_runs(CronPruneReq {
        tenant_id,
        job_id: Some(job.job_id),
        before_fire_sec,
      })
      .await?;
    deleted = deleted.saturating_add(count);
  }
  Ok(deleted)
}

/// Mirrors the `cron.job` view isolation: empty-owner rows are superuser-only.
fn action_visible(job: &CronJobMeta, current_user: &str, superuser: bool) -> bool {
  let owner = job.username.as_ref();
  if owner.is_empty() {
    return superuser;
  }
  owner == current_user
}
