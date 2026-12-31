//! Trait-only async conformance checks for `anydb_spi_cron` implementations.

mod lease;
mod schedule;

use anydb_spi_cron::{CronAction, CronEngineKind, CronJobMeta};
use anydb_spi_type::{JobId, TenantId};
pub use lease::{
  verify_cron_store_multi_tenant_and_large_list, verify_cron_store_removed_orphan_release,
  verify_cron_target,
};
pub use schedule::{verify_cron_store, verify_cron_store_epoch_fence, verify_cron_store_takeover};

pub(crate) fn check(cond: bool, msg: &str) -> Result<(), Box<str>> {
  if cond { Ok(()) } else { Err(Box::from(msg)) }
}

pub(crate) fn check_err(res: Result<(), Box<str>>, ctx: &str) -> Result<(), Box<str>> {
  res.map_err(|msg| format!("{ctx}: {msg}").into_boxed_str())
}

pub(crate) fn sample_job(
  tenant_id: TenantId,
  job_id: JobId,
  name: &str,
  enabled: bool,
  next_fire_sec: i64,
) -> CronJobMeta {
  CronJobMeta {
    job_id,
    tenant_id,
    username: Box::from(""),
    name: Box::from(name),
    expr: Box::from("* * * * *"),
    tz_offset_sec: 0,
    action: CronAction::EngineCmd {
      engine: CronEngineKind::Pg,
      db_name: Box::from("app"),
      cmd: Box::from("SELECT 1"),
    },
    enabled,
    next_fire_sec,
  }
}

pub(crate) fn make_tenant(raw: u64) -> Result<TenantId, Box<str>> {
  TenantId::new(raw).ok_or_else(|| Box::from("invalid tenant id"))
}

pub(crate) fn make_job_id(raw: u64) -> Result<JobId, Box<str>> {
  JobId::new(raw).ok_or_else(|| Box::from("invalid job id"))
}
