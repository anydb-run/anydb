//! Trait-only async conformance checks for `anydb_spi_cron` implementations.

use anydb_spi_cron::{
  CronAction, CronErr, CronJobMeta, CronRunRecord, CronRunStatus, CronStore, CronTarget,
};
use anydb_spi_type::{Epoch, JobId, TenantId};

fn check(cond: bool, msg: &str) -> Result<(), Box<str>> {
  if cond {
    Ok(())
  } else {
    Err(Box::from(msg))
  }
}

fn check_err(res: Result<(), Box<str>>, ctx: &str) -> Result<(), Box<str>> {
  res.map_err(|msg| format!("{ctx}: {msg}").into_boxed_str())
}

fn sample_job(
  tenant_id: TenantId,
  job_id: JobId,
  name: &str,
  enabled: bool,
  next_fire_sec: i64,
) -> CronJobMeta {
  CronJobMeta {
    job_id,
    tenant_id,
    name: Box::from(name),
    expr: Box::from("* * * * *"),
    tz_offset_sec: 0,
    action: CronAction::DbCmd {
      db_name: Box::from("app"),
      cmd: Box::from("SELECT 1"),
    },
    enabled,
    next_fire_sec,
  }
}

fn make_tenant(raw: u64) -> Result<TenantId, Box<str>> {
  TenantId::new(raw).ok_or_else(|| Box::from("invalid tenant id"))
}

fn make_job_id(raw: u64) -> Result<JobId, Box<str>> {
  JobId::new(raw).ok_or_else(|| Box::from("invalid job id"))
}

/// Verifies core [`CronStore`] CRUD, due-index ordering/limit, disabled exclusion,
/// `advance_schedule`, and newest-first run history.
pub async fn verify_cron_store<S: CronStore>(store: &S) -> Result<(), Box<str>> {
  let tenant_a = make_tenant(9001)?;
  let tenant_b = make_tenant(9002)?;
  let job_early = make_job_id(9101)?;
  let job_late = make_job_id(9102)?;
  let job_disabled = make_job_id(9103)?;
  let job_other = make_job_id(9104)?;

  let j_late = sample_job(tenant_a, job_late, "late", true, 200);
  let j_early = sample_job(tenant_a, job_early, "early", true, 100);
  let j_disabled = sample_job(tenant_a, job_disabled, "disabled", false, 50);
  let j_other = sample_job(tenant_b, job_other, "other", true, 150);

  store
    .upsert_job(j_late.clone())
    .await
    .map_err(|e| format!("upsert late failed: {e}").into_boxed_str())?;
  store
    .upsert_job(j_early.clone())
    .await
    .map_err(|e| format!("upsert early failed: {e}").into_boxed_str())?;
  store
    .upsert_job(j_disabled.clone())
    .await
    .map_err(|e| format!("upsert disabled failed: {e}").into_boxed_str())?;
  store
    .upsert_job(j_other.clone())
    .await
    .map_err(|e| format!("upsert other failed: {e}").into_boxed_str())?;

  let fetched = store
    .get_job(tenant_a, job_early)
    .await
    .map_err(|e| format!("get_job failed: {e}").into_boxed_str())?;
  check(fetched == Some(j_early.clone()), "get_job mismatch")?;

  let tenant_a_li = store
    .list_jobs(tenant_a)
    .await
    .map_err(|e| format!("list_jobs failed: {e}").into_boxed_str())?;
  check(tenant_a_li.len() == 3, "expected 3 jobs for tenant_a")?;

  // limit == 0 returns empty result.
  let due_zero = store
    .poll_due(500, 0)
    .await
    .map_err(|e| format!("poll_due(0) failed: {e}").into_boxed_str())?;
  check(due_zero.is_empty(), "poll_due with limit 0 must be empty")?;

  // Disabled job at fire_sec=50 must be excluded; enabled jobs ordered by fire_sec.
  let due_first = store
    .poll_due(200, 2)
    .await
    .map_err(|e| format!("poll_due(200, 2) failed: {e}").into_boxed_str())?;
  check(due_first.len() == 2, "poll_due limit 2 must return 2 jobs")?;
  check(due_first[0].job_id == job_early, "first due job must be early")?;
  check(due_first[1].job_id == job_other, "second due job must be other")?;

  let due_all = store
    .poll_due(200, 10)
    .await
    .map_err(|e| format!("poll_due(200, 10) failed: {e}").into_boxed_str())?;
  check(due_all.len() == 3, "disabled job must be excluded from poll_due")?;
  check(due_all[2].job_id == job_late, "third due job must be late")?;

  // advance_schedule moves early job from 100 -> 300.
  store
    .advance_schedule(tenant_a, job_early, 100, 300, Epoch::new(100))
    .await
    .map_err(|e| format!("advance_schedule failed: {e}").into_boxed_str())?;
  let after_adv = store
    .get_job(tenant_a, job_early)
    .await
    .map_err(|e| format!("get_job after advance failed: {e}").into_boxed_str())?;
  check(
    after_adv.as_ref().map(|j| j.next_fire_sec) == Some(300),
    "advance_schedule did not update next_fire_sec",
  )?;
  let due_after_adv = store
    .poll_due(200, 10)
    .await
    .map_err(|e| format!("poll_due after advance failed: {e}").into_boxed_str())?;
  check(
    due_after_adv.len() == 2 && due_after_adv[0].job_id == job_other,
    "advanced job should no longer be due at 200",
  )?;
  let due_at_300 = store
    .poll_due(300, 10)
    .await
    .map_err(|e| format!("poll_due(300) failed: {e}").into_boxed_str())?;
  check(
    due_at_300.len() == 3 && due_at_300[2].job_id == job_early,
    "advanced job should appear at fire_sec=300",
  )?;

  // Run history must be ordered newest-first and honor limit.
  let rec_old = CronRunRecord {
    job_id: job_early,
    tenant_id: tenant_a,
    fire_sec: 100,
    finished_sec: 101,
    status: CronRunStatus::Succeeded,
    err_msg: None,
  };
  let rec_new = CronRunRecord {
    job_id: job_early,
    tenant_id: tenant_a,
    fire_sec: 300,
    finished_sec: 302,
    status: CronRunStatus::Failed,
    err_msg: Some(Box::from("boom")),
  };
  store
    .record_run(rec_old.clone())
    .await
    .map_err(|e| format!("record_run old failed: {e}").into_boxed_str())?;
  store
    .record_run(rec_new.clone())
    .await
    .map_err(|e| format!("record_run new failed: {e}").into_boxed_str())?;

  let run_zero = store
    .list_runs(job_early, 0)
    .await
    .map_err(|e| format!("list_runs(0) failed: {e}").into_boxed_str())?;
  check(run_zero.is_empty(), "list_runs with limit 0 must be empty")?;

  let run_one = store
    .list_runs(job_early, 1)
    .await
    .map_err(|e| format!("list_runs(1) failed: {e}").into_boxed_str())?;
  check(
    run_one.len() == 1 && run_one[0] == rec_new,
    "list_runs(1) must return newest record",
  )?;

  let run_all = store
    .list_runs(job_early, 10)
    .await
    .map_err(|e| format!("list_runs(10) failed: {e}").into_boxed_str())?;
  check(
    run_all == vec![rec_new, rec_old],
    "list_runs must return records newest-first",
  )?;

  // remove_job deletes job and clears its due entry.
  let removed = store
    .remove_job(tenant_a, job_early)
    .await
    .map_err(|e| format!("remove_job failed: {e}").into_boxed_str())?;
  check(removed, "remove_job should return true for existing job")?;
  let removed_again = store
    .remove_job(tenant_a, job_early)
    .await
    .map_err(|e| format!("remove_job repeat failed: {e}").into_boxed_str())?;
  check(!removed_again, "second remove_job should return false")?;
  let missing = store
    .get_job(tenant_a, job_early)
    .await
    .map_err(|e| format!("get_job after remove failed: {e}").into_boxed_str())?;
  check(missing.is_none(), "removed job must not be returned by get_job")?;

  // Best-effort cleanup of remaining conformance jobs.
  let _ = store.remove_job(tenant_a, job_late).await;
  let _ = store.remove_job(tenant_a, job_disabled).await;
  let _ = store.remove_job(tenant_b, job_other).await;
  Ok(())
}

/// Verifies that `advance_schedule` returns [`CronErr::EpochFenced`] when called with `stale_epoch`
/// behind the store's authoritative epoch.
pub async fn verify_cron_store_epoch_fence<S: CronStore>(
  store: &S,
  stale_epoch: Epoch,
) -> Result<(), Box<str>> {
  let tenant = make_tenant(9050)?;
  let job_id = make_job_id(9150)?;
  let job = sample_job(tenant, job_id, "fenced", true, 100);
  store
    .upsert_job(job)
    .await
    .map_err(|e| format!("upsert fenced job failed: {e}").into_boxed_str())?;
  let res = store
    .advance_schedule(tenant, job_id, 100, 200, stale_epoch)
    .await;
  let check_res = check(
    matches!(res, Err(CronErr::EpochFenced)),
    "advance_schedule with stale epoch must return CronErr::EpochFenced",
  );
  let _ = store.remove_job(tenant, job_id).await;
  check_err(check_res, "verify_cron_store_epoch_fence")
}

/// Verifies [`CronTarget::execute`] accepts a valid job invocation cleanly.
pub async fn verify_cron_target<T: CronTarget>(target: &T) -> Result<(), Box<str>> {
  let tenant = make_tenant(9099)?;
  let job_id = make_job_id(9199)?;
  let job = sample_job(tenant, job_id, "target-check", true, 42);
  target
    .execute(&job, 42)
    .await
    .map_err(|e| format!("target execute failed: {e}").into_boxed_str())?;
  Ok(())
}
