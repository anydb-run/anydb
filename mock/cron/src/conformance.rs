//! Trait-only async conformance checks for `anydb_spi_cron` implementations.

use anydb_spi_cron::{
  CronAction, CronClaim, CronClaimReq, CronErr, CronJobMeta, CronRunStatus, CronStore, CronTarget,
};
use anydb_spi_type::{Epoch, JobId, NodeId, TenantId};

fn check(cond: bool, msg: &str) -> Result<(), Box<str>> {
  if cond { Ok(()) } else { Err(Box::from(msg)) }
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
/// `claim_due`/`complete_run`, tenant-isolated `list_run` cursor pagination, and `remove_job`.
pub async fn verify_cron_store<S: CronStore>(
  store: &S,
  active_epoch: Epoch,
) -> Result<(), Box<str>> {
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
  let j_shared_b = sample_job(tenant_b, job_early, "shared-id-b", true, 120);

  for job in [&j_late, &j_early, &j_disabled, &j_other, &j_shared_b] {
    store
      .upsert_job(job.clone())
      .await
      .map_err(|e| format!("upsert {} failed: {e}", job.name).into_boxed_str())?;
  }

  let fetched = store
    .get_job(tenant_a, job_early)
    .await
    .map_err(|e| format!("get_job failed: {e}").into_boxed_str())?;
  check(fetched == Some(j_early.clone()), "get_job mismatch")?;

  let tenant_a_li = store
    .list_job(tenant_a)
    .await
    .map_err(|e| format!("list_job failed: {e}").into_boxed_str())?;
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
  check(
    due_first[0].job_id == job_early,
    "first due job must be early",
  )?;
  check(
    due_first[1].job_id == job_early,
    "second due job must be shared_b at 120",
  )?;

  let due_all = store
    .poll_due(200, 10)
    .await
    .map_err(|e| format!("poll_due(200, 10) failed: {e}").into_boxed_str())?;
  check(
    due_all.len() == 4,
    "disabled job must be excluded from poll_due",
  )?;
  check(due_all[3].job_id == job_late, "fourth due job must be late")?;

  // claim_due moves early job from 100 -> 300 and creates Running row.
  let claim_100 = store
    .claim_due(CronClaimReq {
      tenant_id: tenant_a,
      job_id: job_early,
      fire_sec: 100,
      next_fire_sec: 300,
      now_ms: 100_000,
      lease_ms: 30_000,
      owner_node: NodeId::new(11),
      owner_epoch: active_epoch,
    })
    .await
    .map_err(|e| format!("claim_due(100) failed: {e}").into_boxed_str())?
    .ok_or_else(|| Box::<str>::from("claim_due(100) must succeed"))?;
  check(claim_100.claim_gen == 1, "first claim_gen must be 1")?;
  check(
    claim_100.owner_node == NodeId::new(11),
    "claim owner_node mismatch",
  )?;

  // Competing claim while lease is active must return None.
  let dup_claim = store
    .claim_due(CronClaimReq {
      tenant_id: tenant_a,
      job_id: job_early,
      fire_sec: 100,
      next_fire_sec: 300,
      now_ms: 105_000,
      lease_ms: 30_000,
      owner_node: NodeId::new(22),
      owner_epoch: active_epoch,
    })
    .await
    .map_err(|e| format!("competing claim_due failed: {e}").into_boxed_str())?;
  check(
    dup_claim.is_none(),
    "competing claim during active lease must return None",
  )?;

  let after_adv = store
    .get_job(tenant_a, job_early)
    .await
    .map_err(|e| format!("get_job after claim failed: {e}").into_boxed_str())?;
  check(
    after_adv.as_ref().map(|j| j.next_fire_sec) == Some(300),
    "claim_due did not update next_fire_sec",
  )?;

  // Claim and complete fire_sec=300 BEFORE completing fire_sec=100 (out-of-order completion).
  let claim_300 = store
    .claim_due(CronClaimReq {
      tenant_id: tenant_a,
      job_id: job_early,
      fire_sec: 300,
      next_fire_sec: 400,
      now_ms: 300_000,
      lease_ms: 30_000,
      owner_node: NodeId::new(11),
      owner_epoch: active_epoch,
    })
    .await
    .map_err(|e| format!("claim_due(300) failed: {e}").into_boxed_str())?
    .ok_or_else(|| Box::<str>::from("claim_due(300) must succeed"))?;

  // Also claim and complete same job_id under tenant_b to verify tenant isolation.
  let claim_b = store
    .claim_due(CronClaimReq {
      tenant_id: tenant_b,
      job_id: job_early,
      fire_sec: 120,
      next_fire_sec: 500,
      now_ms: 120_000,
      lease_ms: 30_000,
      owner_node: NodeId::new(99),
      owner_epoch: active_epoch,
    })
    .await
    .map_err(|e| format!("claim_due(tenant_b) failed: {e}").into_boxed_str())?
    .ok_or_else(|| Box::<str>::from("claim_due(tenant_b) must succeed"))?;
  store
    .complete_run(&claim_b, 121, CronRunStatus::Succeeded, None)
    .await
    .map_err(|e| format!("complete_run(tenant_b) failed: {e}").into_boxed_str())?;

  // Complete 300 first, then 100.
  store
    .complete_run(
      &claim_300,
      302,
      CronRunStatus::Failed,
      Some(Box::from("boom")),
    )
    .await
    .map_err(|e| format!("complete_run(300) failed: {e}").into_boxed_str())?;
  store
    .complete_run(&claim_100, 101, CronRunStatus::Succeeded, None)
    .await
    .map_err(|e| format!("complete_run(100) failed: {e}").into_boxed_str())?;

  // Stale claim_gen or wrong node must be fenced.
  let stale_claim = CronClaim {
    claim_gen: claim_100.claim_gen + 99,
    ..claim_100
  };
  let fence_res = store
    .complete_run(&stale_claim, 102, CronRunStatus::Succeeded, None)
    .await;
  check(
    matches!(fence_res, Err(CronErr::ClaimFenced)),
    "complete_run with mismatched claim_gen must return ClaimFenced",
  )?;

  // Run history must be tenant-isolated, ordered by fire_sec desc, and support cursor paging.
  let run_zero = store
    .list_run(tenant_a, job_early, None, 0)
    .await
    .map_err(|e| format!("list_run(0) failed: {e}").into_boxed_str())?;
  check(run_zero.is_empty(), "list_run with limit 0 must be empty")?;

  let run_one = store
    .list_run(tenant_a, job_early, None, 1)
    .await
    .map_err(|e| format!("list_run(1) failed: {e}").into_boxed_str())?;
  check(
    run_one.len() == 1
      && run_one[0].fire_sec == 300
      && run_one[0].tenant_id == tenant_a
      && run_one[0].status == CronRunStatus::Failed
      && run_one[0].node_id == NodeId::new(11),
    "list_run(1) must return newest fire_sec for tenant_a",
  )?;

  let run_page_two = store
    .list_run(tenant_a, job_early, Some(300), 10)
    .await
    .map_err(|e| format!("list_run(before=300) failed: {e}").into_boxed_str())?;
  check(
    run_page_two.len() == 1
      && run_page_two[0].fire_sec == 100
      && run_page_two[0].tenant_id == tenant_a
      && run_page_two[0].status == CronRunStatus::Succeeded,
    "list_run(before=300) must return fire_sec=100 for tenant_a",
  )?;

  let run_empty_page = store
    .list_run(tenant_a, job_early, Some(100), 10)
    .await
    .map_err(|e| format!("list_run(before=100) failed: {e}").into_boxed_str())?;
  check(
    run_empty_page.is_empty(),
    "list_run(before=100) must be empty",
  )?;

  let run_b = store
    .list_run(tenant_b, job_early, None, 10)
    .await
    .map_err(|e| format!("list_run(tenant_b) failed: {e}").into_boxed_str())?;
  check(
    run_b.len() == 1 && run_b[0].tenant_id == tenant_b && run_b[0].fire_sec == 120,
    "list_run(tenant_b) must isolate same job_id across tenants",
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
  check(
    missing.is_none(),
    "removed job must not be returned by get_job",
  )?;

  let _ = store.remove_job(tenant_a, job_late).await;
  let _ = store.remove_job(tenant_a, job_disabled).await;
  let _ = store.remove_job(tenant_b, job_other).await;
  let _ = store.remove_job(tenant_b, job_early).await;
  Ok(())
}

/// Verifies lease takeover after crash and late completion fencing for [`CronStore`].
pub async fn verify_cron_store_takeover<S: CronStore>(
  store: &S,
  active_epoch: Epoch,
) -> Result<(), Box<str>> {
  let tenant = make_tenant(9060)?;
  let job_id = make_job_id(9160)?;
  let job = sample_job(tenant, job_id, "takeover", true, 100);
  store
    .upsert_job(job)
    .await
    .map_err(|e| format!("upsert takeover job failed: {e}").into_boxed_str())?;

  let claim_node1 = store
    .claim_due(CronClaimReq {
      tenant_id: tenant,
      job_id,
      fire_sec: 100,
      next_fire_sec: 160,
      now_ms: 100_000,
      lease_ms: 10_000,
      owner_node: NodeId::new(1),
      owner_epoch: active_epoch,
    })
    .await
    .map_err(|e| format!("node 1 claim failed: {e}").into_boxed_str())?
    .ok_or_else(|| Box::<str>::from("node 1 claim must succeed"))?;

  // Before lease expiry, poll_expired_run is empty and node 2 cannot steal.
  let early_expired = store
    .poll_expired_run(109_999, 10)
    .await
    .map_err(|e| format!("poll_expired_run early failed: {e}").into_boxed_str())?;
  check(
    !early_expired
      .iter()
      .any(|r| r.tenant_id == tenant && r.job_id == job_id),
    "unexpired running claim must not be reported expired",
  )?;
  let early_steal = store
    .claim_due(CronClaimReq {
      tenant_id: tenant,
      job_id,
      fire_sec: 100,
      next_fire_sec: 160,
      now_ms: 109_999,
      lease_ms: 10_000,
      owner_node: NodeId::new(2),
      owner_epoch: active_epoch,
    })
    .await
    .map_err(|e| format!("early steal claim failed: {e}").into_boxed_str())?;
  check(
    early_steal.is_none(),
    "node 2 must not take over before lease expiry",
  )?;

  // After lease expiry, poll_expired_run finds it and node 2 takes over cleanly.
  let expired = store
    .poll_expired_run(110_000, 10)
    .await
    .map_err(|e| format!("poll_expired_run failed: {e}").into_boxed_str())?;
  check(
    expired
      .iter()
      .any(|r| r.tenant_id == tenant && r.job_id == job_id && r.fire_sec == 100),
    "expired running claim must be discoverable via poll_expired_run",
  )?;

  let claim_node2 = store
    .claim_due(CronClaimReq {
      tenant_id: tenant,
      job_id,
      fire_sec: 100,
      next_fire_sec: 160,
      now_ms: 110_000,
      lease_ms: 10_000,
      owner_node: NodeId::new(2),
      owner_epoch: active_epoch,
    })
    .await
    .map_err(|e| format!("node 2 takeover failed: {e}").into_boxed_str())?
    .ok_or_else(|| Box::<str>::from("node 2 takeover must succeed"))?;
  check(
    claim_node2.claim_gen == 2,
    "takeover must increment claim_gen",
  )?;
  check(claim_node2.attempt == 2, "takeover must increment attempt")?;
  check(
    claim_node2.owner_node == NodeId::new(2),
    "takeover must record node 2",
  )?;

  // Late complete_run from crashed node 1 must be fenced.
  let late_res = store
    .complete_run(&claim_node1, 111, CronRunStatus::Succeeded, None)
    .await;
  check(
    matches!(late_res, Err(CronErr::ClaimFenced)),
    "late complete_run from superseded node 1 must return ClaimFenced",
  )?;

  store
    .complete_run(&claim_node2, 112, CronRunStatus::Succeeded, None)
    .await
    .map_err(|e| format!("node 2 complete_run failed: {e}").into_boxed_str())?;

  let runs = store
    .list_run(tenant, job_id, None, 5)
    .await
    .map_err(|e| format!("list_run after takeover failed: {e}").into_boxed_str())?;
  check(
    runs.len() == 1
      && runs[0].node_id == NodeId::new(2)
      && runs[0].claim_gen == 2
      && runs[0].attempt == 2
      && runs[0].status == CronRunStatus::Succeeded,
    "completed takeover run must preserve node_id, claim_gen, and attempt",
  )?;

  let _ = store.remove_job(tenant, job_id).await;
  Ok(())
}

/// Verifies that `claim_due` returns [`CronErr::EpochFenced`] when called with `wrong_epoch`
/// not matching the store's authoritative epoch.
pub async fn verify_cron_store_epoch_fence<S: CronStore>(
  store: &S,
  wrong_epoch: Epoch,
) -> Result<(), Box<str>> {
  let tenant = make_tenant(9050)?;
  let job_id = make_job_id(9150)?;
  let job = sample_job(tenant, job_id, "fenced", true, 100);
  store
    .upsert_job(job)
    .await
    .map_err(|e| format!("upsert fenced job failed: {e}").into_boxed_str())?;
  let res = store
    .claim_due(CronClaimReq {
      tenant_id: tenant,
      job_id,
      fire_sec: 100,
      next_fire_sec: 200,
      now_ms: 100_000,
      lease_ms: 30_000,
      owner_node: NodeId::new(1),
      owner_epoch: wrong_epoch,
    })
    .await;
  let check_res = check(
    matches!(res, Err(CronErr::EpochFenced)),
    "claim_due with mismatched epoch must return CronErr::EpochFenced",
  );
  let _ = store.remove_job(tenant, job_id).await;
  check_err(check_res, "verify_cron_store_epoch_fence")
}

/// Verifies [`CronStore`] releases expired orphan runs from removed jobs without starving live runs,
/// preserves completed history, and fences late completion tokens.
pub async fn verify_cron_store_removed_orphan_release<S: CronStore>(
  store: &S,
  active_epoch: Epoch,
) -> Result<(), Box<str>> {
  let tenant = make_tenant(9070)?;
  let job_a = make_job_id(9171)?;
  let job_b = make_job_id(9172)?;
  let job_c = make_job_id(9173)?;

  store
    .upsert_job(sample_job(tenant, job_a, "orphan-a", true, 100))
    .await
    .map_err(|e| format!("upsert job_a failed: {e}").into_boxed_str())?;
  store
    .upsert_job(sample_job(tenant, job_b, "live-b", true, 100))
    .await
    .map_err(|e| format!("upsert job_b failed: {e}").into_boxed_str())?;
  store
    .upsert_job(sample_job(tenant, job_c, "completed-c", true, 100))
    .await
    .map_err(|e| format!("upsert job_c failed: {e}").into_boxed_str())?;

  // Give A an earlier completed run so we verify remove_job + orphan cleanup keeps history intact.
  let claim_a_hist = store
    .claim_due(CronClaimReq {
      tenant_id: tenant,
      job_id: job_a,
      fire_sec: 100,
      next_fire_sec: 160,
      now_ms: 100_000,
      lease_ms: 5_000,
      owner_node: NodeId::new(11),
      owner_epoch: active_epoch,
    })
    .await
    .map_err(|e| format!("claim_a_hist failed: {e}").into_boxed_str())?
    .ok_or_else(|| Box::<str>::from("claim_a_hist must succeed"))?;
  store
    .complete_run(&claim_a_hist, 101, CronRunStatus::Succeeded, None)
    .await
    .map_err(|e| format!("complete_run(a_hist) failed: {e}").into_boxed_str())?;

  // Claim A (expires at 170_000), B (expires at 180_000), and C (expires at 185_000).
  let claim_a = store
    .claim_due(CronClaimReq {
      tenant_id: tenant,
      job_id: job_a,
      fire_sec: 160,
      next_fire_sec: 220,
      now_ms: 160_000,
      lease_ms: 10_000,
      owner_node: NodeId::new(11),
      owner_epoch: active_epoch,
    })
    .await
    .map_err(|e| format!("claim_a failed: {e}").into_boxed_str())?
    .ok_or_else(|| Box::<str>::from("claim_a must succeed"))?;
  let _claim_b = store
    .claim_due(CronClaimReq {
      tenant_id: tenant,
      job_id: job_b,
      fire_sec: 100,
      next_fire_sec: 160,
      now_ms: 170_000,
      lease_ms: 10_000,
      owner_node: NodeId::new(11),
      owner_epoch: active_epoch,
    })
    .await
    .map_err(|e| format!("claim_b failed: {e}").into_boxed_str())?
    .ok_or_else(|| Box::<str>::from("claim_b must succeed"))?;
  let claim_c = store
    .claim_due(CronClaimReq {
      tenant_id: tenant,
      job_id: job_c,
      fire_sec: 100,
      next_fire_sec: 160,
      now_ms: 175_000,
      lease_ms: 10_000,
      owner_node: NodeId::new(11),
      owner_epoch: active_epoch,
    })
    .await
    .map_err(|e| format!("claim_c failed: {e}").into_boxed_str())?
    .ok_or_else(|| Box::<str>::from("claim_c must succeed"))?;

  // Remove A and C while running; C completes BEFORE expiry, A expires without completing.
  check(
    store
      .remove_job(tenant, job_a)
      .await
      .map_err(|e| format!("remove_job(a) failed: {e}").into_boxed_str())?,
    "remove_job(a) must return true",
  )?;
  check(
    store
      .remove_job(tenant, job_c)
      .await
      .map_err(|e| format!("remove_job(c) failed: {e}").into_boxed_str())?,
    "remove_job(c) must return true",
  )?;

  store
    .complete_run(&claim_c, 176, CronRunStatus::Succeeded, None)
    .await
    .map_err(|e| {
      format!("in-flight complete_run(c) after remove must succeed: {e}").into_boxed_str()
    })?;

  // After all leases expire, limit=1 polling must retire orphan A and return B within two polls.
  let mut saw_b = false;
  for _ in 0..2 {
    let batch = store
      .poll_expired_run(190_000, 1)
      .await
      .map_err(|e| format!("poll_expired_run failed: {e}").into_boxed_str())?;
    if let Some(rec) = batch.first() {
      check(
        rec.job_id == job_b,
        "orphan A must not be returned as takeable",
      )?;
      saw_b = true;
      let takeover_b = store
        .claim_due(CronClaimReq {
          tenant_id: tenant,
          job_id: job_b,
          fire_sec: 100,
          next_fire_sec: 160,
          now_ms: 190_000,
          lease_ms: 10_000,
          owner_node: NodeId::new(22),
          owner_epoch: active_epoch,
        })
        .await
        .map_err(|e| format!("takeover_b failed: {e}").into_boxed_str())?
        .ok_or_else(|| Box::<str>::from("takeover_b must succeed"))?;
      store
        .complete_run(&takeover_b, 191, CronRunStatus::Succeeded, None)
        .await
        .map_err(|e| format!("complete_run(takeover_b) failed: {e}").into_boxed_str())?;
      break;
    }
  }
  check(
    saw_b,
    "live expired job B must be yielded within 2 polls of limit=1",
  )?;

  let third = store
    .poll_expired_run(190_000, 10)
    .await
    .map_err(|e| format!("third poll_expired_run failed: {e}").into_boxed_str())?;
  check(third.is_empty(), "no expired running runs should remain")?;

  // Late complete_run on already-retired orphan A must be fenced.
  let late_a = store
    .complete_run(&claim_a, 192, CronRunStatus::Succeeded, None)
    .await;
  check(
    matches!(late_a, Err(CronErr::ClaimFenced)),
    "late complete_run on retired orphan A must return ClaimFenced",
  )?;

  // Both completed history of A (fire_sec=100) and retired orphan run (fire_sec=160) remain readable,
  // and C's already-completed Succeeded run did NOT turn into Failed.
  let runs_a = store
    .list_run(tenant, job_a, None, 10)
    .await
    .map_err(|e| format!("list_run(a) failed: {e}").into_boxed_str())?;
  check(
    runs_a.len() == 2
      && runs_a[0].fire_sec == 160
      && runs_a[0].status == CronRunStatus::Failed
      && runs_a[1].fire_sec == 100
      && runs_a[1].status == CronRunStatus::Succeeded,
    "list_run(a) must preserve Succeeded history and Failed orphan record",
  )?;

  let runs_c = store
    .list_run(tenant, job_c, None, 10)
    .await
    .map_err(|e| format!("list_run(c) failed: {e}").into_boxed_str())?;
  check(
    runs_c.len() == 1 && runs_c[0].status == CronRunStatus::Succeeded,
    "completed run of removed job C must remain Succeeded",
  )?;

  let _ = store.remove_job(tenant, job_b).await;
  Ok(())
}

/// Verifies [`CronStore`] `list_job` beyond 1024 entries and multi-tenant
/// `poll_expired_run` fairness without tenant-order or orphan starvation (`IF198`).
pub async fn verify_cron_store_multi_tenant_and_large_list<S: CronStore>(
  store: &S,
  active_epoch: Epoch,
) -> Result<(), Box<str>> {
  let tenant_scale = make_tenant(9079)?;
  let total_jobs = 1100u64;
  for idx in 1..=total_jobs {
    let job_id = make_job_id(idx)?;
    store
      .upsert_job(sample_job(
        tenant_scale,
        job_id,
        &format!("scale-{idx}"),
        false,
        1000,
      ))
      .await
      .map_err(|e| format!("scale upsert {idx} failed: {e}").into_boxed_str())?;
  }
  let listed = store
    .list_job(tenant_scale)
    .await
    .map_err(|e| format!("scale list_job failed: {e}").into_boxed_str())?;
  check(
    listed.len() == total_jobs as usize,
    "list_job must return all jobs beyond 1024 without truncation",
  )?;
  check(
    listed.windows(2).all(|w| w[0].job_id < w[1].job_id),
    "list_job must return jobs sorted by job_id ascending",
  )?;
  for idx in 1..=total_jobs {
    let _ = store.remove_job(tenant_scale, make_job_id(idx)?).await;
  }

  let tenant_low = make_tenant(9080)?;
  let tenant_high = make_tenant(9081)?;
  let low_orphan_li = [make_job_id(1)?, make_job_id(2)?, make_job_id(3)?];
  let low_live = make_job_id(4)?;
  let high_live = make_job_id(5)?;

  for (idx, job_id) in low_orphan_li.iter().copied().enumerate() {
    store
      .upsert_job(sample_job(
        tenant_low,
        job_id,
        &format!("orphan-{idx}"),
        true,
        100,
      ))
      .await
      .map_err(|e| format!("upsert low orphan failed: {e}").into_boxed_str())?;
    let _ = store
      .claim_due(CronClaimReq {
        tenant_id: tenant_low,
        job_id,
        fire_sec: 100,
        next_fire_sec: 160,
        now_ms: 10_000 + u64::try_from(idx).unwrap_or(0) * 1000,
        lease_ms: 5_000,
        owner_node: NodeId::new(11),
        owner_epoch: active_epoch,
      })
      .await
      .map_err(|e| format!("claim low orphan failed: {e}").into_boxed_str())?
      .ok_or_else(|| Box::<str>::from("claim low orphan must succeed"))?;
    check(
      store
        .remove_job(tenant_low, job_id)
        .await
        .map_err(|e| format!("remove low orphan failed: {e}").into_boxed_str())?,
      "remove low orphan must return true",
    )?;
  }

  store
    .upsert_job(sample_job(tenant_low, low_live, "low-live", true, 100))
    .await
    .map_err(|e| format!("upsert low_live failed: {e}").into_boxed_str())?;
  let _ = store
    .claim_due(CronClaimReq {
      tenant_id: tenant_low,
      job_id: low_live,
      fire_sec: 100,
      next_fire_sec: 160,
      now_ms: 45_000,
      lease_ms: 5_000,
      owner_node: NodeId::new(11),
      owner_epoch: active_epoch,
    })
    .await
    .map_err(|e| format!("claim low_live failed: {e}").into_boxed_str())?
    .ok_or_else(|| Box::<str>::from("claim low_live must succeed"))?;

  store
    .upsert_job(sample_job(tenant_high, high_live, "high-live", true, 100))
    .await
    .map_err(|e| format!("upsert high_live failed: {e}").into_boxed_str())?;
  let _ = store
    .claim_due(CronClaimReq {
      tenant_id: tenant_high,
      job_id: high_live,
      fire_sec: 100,
      next_fire_sec: 160,
      now_ms: 20_000,
      lease_ms: 5_000,
      owner_node: NodeId::new(12),
      owner_epoch: active_epoch,
    })
    .await
    .map_err(|e| format!("claim high_live failed: {e}").into_boxed_str())?
    .ok_or_else(|| Box::<str>::from("claim high_live must succeed"))?;

  // With limit=1, tenant_low orphans (15s-17s) must retire without starving tenant_high (25s),
  // and tenant_high (25s) must precede tenant_low's later live run (50s).
  let first = store
    .poll_expired_run(100_000, 1)
    .await
    .map_err(|e| format!("multi-tenant poll_expired_run(1) failed: {e}").into_boxed_str())?;
  check(
    first.len() == 1 && first[0].tenant_id == tenant_high && first[0].job_id == high_live,
    "poll_expired_run(1) must return earliest live expired run across tenants without orphan starvation",
  )?;

  let all = store
    .poll_expired_run(100_000, 10)
    .await
    .map_err(|e| format!("multi-tenant poll_expired_run(10) failed: {e}").into_boxed_str())?;
  check(
    all.len() == 2
      && all[0].tenant_id == tenant_high
      && all[0].job_id == high_live
      && all[1].tenant_id == tenant_low
      && all[1].job_id == low_live,
    "poll_expired_run(10) must order live expired runs globally across tenants by lease expiry",
  )?;

  let _ = store.remove_job(tenant_low, low_live).await;
  let _ = store.remove_job(tenant_high, high_live).await;
  let _ = store.poll_expired_run(100_000, 10).await;
  Ok(())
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
