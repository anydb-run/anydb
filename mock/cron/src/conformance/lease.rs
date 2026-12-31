//! Orphan lease release, multi-tenant fairness, scale listing, and target checks.

use anydb_spi_cron::{CronClaimReq, CronErr, CronRunStatus, CronStore, CronTarget};
use anydb_spi_type::{Epoch, NodeId};

use super::{check, make_job_id, make_tenant, sample_job};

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
  let repeated = store
    .complete_run(&claim_a_hist, 102, CronRunStatus::Failed, None)
    .await;
  check(
    matches!(repeated, Err(CronErr::ClaimFenced)),
    "completing the original claim twice must return ClaimFenced",
  )?;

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

  for claim in [&claim_a, &claim_c] {
    let inflight = store
      .list_run(tenant, claim.job_id, None, 1)
      .await
      .map_err(|e| format!("list_run(removed job) failed: {e}").into_boxed_str())?;
    check(
      inflight.first().is_some_and(|r| {
        r.status == CronRunStatus::Running
          && r.fire_sec == claim.fire_sec
          && r.claim_gen == claim.claim_gen
          && r.finished_sec == 0
          && r.err_msg.is_none()
      }),
      &format!("removed job must stay Running until completion or retirement: {inflight:?}"),
    )?;
  }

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
      && runs_a[1].finished_sec == 101
      && runs_a[1].claim_gen == claim_a_hist.claim_gen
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

  // Immediate same-ID recreate while Running must neither resurrect the old orphan in
  // poll_expired_run nor deadlock claim_due when next_fire_sec coincides.
  let job_d = make_job_id(9174)?;
  let job_e = make_job_id(9175)?;
  store
    .upsert_job(sample_job(tenant, job_d, "recreate-d", true, 300))
    .await
    .map_err(|e| format!("upsert job_d failed: {e}").into_boxed_str())?;
  let _claim_d = store
    .claim_due(CronClaimReq {
      tenant_id: tenant,
      job_id: job_d,
      fire_sec: 300,
      next_fire_sec: 360,
      now_ms: 300_000,
      lease_ms: 5_000,
      owner_node: NodeId::new(11),
      owner_epoch: active_epoch,
    })
    .await
    .map_err(|e| format!("claim_d failed: {e}").into_boxed_str())?
    .ok_or_else(|| Box::<str>::from("claim_d must succeed"))?;
  check(
    store
      .remove_job(tenant, job_d)
      .await
      .map_err(|e| format!("remove_job(d) failed: {e}").into_boxed_str())?,
    "remove_job(d) must return true",
  )?;
  store
    .upsert_job(sample_job(tenant, job_d, "recreate-d-v2", true, 500))
    .await
    .map_err(|e| format!("recreate job_d failed: {e}").into_boxed_str())?;

  let expired_d = store
    .poll_expired_run(310_000, 10)
    .await
    .map_err(|e| format!("poll_expired_run(d) failed: {e}").into_boxed_str())?;
  check(
    !expired_d.iter().any(|rec| rec.job_id == job_d),
    "recreated job_d must not resurrect prior deleted job's orphan run",
  )?;
  let runs_d = store
    .list_run(tenant, job_d, None, 10)
    .await
    .map_err(|e| format!("list_run(d) failed: {e}").into_boxed_str())?;
  check(
    runs_d.len() == 1
      && runs_d[0].fire_sec == 300
      && runs_d[0].status == CronRunStatus::Failed
      && runs_d[0]
        .err_msg
        .as_deref()
        .is_some_and(|msg| msg.contains("orphaned")),
    "recreated job_d old orphan run must retire as Failed(orphaned)",
  )?;

  store
    .upsert_job(sample_job(tenant, job_e, "recreate-e", true, 400))
    .await
    .map_err(|e| format!("upsert job_e failed: {e}").into_boxed_str())?;
  let old_e = store
    .claim_due(CronClaimReq {
      tenant_id: tenant,
      job_id: job_e,
      fire_sec: 400,
      next_fire_sec: 460,
      now_ms: 400_000,
      lease_ms: 5_000,
      owner_node: NodeId::new(11),
      owner_epoch: active_epoch,
    })
    .await
    .map_err(|e| format!("claim old_e failed: {e}").into_boxed_str())?
    .ok_or_else(|| Box::<str>::from("claim old_e must succeed"))?;
  check(
    store
      .remove_job(tenant, job_e)
      .await
      .map_err(|e| format!("remove_job(e) failed: {e}").into_boxed_str())?,
    "remove_job(e) must return true",
  )?;
  store
    .upsert_job(sample_job(tenant, job_e, "recreate-e-v2", true, 400))
    .await
    .map_err(|e| format!("recreate job_e failed: {e}").into_boxed_str())?;
  let expired_e = store
    .poll_expired_run(410_000, 10)
    .await
    .map_err(|e| format!("poll_expired_run(e) failed: {e}").into_boxed_str())?;
  check(
    !expired_e.iter().any(|rec| rec.job_id == job_e),
    "recreated job_e must not resurrect prior deleted job's orphan run",
  )?;
  let new_e = store
    .claim_due(CronClaimReq {
      tenant_id: tenant,
      job_id: job_e,
      fire_sec: 400,
      next_fire_sec: 460,
      now_ms: 410_000,
      lease_ms: 5_000,
      owner_node: NodeId::new(11),
      owner_epoch: active_epoch,
    })
    .await
    .map_err(|e| format!("claim new_e failed: {e}").into_boxed_str())?
    .ok_or_else(|| {
      Box::<str>::from("recreated job_e with coinciding fire_sec must not deadlock")
    })?;
  let late_e = store
    .complete_run(&old_e, 411, CronRunStatus::Succeeded, None)
    .await;
  check(
    matches!(late_e, Err(CronErr::ClaimFenced)),
    "old_e claim from prior deleted job must receive ClaimFenced",
  )?;
  store
    .complete_run(&new_e, 412, CronRunStatus::Succeeded, None)
    .await
    .map_err(|e| format!("complete_run(new_e) failed: {e}").into_boxed_str())?;

  let _ = store.remove_job(tenant, job_d).await;
  let _ = store.remove_job(tenant, job_e).await;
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

  // More than 64 front-loaded orphan leases must all retire in a single poll_expired_run
  // call without returning an empty slice and starving trailing live expired runs.
  let tenant_burst = make_tenant(9082)?;
  for idx in 1..=70u64 {
    let job_id = make_job_id(idx)?;
    store
      .upsert_job(sample_job(
        tenant_burst,
        job_id,
        &format!("burst-{idx}"),
        true,
        100,
      ))
      .await
      .map_err(|e| format!("upsert burst {idx} failed: {e}").into_boxed_str())?;
    let _ = store
      .claim_due(CronClaimReq {
        tenant_id: tenant_burst,
        job_id,
        fire_sec: 100,
        next_fire_sec: 160,
        now_ms: 10_000 + idx,
        lease_ms: 5_000,
        owner_node: NodeId::new(11),
        owner_epoch: active_epoch,
      })
      .await
      .map_err(|e| format!("claim burst {idx} failed: {e}").into_boxed_str())?
      .ok_or_else(|| Box::<str>::from("claim burst must succeed"))?;
    if idx <= 64 {
      check(
        store
          .remove_job(tenant_burst, job_id)
          .await
          .map_err(|e| format!("remove burst orphan {idx} failed: {e}").into_boxed_str())?,
        "remove burst orphan must return true",
      )?;
    }
  }
  let live_burst = store
    .poll_expired_run(50_000, 6)
    .await
    .map_err(|e| format!("poll_expired_run after >64 orphans failed: {e}").into_boxed_str())?;
  check(
    live_burst.len() == 6
      && live_burst
        .iter()
        .enumerate()
        .all(|(i, r)| r.tenant_id == tenant_burst && r.job_id.get() == 65 + i as u64),
    "poll_expired_run must sweep >64 leading orphans and yield all 6 trailing live runs in one call",
  )?;
  for idx in 65..=70u64 {
    let _ = store.remove_job(tenant_burst, make_job_id(idx)?).await;
  }
  let drained = store
    .poll_expired_run(50_000, 10)
    .await
    .map_err(|e| format!("post-burst cleanup failed: {e}").into_boxed_str())?;
  check(
    drained.is_empty(),
    "burst cleanup should leave zero expired runs",
  )?;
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
