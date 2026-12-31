use anydb_mock_cron::{MockCronClock, MockCronStore, MockCronTarget, conformance};
use anydb_spi_cron::{
  CronAction, CronClaimReq, CronErr, CronExecOutcome, CronJobMeta, CronRunStatus, CronStore,
  CronTarget,
};
use anydb_spi_type::{Epoch, JobId, NodeId, TenantId};
use hio_test_support::block_on;

fn make_job(tenant: u64, job_id: u64, enabled: bool, next_fire_sec: i64) -> CronJobMeta {
  CronJobMeta {
    job_id: JobId::new(job_id).unwrap(),
    tenant_id: TenantId::new(tenant).unwrap(),
    username: Box::from(""),
    name: Box::from("job"),
    expr: Box::from("* * * * *"),
    tz_offset_sec: 0,
    action: CronAction::WorkerFn {
      target: Box::from("ops/ping"),
      payload: Vec::new(),
    },
    enabled,
    next_fire_sec,
  }
}

#[test]
fn mock_cron_clock_controls_time() {
  let clock = MockCronClock::new(100);
  let peer = clock.clone();
  assert_eq!(clock.now_sec(), 100);
  assert_eq!(clock.advance_sec(25), 125);
  assert_eq!(peer.now_sec(), 125);
  peer.set_sec(900);
  assert_eq!(clock.now_sec(), 900);
  assert_eq!(clock.advance_sec(i64::MAX), i64::MAX);
}

#[test]
fn cron_store_conformance_passes() {
  block_on(Box::pin(async {
    let store = MockCronStore::new();
    conformance::verify_cron_store(&store, Epoch::new(0))
      .await
      .unwrap();
    conformance::verify_cron_store_takeover(&store, Epoch::new(0))
      .await
      .unwrap();
    conformance::verify_cron_store_removed_orphan_release(&store, Epoch::new(0))
      .await
      .unwrap();
    conformance::verify_cron_store_multi_tenant_and_large_list(&store, Epoch::new(0))
      .await
      .unwrap();
  }));
}

#[test]
fn cron_store_epoch_fence_and_fault_injection() {
  block_on(Box::pin(async {
    let store = MockCronStore::new();
    store.set_epoch(Epoch::new(5));
    assert_eq!(store.epoch(), Epoch::new(5));

    conformance::verify_cron_store_epoch_fence(&store, Epoch::new(4))
      .await
      .unwrap();
    conformance::verify_cron_store_epoch_fence(&store, Epoch::new(6))
      .await
      .unwrap();

    // Exact matching epoch succeeds.
    let job = make_job(1, 10, true, 50);
    store.upsert_job(job).await.unwrap();
    let claim = store
      .claim_due(CronClaimReq {
        tenant_id: TenantId::new(1).unwrap(),
        job_id: JobId::new(10).unwrap(),
        fire_sec: 50,
        next_fire_sec: 90,
        now_ms: 50_000,
        lease_ms: 30_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(5),
      })
      .await
      .unwrap();
    let claim = claim.expect("due job must be claimed");
    assert_eq!(claim.fire_sec, 50);
    assert_eq!(claim.owner_epoch, Epoch::new(5));

    // Missing job returns JobNotFound.
    let missing = store
      .claim_due(CronClaimReq {
        tenant_id: TenantId::new(1).unwrap(),
        job_id: JobId::new(999).unwrap(),
        fire_sec: 10,
        next_fire_sec: 20,
        now_ms: 10_000,
        lease_ms: 30_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(5),
      })
      .await;
    assert_eq!(missing, Err(CronErr::JobNotFound));

    // Fault injection fails exactly n calls then recovers.
    store.fail_next_store(2, "disk full");
    assert_eq!(
      store.poll_due(100, 10).await,
      Err(CronErr::Store(Box::from("disk full")))
    );
    assert_eq!(
      store
        .get_job(TenantId::new(1).unwrap(), JobId::new(10).unwrap())
        .await,
      Err(CronErr::Store(Box::from("disk full")))
    );
    let due = store.poll_due(100, 10).await.unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].next_fire_sec, 90);

    store.fail_next_key_locked(1);
    let locked = store.poll_due(100, 10).await.unwrap_err();
    assert_eq!(locked, CronErr::KeyLocked);
    assert!(locked.is_retryable());
  }));
}

#[test]
fn cron_store_upsert_reindexes_and_disables_job() {
  block_on(Box::pin(async {
    let store = MockCronStore::new();
    let tenant = TenantId::new(7).unwrap();
    let job_id = JobId::new(70).unwrap();

    store.upsert_job(make_job(7, 70, true, 100)).await.unwrap();
    assert_eq!(store.poll_due(100, 10).await.unwrap().len(), 1);

    // Move fire time forward; old index slot at 100 must be gone.
    store.upsert_job(make_job(7, 70, true, 250)).await.unwrap();
    assert!(store.poll_due(100, 10).await.unwrap().is_empty());
    assert_eq!(store.poll_due(250, 10).await.unwrap().len(), 1);

    // Disabling removes from due index while keeping metadata readable.
    store.upsert_job(make_job(7, 70, false, 250)).await.unwrap();
    assert!(store.poll_due(500, 10).await.unwrap().is_empty());
    let got = store
      .get_job(tenant, job_id)
      .await
      .unwrap()
      .expect("disabled job remains readable");
    assert!(!got.enabled);
  }));
}

#[test]
fn cron_target_conformance_and_fault_injection() {
  block_on(Box::pin(async {
    let target = MockCronTarget::new();
    conformance::verify_cron_target(&target).await.unwrap();
    assert_eq!(target.call_li().len(), 1);
    target.clear_call_li();
    assert!(target.call_li().is_empty());

    let job = make_job(2, 20, true, 10);
    target.fail_next_target(1, "worker busy");
    assert_eq!(
      target.execute(&job, 10).await,
      Err(CronErr::Target(Box::from("worker busy")))
    );
    target.execute(&job, 20).await.unwrap();
    assert_eq!(
      target.call_li(),
      vec![
        (TenantId::new(2).unwrap(), JobId::new(20).unwrap(), 10),
        (TenantId::new(2).unwrap(), JobId::new(20).unwrap(), 20),
      ]
    );
  }));
}

#[test]
fn rv33_01_indexed_list_job_expired_poll_and_history_audit() {
  block_on(Box::pin(async {
    let store = MockCronStore::new();
    let epoch = Epoch::new(1);
    store.set_epoch(epoch);

    // 1. Completed job removed -> terminal run_map history remains readable for audit.
    let t_clean = TenantId::new(50).unwrap();
    let j_clean = JobId::new(500).unwrap();
    store
      .upsert_job(make_job(50, 500, true, 100))
      .await
      .unwrap();
    let claim_clean = store
      .claim_due(CronClaimReq {
        tenant_id: t_clean,
        job_id: j_clean,
        fire_sec: 100,
        next_fire_sec: 200,
        now_ms: 100_000,
        lease_ms: 1_000,
        owner_node: NodeId::new(1),
        owner_epoch: epoch,
      })
      .await
      .unwrap()
      .unwrap();
    store
      .complete_run(&claim_clean, 101, CronRunStatus::Succeeded, None)
      .await
      .unwrap();
    assert!(store.remove_job(t_clean, j_clean).await.unwrap());
    let clean_runs = store.list_run(t_clean, j_clean, None, 10).await.unwrap();
    assert_eq!(clean_runs.len(), 1);
    assert_eq!(clean_runs[0].status, CronRunStatus::Succeeded);

    // 2. Active lease takeover updates running_lease_map cleanly across many tenants.
    for tenant_raw in 100..300_u64 {
      let job = make_job(tenant_raw, tenant_raw * 10 + 1, true, 100);
      store.upsert_job(job).await.unwrap();
    }
    let t_hot = TenantId::new(250).unwrap();
    let j_hot = JobId::new(2501).unwrap();
    let c1 = store
      .claim_due(CronClaimReq {
        tenant_id: t_hot,
        job_id: j_hot,
        fire_sec: 100,
        next_fire_sec: 200,
        now_ms: 1_000,
        lease_ms: 500,
        owner_node: NodeId::new(1),
        owner_epoch: epoch,
      })
      .await
      .unwrap()
      .unwrap();
    // Take over after expiry with a longer lease: old 1_500 key must not stay in running_lease_map.
    let c2 = store
      .claim_due(CronClaimReq {
        tenant_id: t_hot,
        job_id: j_hot,
        fire_sec: 100,
        next_fire_sec: 200,
        now_ms: 1_600,
        lease_ms: 5_000,
        owner_node: NodeId::new(2),
        owner_epoch: epoch,
      })
      .await
      .unwrap()
      .unwrap();
    assert!(c2.claim_gen > c1.claim_gen);
    assert!(store.poll_expired_run(2_000, 10).await.unwrap().is_empty());
    let expired = store.poll_expired_run(6_600, 10).await.unwrap();
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].job_id, j_hot);

    // Tenant list returns only t_hot's jobs in ascending job_id order.
    store
      .upsert_job(make_job(250, 2500, true, 50))
      .await
      .unwrap();
    let listed = store.list_job(t_hot).await.unwrap();
    assert_eq!(
      listed.iter().map(|j| j.job_id).collect::<Vec<_>>(),
      vec![JobId::new(2500).unwrap(), j_hot]
    );
  }));
}

#[test]
fn rv23_03_removed_running_job_recreated_same_id_does_not_resurrect_orphan() {
  block_on(Box::pin(async {
    let store = MockCronStore::new();
    let epoch = Epoch::new(1);
    store.set_epoch(epoch);

    let tenant = TenantId::new(88).unwrap();
    let job_id = JobId::new(8801).unwrap();
    store
      .upsert_job(make_job(88, 8801, true, 100))
      .await
      .unwrap();
    let _old_claim = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id,
        fire_sec: 100,
        next_fire_sec: 200,
        now_ms: 1_000,
        lease_ms: 500,
        owner_node: NodeId::new(1),
        owner_epoch: epoch,
      })
      .await
      .unwrap()
      .unwrap();

    // Remove the job while running, then immediately recreate it with the same (tenant_id, job_id).
    assert!(store.remove_job(tenant, job_id).await.unwrap());
    store
      .upsert_job(make_job(88, 8801, true, 500))
      .await
      .unwrap();

    // When the old running lease expires, poll_expired_run must retire it as an orphan instead of
    // resurrecting it for the recreated job.
    let expired = store.poll_expired_run(2_000, 10).await.unwrap();
    assert!(expired.is_empty());

    let runs = store.list_run(tenant, job_id, None, 10).await.unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].fire_sec, 100);
    assert_eq!(runs[0].status, CronRunStatus::Failed);
    assert!(
      runs[0]
        .err_msg
        .as_deref()
        .is_some_and(|msg| msg.contains("orphaned"))
    );

    // The recreated job still fires cleanly at its new schedule.
    let new_claim = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id,
        fire_sec: 500,
        next_fire_sec: 600,
        now_ms: 500_000,
        lease_ms: 1_000,
        owner_node: NodeId::new(2),
        owner_epoch: epoch,
      })
      .await
      .unwrap()
      .unwrap();
    store
      .complete_run(&new_claim, 501, CronRunStatus::Succeeded, None)
      .await
      .unwrap();

    // Coinciding fire_sec after delete + recreate must never deadlock claim_due (both after
    // poll_expired_run and immediately before expiry).
    let job_same_fire = JobId::new(8802).unwrap();
    store
      .upsert_job(make_job(88, 8802, true, 100))
      .await
      .unwrap();
    let old_same_claim = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: job_same_fire,
        fire_sec: 100,
        next_fire_sec: 200,
        now_ms: 1_000,
        lease_ms: 500,
        owner_node: NodeId::new(1),
        owner_epoch: epoch,
      })
      .await
      .unwrap()
      .unwrap();
    assert!(store.remove_job(tenant, job_same_fire).await.unwrap());
    store
      .upsert_job(make_job(88, 8802, true, 100))
      .await
      .unwrap();
    assert!(store.poll_expired_run(2_000, 10).await.unwrap().is_empty());
    let reclaimed_after_orphan = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: job_same_fire,
        fire_sec: 100,
        next_fire_sec: 200,
        now_ms: 2_100,
        lease_ms: 1_000,
        owner_node: NodeId::new(1),
        owner_epoch: epoch,
      })
      .await
      .unwrap()
      .expect("recreated job with coinciding fire_sec must remain claimable");
    assert!(reclaimed_after_orphan.claim_gen > old_same_claim.claim_gen);
    let late_res = store
      .complete_run(&old_same_claim, 202, CronRunStatus::Succeeded, None)
      .await;
    assert!(matches!(late_res, Err(CronErr::ClaimFenced)));
    store
      .complete_run(&reclaimed_after_orphan, 101, CronRunStatus::Succeeded, None)
      .await
      .unwrap();
  }));
}

#[test]
fn rv33_01_poll_expired_run_bounds_orphan_scan_budget() {
  block_on(Box::pin(async {
    let store = MockCronStore::new();
    let epoch = Epoch::new(1);
    store.set_epoch(epoch);
    let tenant = TenantId::new(89).unwrap();

    // Seed 200 expired orphan leases expiring at 1_001..1_200.
    for idx in 1..=200_u64 {
      let jid = JobId::new(9000 + idx).unwrap();
      store
        .upsert_job(make_job(89, 9000 + idx, true, 100))
        .await
        .unwrap();
      let _ = store
        .claim_due(CronClaimReq {
          tenant_id: tenant,
          job_id: jid,
          fire_sec: 100,
          next_fire_sec: 200,
          now_ms: 500 + idx,
          lease_ms: 500,
          owner_node: NodeId::new(1),
          owner_epoch: epoch,
        })
        .await
        .unwrap()
        .unwrap();
      assert!(store.remove_job(tenant, jid).await.unwrap());
    }

    // Add 1 live expired job expiring at 2_000 (after all 200 orphans).
    let live_jid = JobId::new(9999).unwrap();
    store
      .upsert_job(make_job(89, 9999, true, 100))
      .await
      .unwrap();
    let _ = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: live_jid,
        fire_sec: 100,
        next_fire_sec: 200,
        now_ms: 1_500,
        lease_ms: 500,
        owner_node: NodeId::new(1),
        owner_epoch: epoch,
      })
      .await
      .unwrap()
      .unwrap();

    // Following IF198/R2L3_02 parity with KvCronStore, a single poll sweeps all 200 leading
    // orphans without returning empty batches and immediately yields the trailing live expired job.
    let live_batch = store.poll_expired_run(3_000, 1).await.unwrap();
    assert_eq!(live_batch.len(), 1);
    assert_eq!(live_batch[0].job_id, live_jid);
    assert!(store.remove_job(tenant, live_jid).await.unwrap());
    let follow_up = store.poll_expired_run(3_000, 10).await.unwrap();
    assert!(follow_up.is_empty());
  }));
}

#[test]
fn one_shot_job_auto_disables_and_clears_due_after_completion() {
  block_on(Box::pin(async {
    let store = MockCronStore::new();
    let epoch = Epoch::new(1);
    store.set_epoch(epoch);
    let tenant = TenantId::new(91).unwrap();
    let job_id = JobId::new(9101).unwrap();
    let mut job = make_job(91, 9101, true, 100);
    job.expr = Box::from("at 100");
    store.upsert_job(job).await.unwrap();

    let claim = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id,
        fire_sec: 100,
        next_fire_sec: 100,
        now_ms: 100_000,
        lease_ms: 1_000,
        owner_node: NodeId::new(1),
        owner_epoch: epoch,
      })
      .await
      .unwrap()
      .unwrap();
    store
      .complete_run_with_outcome(
        &claim,
        101,
        CronRunStatus::Succeeded,
        CronExecOutcome {
          job_pid: 777,
          return_message: Box::from("done"),
        },
      )
      .await
      .unwrap();

    let after = store.get_job(tenant, job_id).await.unwrap().unwrap();
    assert!(!after.enabled);
    assert_eq!(after.next_fire_sec, 0);
    assert!(store.poll_due(1_000, 10).await.unwrap().is_empty());
    let runs = store.list_run(tenant, job_id, None, 10).await.unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].job_pid, 777);
    assert_eq!(&*runs[0].return_message, "done");

    let second_id = JobId::new(9102).unwrap();
    let mut second = make_job(91, 9102, true, 200);
    second.expr = Box::from("at 200");
    store.upsert_job(second).await.unwrap();
    let second_claim = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: second_id,
        fire_sec: 200,
        next_fire_sec: 200,
        now_ms: 200_000,
        lease_ms: 1_000,
        owner_node: NodeId::new(1),
        owner_epoch: epoch,
      })
      .await
      .unwrap()
      .unwrap();
    store
      .complete_run(&second_claim, 201, CronRunStatus::Succeeded, None)
      .await
      .unwrap();
    let second_after = store.get_job(tenant, second_id).await.unwrap().unwrap();
    assert!(!second_after.enabled);
    assert_eq!(second_after.next_fire_sec, 0);
  }));
}
