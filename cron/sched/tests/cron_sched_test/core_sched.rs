use std::{cell::Cell, future::poll_fn, pin::pin, rc::Rc, task::Poll};

use anydb_cron_sched::{KvCronStore, ShardCronSched};
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_cron::{
  CronAction, CronClaimReq, CronEngineKind, CronErr, CronJobMeta, CronRunStatus, CronStore,
  parse_action,
};
use anydb_spi_type::{Epoch, JobId, NodeId, TenantId};

use super::common::{RecordingErrorSink, RecordingTarget, block_on, box_fut};

#[test]
fn idle_scan_ordered_fire_failover_fencing_and_error_sink() {
  block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv.clone());
    let target = RecordingTarget {
      fail_job_id: Some(2),
      ..RecordingTarget::default()
    };
    let err_sink = RecordingErrorSink::default();
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store.clone(),
      target.clone(),
      err_sink.clone(),
    );

    // Idle shard does zero work.
    let idle = sched.tick(1000, 10).await.unwrap();
    assert_eq!(idle.polled, 0);
    assert_eq!(idle.succeeded, 0);

    // Register two jobs across different tenants due at 100 and 200.
    let j1 = CronJobMeta {
      job_id: JobId::new(1).unwrap(),
      tenant_id: TenantId::new(10).unwrap(),
      username: Box::from(""),
      name: Box::from("cert-scan"),
      expr: Box::from("* * * * *"),
      tz_offset_sec: 0,
      action: parse_action("ops", "worker:///ops/cert/scan").unwrap(),
      enabled: true,
      next_fire_sec: 100,
    };
    let j2 = CronJobMeta {
      job_id: JobId::new(2).unwrap(),
      tenant_id: TenantId::new(20).unwrap(),
      username: Box::from(""),
      name: Box::from("failing-sql"),
      expr: Box::from("* * * * *"),
      tz_offset_sec: 0,
      action: CronAction::EngineCmd {
        engine: CronEngineKind::Pg,
        db_name: Box::from("ops"),
        cmd: Box::from("SELECT 1"),
      },
      enabled: true,
      next_fire_sec: 200,
    };
    store.upsert_job(j1).await.unwrap();
    store.upsert_job(j2).await.unwrap();

    // At t=150 only job 1 fires.
    let s1 = sched.tick(150, 10).await.unwrap();
    assert_eq!(s1.polled, 1);
    assert_eq!(s1.succeeded, 1);
    assert_eq!(s1.failed, 0);
    assert_eq!(target.fired.borrow().len(), 1);
    assert_eq!(target.fired.borrow()[0].0, 1);

    // Simulate failover: store advances to epoch 2. Deposed epoch-1 owner must be fenced.
    kv.set_epoch(2);
    let fenced = sched.tick(250, 10).await;
    assert_eq!(fenced, Err(CronErr::EpochFenced));
    // Target MUST NOT have fired for job 2 under deposed epoch 1.
    assert_eq!(target.fired.borrow().len(), 1);

    // New owner at epoch 2 takes over and executes job 2 (which fails and emits to ErrorSink).
    let new_sched = ShardCronSched::new(
      2,
      NodeId::new(1),
      store.clone(),
      target.clone(),
      err_sink.clone(),
    );
    let s2 = new_sched.tick(250, 10).await.unwrap();
    assert_eq!(s2.polled, 2);
    assert_eq!(s2.succeeded, 1);
    assert_eq!(s2.failed, 1);

    let runs = store
      .list_run(TenantId::new(20).unwrap(), JobId::new(2).unwrap(), None, 5)
      .await
      .unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].status, CronRunStatus::Failed);
    assert_eq!(runs[0].node_id, NodeId::new(1));

    let err_li = err_sink.err_li.borrow();
    assert_eq!(err_li.len(), 1);
    assert_eq!(err_li[0].err_code.as_ref(), "CRON_EXEC_FAILED");
  }));
}

#[test]
fn concurrent_schedulers_claim_once_and_propagate_error_sink_failure() {
  block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(3);
    let store_a = KvCronStore::new(kv.clone());
    let store_b = KvCronStore::new(kv.clone());
    let tenant = TenantId::new(30).unwrap();
    let job_id = JobId::new(7).unwrap();
    store_a
      .upsert_job(CronJobMeta {
        job_id,
        tenant_id: tenant,
        username: Box::from(""),
        name: Box::from("race"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::EngineCmd {
          engine: CronEngineKind::Pg,
          db_name: Box::from("ops"),
          cmd: Box::from("SELECT 1"),
        },
        enabled: true,
        next_fire_sec: 120,
      })
      .await
      .unwrap();

    // Two concurrent claim_due calls at the same epoch yield at most one winner.
    let mut fut_a = pin!(store_a.claim_due(CronClaimReq {
      tenant_id: tenant,
      job_id,
      fire_sec: 120,
      next_fire_sec: 180,
      now_ms: 120_000,
      lease_ms: 10_000,
      owner_node: NodeId::new(101),
      owner_epoch: Epoch::new(3),
    }));
    let mut fut_b = pin!(store_b.claim_due(CronClaimReq {
      tenant_id: tenant,
      job_id,
      fire_sec: 120,
      next_fire_sec: 180,
      now_ms: 120_000,
      lease_ms: 10_000,
      owner_node: NodeId::new(202),
      owner_epoch: Epoch::new(3),
    }));
    let mut out_a = None;
    let mut out_b = None;
    let (res_a, res_b) = poll_fn(|cx| {
      if out_a.is_none()
        && let Poll::Ready(val) = fut_a.as_mut().poll(cx)
      {
        out_a = Some(val);
      }
      if out_b.is_none()
        && let Poll::Ready(val) = fut_b.as_mut().poll(cx)
      {
        out_b = Some(val);
      }
      if out_a.is_some() && out_b.is_some() {
        Poll::Ready((out_a.take().unwrap(), out_b.take().unwrap()))
      } else {
        Poll::Pending
      }
    })
    .await;
    let (a, b) = (res_a.unwrap(), res_b.unwrap());
    assert!(
      a.is_some() ^ b.is_some(),
      "exactly one scheduler must win the claim, got a={a:?} b={b:?}"
    );
    for (lease_opt, expected_node) in [(a, NodeId::new(101)), (b, NodeId::new(202))] {
      if let Some(lease) = lease_opt {
        assert_eq!(lease.tenant_id, tenant);
        assert_eq!(lease.job_id, job_id);
        assert_eq!(lease.fire_sec, 120);
        assert_eq!(lease.owner_node, expected_node);
        assert_eq!(lease.owner_epoch, Epoch::new(3));
        assert_eq!(lease.attempt, 1);
      }
    }

    // ErrorSink failure must propagate rather than be silently dropped, and allow takeover after lease.
    let failing_job_id = JobId::new(8).unwrap();
    store_a
      .upsert_job(CronJobMeta {
        job_id: failing_job_id,
        tenant_id: tenant,
        username: Box::from(""),
        name: Box::from("err-prop"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::EngineCmd {
          engine: CronEngineKind::Pg,
          db_name: Box::from("ops"),
          cmd: Box::from("SELECT 2"),
        },
        enabled: true,
        next_fire_sec: 200,
      })
      .await
      .unwrap();
    let err_sink = RecordingErrorSink {
      fail: Rc::new(Cell::new(true)),
      ..RecordingErrorSink::default()
    };
    let target = RecordingTarget {
      fail_job_id: Some(8),
      ..RecordingTarget::default()
    };
    let sched_fail = ShardCronSched::new(
      3,
      NodeId::new(11),
      store_a.clone(),
      target.clone(),
      err_sink.clone(),
    )
    .with_lease_ms(5_000);
    let err = sched_fail.tick(200, 8).await.unwrap_err();
    assert!(matches!(err, CronErr::Store(_)));

    // After lease expires (5s later at t=206) and sink recovers, node 22 takes over and persists error.
    err_sink.fail.set(false);
    let sched_recover = ShardCronSched::new(
      3,
      NodeId::new(22),
      store_b.clone(),
      target,
      err_sink.clone(),
    )
    .with_lease_ms(5_000);
    let stats = sched_recover.tick(206, 8).await.unwrap();
    assert_eq!(stats.failed, 1);
    assert_eq!(err_sink.err_li.borrow().len(), 1);
    let runs = store_b
      .list_run(tenant, failing_job_id, None, 5)
      .await
      .unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].node_id, NodeId::new(22));
    assert_eq!(runs[0].claim_gen, 2);
    assert_eq!(runs[0].attempt, 2);
  }));
}

#[test]
fn if23_removed_orphan_releases_expired_queue_for_limit_one_scheduler() {
  block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(4);
    let store_a = KvCronStore::new(kv.clone());
    let store_b = KvCronStore::new(kv.clone());
    let tenant = TenantId::new(50).unwrap();
    let job_a = JobId::new(101).unwrap();
    let job_b = JobId::new(102).unwrap();

    for (job_id, name, fire_sec) in [(job_a, "orphan-a", 100), (job_b, "live-b", 120)] {
      store_a
        .upsert_job(CronJobMeta {
          job_id,
          tenant_id: tenant,
          username: Box::from(""),
          name: Box::from(name),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::EngineCmd {
            engine: CronEngineKind::Pg,
            db_name: Box::from("ops"),
            cmd: Box::from("SELECT 1"),
          },
          enabled: true,
          next_fire_sec: fire_sec,
        })
        .await
        .unwrap();
    }

    // Node 11 claims A (expires at 105s) and B (expires at 125s), then crashes before completing.
    let claim_a = store_a
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: job_a,
        fire_sec: 100,
        next_fire_sec: 160,
        now_ms: 100_000,
        lease_ms: 5_000,
        owner_node: NodeId::new(11),
        owner_epoch: Epoch::new(4),
      })
      .await
      .unwrap()
      .unwrap();
    let _claim_b = store_a
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: job_b,
        fire_sec: 120,
        next_fire_sec: 180,
        now_ms: 120_000,
        lease_ms: 5_000,
        owner_node: NodeId::new(11),
        owner_epoch: Epoch::new(4),
      })
      .await
      .unwrap()
      .unwrap();

    // Remove A while its lease is expiring; then both A and B expire at t=130.
    assert!(store_a.remove_job(tenant, job_a).await.unwrap());

    let target = RecordingTarget::default();
    let err_sink = RecordingErrorSink::default();
    let sched_b = ShardCronSched::new(
      4,
      NodeId::new(22),
      store_b.clone(),
      target.clone(),
      err_sink,
    )
    .with_lease_ms(5_000);
    assert_eq!(sched_b.owner_node(), NodeId::new(22));

    // Within two tick(limit=1) calls, orphan A is retired and live B is taken over once.
    let mut total_polled = 0;
    for _ in 0..2 {
      let s = sched_b.tick(130, 1).await.unwrap();
      total_polled += s.polled;
    }
    assert_eq!(total_polled, 1);
    assert_eq!(
      target.fired.borrow().as_slice(),
      &[(job_b.get(), 120, true)]
    );

    // Third tick finds nothing pending for A or B.
    let s3 = sched_b.tick(130, 1).await.unwrap();
    assert_eq!(s3.polled, 0);

    // Late completion from old node 11 on A is fenced, and both histories remain readable.
    assert_eq!(
      store_a
        .complete_run(&claim_a, 131, CronRunStatus::Succeeded, None)
        .await,
      Err(CronErr::ClaimFenced)
    );
    let runs_a = store_b.list_run(tenant, job_a, None, 5).await.unwrap();
    assert_eq!(runs_a.len(), 1);
    assert_eq!(runs_a[0].status, CronRunStatus::Failed);
    let runs_b = store_b.list_run(tenant, job_b, None, 5).await.unwrap();
    assert_eq!(runs_b.len(), 1);
    assert_eq!(runs_b[0].status, CronRunStatus::Succeeded);
    assert_eq!(runs_b[0].node_id, NodeId::new(22));
    assert_eq!(runs_b[0].claim_gen, 2);
  }));
}

#[test]
fn ur7_06_claim_advances_only_to_matching_days() {
  // Start with a known-good first deadline to check the scheduler independently of registration.
  const BASE: i64 = 1_767_225_600;
  const DAY: i64 = 86_400;
  block_on(box_fut(async {
    for (raw, first_day, second_day) in [
      ("0 0 */2 * 1", 4, 18),
      ("0 0 5 * */2", 35, 63),
      ("0 0 1-31/2 * 1", 2, 4),
    ] {
      for expr in [raw.to_owned(), format!("0 {raw}")] {
        let first = BASE + first_day * DAY;
        let second = BASE + second_day * DAY;
        let kv = MemKvStore::new();
        kv.set_epoch(1);
        let store = KvCronStore::new(kv);
        let target = RecordingTarget::default();
        let sched = ShardCronSched::new(
          1,
          NodeId::new(1),
          store.clone(),
          target.clone(),
          RecordingErrorSink::default(),
        );
        let job_id = JobId::new(1).unwrap();
        let tenant = TenantId::new(10).unwrap();
        store
          .upsert_job(CronJobMeta {
            job_id,
            tenant_id: tenant,
            username: Box::from(""),
            name: Box::from("stepped-days"),
            expr: expr.as_str().into(),
            tz_offset_sec: 0,
            action: parse_action("ops", "SELECT 1").unwrap(),
            enabled: true,
            next_fire_sec: first,
          })
          .await
          .unwrap();
        assert_eq!(sched.tick(first - 1, 1).await.unwrap().polled, 0);
        assert_eq!(sched.tick(first, 1).await.unwrap().succeeded, 1, "{expr}");
        let next = store.get_job(tenant, job_id).await.unwrap().unwrap();
        assert_eq!(next.next_fire_sec, second, "{expr}");
        // Even a late poll covering every intervening day cannot claim another run.
        assert_eq!(sched.tick(second - 1, 1).await.unwrap().polled, 0, "{expr}");
        assert_eq!(sched.tick(second, 1).await.unwrap().succeeded, 1, "{expr}");
        assert_eq!(sched.tick(second, 1).await.unwrap().polled, 0);
        assert_eq!(
          target.fired.borrow().as_slice(),
          &[(job_id.get(), first, true), (job_id.get(), second, true)],
          "{expr}",
        );
        let runs = store.list_run(tenant, job_id, None, 3).await.unwrap();
        assert_eq!(runs.len(), 2);
        assert!(
          runs
            .iter()
            .all(|run| run.status == CronRunStatus::Succeeded && run.attempt == 1)
        );
      }
    }
  }));
}

#[test]
fn remote_job_after_empty_probe_is_discovered_on_refresh() {
  block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let reader = KvCronStore::new(kv.clone());
    let sched = ShardCronSched::new(
      1,
      NodeId::new(7),
      reader.clone(),
      RecordingTarget::default(),
      RecordingErrorSink::default(),
    );
    assert_eq!(sched.next_wake_ms().await.unwrap(), None);
    KvCronStore::new(kv)
      .upsert_job(CronJobMeta {
        job_id: JobId::new(1).unwrap(),
        tenant_id: TenantId::new(10).unwrap(),
        username: Box::from(""),
        name: Box::from("remote-job"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: parse_action("ops", "worker:///ops/cert/scan").unwrap(),
        enabled: true,
        next_fire_sec: 120,
      })
      .await
      .unwrap();
    assert_eq!(reader.full_discovery_cnt(), 1);
    sched.refresh_tenants();
    sched.refresh_tenants();
    assert_eq!(sched.next_wake_ms().await.unwrap(), Some(120_000));
    assert_eq!(sched.tick(120, 1).await.unwrap().succeeded, 1);
    assert_eq!(sched.tick(120, 1).await.unwrap().polled, 0);
    assert_eq!(reader.full_discovery_cnt(), 2);
  }));
}

#[test]
fn if248_global_limit_orders_both_queues_across_reverse_tenant_pages() {
  block_on(box_fut(async {
    const LIMIT: usize = 16;
    let tenant_li = (1..=1000)
      .rev()
      .map(|id| TenantId::new(id).unwrap())
      .collect::<Vec<_>>();
    let store = KvCronStore::with_tenants(MemKvStore::new(), tenant_li.clone());
    let mut due = Vec::new();
    let mut expired = Vec::new();
    for tenant_id in tenant_li {
      let tid = tenant_id.get();
      for id in (1..=16).rev() {
        let job_id = JobId::new(id).unwrap();
        let next_fire_sec = i64::try_from(1000 + tid % 7 + id % 4).unwrap();
        let deadline = 10_000 + tid % 5 + id % 3;
        let fire_sec = i64::try_from(id).unwrap();
        let size = if tid == 7 && id == 4 { 64 * 1024 } else { 8 };
        store
          .upsert_job(CronJobMeta {
            tenant_id,
            username: Box::from(""),
            job_id,
            name: format!("j-{id}").into(),
            expr: "* * * * *".into(),
            tz_offset_sec: 0,
            action: CronAction::WorkerFn {
              target: "queue/run".into(),
              payload: vec![7; size],
            },
            enabled: true,
            next_fire_sec: fire_sec,
          })
          .await
          .unwrap();
        store
          .claim_due(CronClaimReq {
            tenant_id,
            job_id,
            fire_sec,
            next_fire_sec,
            now_ms: 1,
            lease_ms: deadline - 1,
            owner_node: NodeId::new(222),
            owner_epoch: Epoch::new(1),
          })
          .await
          .unwrap()
          .unwrap();
        due.push((next_fire_sec, tid, id));
        expired.push((deadline, tid, id, fire_sec));
      }
    }
    due.sort_unstable();
    expired.sort_unstable();
    assert!(store.poll_due(i64::MAX, 0).await.unwrap().is_empty());
    assert!(
      store
        .poll_expired_run(u64::MAX, 0)
        .await
        .unwrap()
        .is_empty()
    );
    let job_li = store.poll_due(i64::MAX, LIMIT).await.unwrap();
    let run_li = store.poll_expired_run(u64::MAX, LIMIT).await.unwrap();
    assert_eq!(job_li.len(), LIMIT);
    assert_eq!(run_li.len(), LIMIT);
    assert!(
      matches!(&job_li[0].action,CronAction::WorkerFn {payload,..} if payload.len()==64*1024)
    );
    for (job, key) in job_li.iter().zip(due) {
      assert_eq!(
        (job.next_fire_sec, job.tenant_id.get(), job.job_id.get()),
        key
      );
    }
    for (run, (_, tid, id, fire)) in run_li.iter().zip(expired) {
      assert_eq!(
        (run.tenant_id.get(), run.job_id.get(), run.fire_sec),
        (tid, id, fire)
      );
    }
  }));
}

#[test]
fn if248_explicit_empty_scope_stays_empty_after_refresh() {
  block_on(box_fut(async {
    let kv = MemKvStore::new();
    let tenant = TenantId::new(10).unwrap();
    let store = KvCronStore::with_tenants(kv.clone(), vec![tenant, tenant]);
    let empty = KvCronStore::with_tenants(kv.clone(), Vec::new());
    store
      .upsert_job(CronJobMeta {
        job_id: JobId::new(1).unwrap(),
        tenant_id: tenant,
        username: Box::from(""),
        name: "only".into(),
        expr: "* * * * *".into(),
        tz_offset_sec: 0,
        action: CronAction::EngineCmd {
          engine: CronEngineKind::Pg,
          db_name: "test".into(),
          cmd: "SELECT 1".into(),
        },
        enabled: true,
        next_fire_sec: 60,
      })
      .await
      .unwrap();
    assert_eq!(store.poll_due(60, 2).await.unwrap().len(), 1);
    let scans = kv.scan_call_cnt();
    assert!(empty.poll_due(60, 2).await.unwrap().is_empty());
    empty.refresh_tenants();
    kv.set_epoch(2);
    assert!(empty.poll_due(60, 2).await.unwrap().is_empty());
    assert!(empty.poll_expired_run(90_000, 2).await.unwrap().is_empty());
    assert_eq!(empty.next_wake_ms().await.unwrap(), None);
    assert_eq!(empty.full_discovery_cnt(), 0);
    assert_eq!(kv.scan_call_cnt(), scans);
  }));
}
