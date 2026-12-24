use std::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  pin::pin,
  rc::Rc,
  task::Poll,
  thread,
  time::Duration,
};

use anydb_cron_sched::{KvCronStore, ShardCronSched};
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_cron::{
  CronAction, CronClaimReq, CronErr, CronJobMeta, CronResult, CronRunStatus, CronStore,
  CronTarget, parse_action,
};
use anydb_spi_type::{Epoch, JobId, NodeId, TenantId};
use anydb_spi_worker::{ErrorRecord, ErrorSink, WorkerErr, WorkerResult};
use hio_exec::Executor;
use hio_trait::{CoreId, IoDriver, IoResult, RemoteWake};

#[derive(Clone, Default)]
struct RecordingErrorSink {
  err_li: Rc<RefCell<Vec<ErrorRecord>>>,
  fail: Rc<Cell<bool>>,
}

impl ErrorSink for RecordingErrorSink {
  async fn record_error(&self, rec: ErrorRecord) -> WorkerResult<()> {
    if self.fail.get() {
      return Err(WorkerErr::Db(Box::from("simulated error sink failure")));
    }
    self.err_li.borrow_mut().push(rec);
    Ok(())
  }
}

#[derive(Clone)]
struct SleepWake;

impl RemoteWake for SleepWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }

  fn wake_from_core(&self, _core: CoreId) -> IoResult<()> {
    Ok(())
  }
}

struct SleepDriver;

impl IoDriver for SleepDriver {
  type Wake = SleepWake;

  fn local_wake(&self) -> Self::Wake {
    SleepWake
  }

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    if let Some(dur) = timeout {
      thread::sleep(dur);
    }
    Ok(0)
  }

  fn reclaim_idle(&self) {}
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let exec = Executor::new(Rc::new(SleepDriver));
  exec.block_on(fut)
}

type FiredLog = Rc<RefCell<Vec<(u64, i64, bool)>>>;

#[derive(Clone, Default)]
struct RecordingTarget {
  fired: FiredLog,
  fail_job_id: Option<u64>,
}

impl CronTarget for RecordingTarget {
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    let should_fail = self.fail_job_id == Some(job.job_id.get());
    self
      .fired
      .borrow_mut()
      .push((job.job_id.get(), fire_sec, !should_fail));
    if should_fail {
      return Err(CronErr::Target(Box::from("simulated target failure")));
    }
    Ok(())
  }
}

#[test]
fn idle_scan_ordered_fire_failover_fencing_and_error_sink() {
  block_on(async {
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
    name: Box::from("failing-sql"),
    expr: Box::from("* * * * *"),
    tz_offset_sec: 0,
    action: CronAction::DbCmd {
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
  assert_eq!(runs[0].node_id, 1);

  let err_li = err_sink.err_li.borrow();
  assert_eq!(err_li.len(), 1);
  assert_eq!(err_li[0].err_code.as_ref(), "CRON_EXEC_FAILED");
  });
}

#[test]
fn concurrent_schedulers_claim_once_and_propagate_error_sink_failure() {
  block_on(async {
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
        name: Box::from("race"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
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
      owner_node: 101,
      owner_epoch: Epoch::new(3),
    }));
    let mut fut_b = pin!(store_b.claim_due(CronClaimReq {
      tenant_id: tenant,
      job_id,
      fire_sec: 120,
      next_fire_sec: 180,
      now_ms: 120_000,
      lease_ms: 10_000,
      owner_node: 202,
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
    let won_a = res_a.unwrap().is_some();
    let won_b = res_b.unwrap().is_some();
    assert_ne!(won_a, won_b, "exactly one scheduler must win the claim");

    // ErrorSink failure must propagate rather than be silently dropped, and allow takeover after lease.
    let failing_job_id = JobId::new(8).unwrap();
    store_a
      .upsert_job(CronJobMeta {
        job_id: failing_job_id,
        tenant_id: tenant,
        name: Box::from("err-prop"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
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
    let sched_recover =
      ShardCronSched::new(3, NodeId::new(22), store_b.clone(), target, err_sink.clone())
        .with_lease_ms(5_000);
    let stats = sched_recover.tick(206, 8).await.unwrap();
    assert_eq!(stats.failed, 1);
    assert_eq!(err_sink.err_li.borrow().len(), 1);
    let runs = store_b.list_run(tenant, failing_job_id, None, 5).await.unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].node_id, 22);
    assert_eq!(runs[0].claim_gen, 2);
    assert_eq!(runs[0].attempt, 2);
  });
}

#[test]
fn if23_removed_orphan_releases_expired_queue_for_limit_one_scheduler() {
  block_on(async {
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
          name: Box::from(name),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::DbCmd {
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
        owner_node: 11,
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
        owner_node: 11,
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
    assert_eq!(target.fired.borrow().as_slice(), &[(job_b.get(), 120, true)]);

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
    assert_eq!(runs_b[0].node_id, 22);
    assert_eq!(runs_b[0].claim_gen, 2);
  });
}
