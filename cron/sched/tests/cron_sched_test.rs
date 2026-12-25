use std::{
  cell::{Cell, RefCell},
  future::{Future, pending, poll_fn},
  pin::pin,
  rc::Rc,
  task::{Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use anydb_cron_sched::{CronWake, KvCronStore, ShardCronSched};
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_cron::{
  CronAction, CronClaim, CronClaimReq, CronErr, CronJobMeta, CronResult, CronRunStatus, CronStore,
  CronTarget, parse_action,
};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DeadlineMs, Epoch, JobId, NodeId, TenantId};
use anydb_spi_worker::{ErrorRecord, ErrorSink, WorkerErr, WorkerResult};
use anydb_store::rel_table_range;
use hio_exec::Executor;
use hio_trait::{CoreId, IoDriver, IoResult, RemoteWake};
use hlc_clock::HlcTs;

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
    assert_eq!(runs[0].node_id, NodeId::new(1));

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
  });
}

#[derive(Clone)]
struct KeyLockedKvStore {
  inner: MemKvStore,
  lock_reads: Rc<Cell<bool>>,
}

struct KeyLockedKvTxn<T> {
  inner: T,
  lock_reads: Rc<Cell<bool>>,
}

impl<T: KvTxn> KvTxn for KeyLockedKvTxn<T> {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if self.lock_reads.get() {
      return Err(KvErr::KeyLocked);
    }
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if self.lock_reads.get() {
      return Err(KvErr::KeyLocked);
    }
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    if self.lock_reads.get() {
      return Err(KvErr::KeyLocked);
    }
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if self.lock_reads.get() {
      return Err(KvErr::KeyLocked);
    }
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for KeyLockedKvStore {
  type Txn = KeyLockedKvTxn<<MemKvStore as KvStore>::Txn>;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    if self.lock_reads.get() {
      return Err(KvErr::KeyLocked);
    }
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    if self.lock_reads.get() {
      return Err(KvErr::KeyLocked);
    }
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if self.lock_reads.get() {
      return Err(KvErr::KeyLocked);
    }
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    if self.lock_reads.get() {
      return Err(KvErr::KeyLocked);
    }
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if self.lock_reads.get() {
      return Err(KvErr::KeyLocked);
    }
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(KeyLockedKvTxn {
      inner: self.inner.begin(deadline).await?,
      lock_reads: Rc::clone(&self.lock_reads),
    })
  }
}

#[test]
fn if107_kv_key_locked_preserves_retryable_cron_err_variant() {
  block_on(async {
    let lock_reads = Rc::new(Cell::new(false));
    let kv = KeyLockedKvStore {
      inner: MemKvStore::new(),
      lock_reads: Rc::clone(&lock_reads),
    };
    kv.inner.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant = TenantId::new(88).unwrap();
    let job_id = JobId::new(1).unwrap();
    store
      .upsert_job(CronJobMeta {
        job_id,
        tenant_id: tenant,
        name: Box::from("locked"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
          db_name: Box::from("ops"),
          cmd: Box::from("SELECT 1"),
        },
        enabled: true,
        next_fire_sec: 100,
      })
      .await
      .unwrap();

    lock_reads.set(true);
    for res in [
      store.get_job(tenant, job_id).await.map(|_| ()),
      store.list_job(tenant).await.map(|_| ()),
      store.list_run(tenant, job_id, None, 5).await.map(|_| ()),
      store.poll_due(200, 5).await.map(|_| ()),
      store.poll_expired_run(200_000, 5).await.map(|_| ()),
      store
        .claim_due(CronClaimReq {
          tenant_id: tenant,
          job_id,
          fire_sec: 100,
          next_fire_sec: 160,
          now_ms: 100_000,
          lease_ms: 30_000,
          owner_node: NodeId::new(1),
          owner_epoch: Epoch::new(1),
        })
        .await
        .map(|_| ()),
    ] {
      let err = res.expect_err("locked store read must surface CronErr::KeyLocked");
      assert_eq!(err, CronErr::KeyLocked);
      assert!(err.is_retryable());
    }

    lock_reads.set(false);
    assert!(store.get_job(tenant, job_id).await.unwrap().is_some());
  });
}

#[test]
fn if198_kv_cron_store_over_64_orphans_starvation_and_write_key_locked() {
  block_on(async {
    // 1. Over 64 expired orphans (> EXPIRED_SCAN_BATCH_MIN = 64) in tenant_low must retire
    //    without starving tenant_high's live expired run even at limit = 1.
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant_low = TenantId::new(1001).unwrap();
    let tenant_high = TenantId::new(1002).unwrap();

    for idx in 1..=150_u64 {
      let jid = JobId::new(idx).unwrap();
      store
        .upsert_job(CronJobMeta {
          job_id: jid,
          tenant_id: tenant_low,
          name: Box::from(format!("orphan-{idx}")),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::DbCmd {
            db_name: Box::from("ops"),
            cmd: Box::from("SELECT 1"),
          },
          enabled: true,
          next_fire_sec: 100,
        })
        .await
        .unwrap();
      let _ = store
        .claim_due(CronClaimReq {
          tenant_id: tenant_low,
          job_id: jid,
          fire_sec: 100,
          next_fire_sec: 160,
          now_ms: 10_000 + idx,
          lease_ms: 1_000,
          owner_node: NodeId::new(1),
          owner_epoch: Epoch::new(1),
        })
        .await
        .unwrap()
        .unwrap();
      assert!(store.remove_job(tenant_low, jid).await.unwrap());
    }

    let live_high = JobId::new(1).unwrap();
    store
      .upsert_job(CronJobMeta {
        job_id: live_high,
        tenant_id: tenant_high,
        name: Box::from("live-high"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
          db_name: Box::from("ops"),
          cmd: Box::from("SELECT 2"),
        },
        enabled: true,
        next_fire_sec: 100,
      })
      .await
      .unwrap();
    let _ = store
      .claim_due(CronClaimReq {
        tenant_id: tenant_high,
        job_id: live_high,
        fire_sec: 100,
        next_fire_sec: 160,
        now_ms: 50_000,
        lease_ms: 1_000,
        owner_node: NodeId::new(2),
        owner_epoch: Epoch::new(1),
      })
      .await
      .unwrap()
      .unwrap();

    let polled = store.poll_expired_run(100_000, 1).await.unwrap();
    assert_eq!(polled.len(), 1);
    assert_eq!(polled[0].tenant_id, tenant_high);
    assert_eq!(polled[0].job_id, live_high);

    // 2. KeyLocked on upsert_job and remove_job also surfaces retryable CronErr::KeyLocked.
    let lock_reads = Rc::new(Cell::new(false));
    let locked_kv = KeyLockedKvStore {
      inner: MemKvStore::new(),
      lock_reads: Rc::clone(&lock_reads),
    };
    locked_kv.inner.set_epoch(1);
    let locked_store = KvCronStore::new(locked_kv);
    let j_meta = CronJobMeta {
      job_id: JobId::new(7).unwrap(),
      tenant_id: tenant_low,
      name: Box::from("lock-w"),
      expr: Box::from("* * * * *"),
      tz_offset_sec: 0,
      action: CronAction::DbCmd {
        db_name: Box::from("ops"),
        cmd: Box::from("SELECT 1"),
      },
      enabled: true,
      next_fire_sec: 100,
    };
    locked_store.upsert_job(j_meta.clone()).await.unwrap();
    lock_reads.set(true);
    let up_err = locked_store.upsert_job(j_meta).await.unwrap_err();
    assert_eq!(up_err, CronErr::KeyLocked);
    assert!(up_err.is_retryable());
    let rm_err = locked_store
      .remove_job(tenant_low, JobId::new(7).unwrap())
      .await
      .unwrap_err();
    assert_eq!(rm_err, CronErr::KeyLocked);
    assert!(rm_err.is_retryable());
  });
}

#[derive(Clone)]
struct CommitFaultKvStore {
  inner: MemKvStore,
  next_commit_err: Rc<RefCell<Option<KvErr>>>,
}

impl CommitFaultKvStore {
  fn new(epoch: u64) -> Self {
    let inner = MemKvStore::new();
    inner.set_epoch(epoch);
    Self {
      inner,
      next_commit_err: Rc::new(RefCell::new(None)),
    }
  }

  fn inject_next_commit_err(&self, err: KvErr) {
    *self.next_commit_err.borrow_mut() = Some(err);
  }
}

struct CommitFaultKvTxn<T> {
  inner: T,
  next_commit_err: Rc<RefCell<Option<KvErr>>>,
}

impl<T: KvTxn> KvTxn for CommitFaultKvTxn<T> {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    let injected = self.next_commit_err.borrow_mut().take();
    if let Some(err) = injected {
      let _ = self.inner.rollback().await;
      return Err(err);
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for CommitFaultKvStore {
  type Txn = CommitFaultKvTxn<<MemKvStore as KvStore>::Txn>;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(CommitFaultKvTxn {
      inner: self.inner.begin(deadline).await?,
      next_commit_err: Rc::clone(&self.next_commit_err),
    })
  }
}

#[test]
fn commit_stage_key_locked_vs_conflict_and_claim_fenced_mapping() {
  block_on(async {
    let kv = CommitFaultKvStore::new(5);
    let store = KvCronStore::new(kv.clone());
    let tenant = TenantId::new(202).unwrap();
    let job_id = JobId::new(1).unwrap();

    store
      .upsert_job(CronJobMeta {
        job_id,
        tenant_id: tenant,
        name: Box::from("commit-err-map"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
          db_name: Box::from("ops"),
          cmd: Box::from("SELECT 1"),
        },
        enabled: true,
        next_fire_sec: 100,
      })
      .await
      .unwrap();

    let claim_req = CronClaimReq {
      tenant_id: tenant,
      job_id,
      fire_sec: 100,
      next_fire_sec: 160,
      now_ms: 100_000,
      lease_ms: 5_000,
      owner_node: NodeId::new(1),
      owner_epoch: Epoch::new(5),
    };

    // 1. KeyLocked at claim_due commit stage returns retryable CronErr::KeyLocked (not Ok(None)).
    kv.inject_next_commit_err(KvErr::KeyLocked);
    let claim_locked_err = store.claim_due(claim_req).await.unwrap_err();
    assert_eq!(claim_locked_err, CronErr::KeyLocked);
    assert!(claim_locked_err.is_retryable());

    // Genuine OCC / uniqueness conflicts at claim_due commit stage still yield Ok(None).
    kv.inject_next_commit_err(KvErr::Conflict);
    assert_eq!(store.claim_due(claim_req).await.unwrap(), None);
    kv.inject_next_commit_err(KvErr::AlreadyExists);
    assert_eq!(store.claim_due(claim_req).await.unwrap(), None);

    // Retrying claim_due after transient KeyLocked succeeds cleanly.
    let claim = store.claim_due(claim_req).await.unwrap().unwrap();

    // 2. KeyLocked at complete_run commit stage returns retryable CronErr::KeyLocked.
    kv.inject_next_commit_err(KvErr::KeyLocked);
    let complete_locked_err = store
      .complete_run(&claim, 101, CronRunStatus::Succeeded, None)
      .await
      .unwrap_err();
    assert_eq!(complete_locked_err, CronErr::KeyLocked);
    assert!(complete_locked_err.is_retryable());

    // Genuine OCC / uniqueness conflicts at complete_run commit stage map to non-retryable ClaimFenced.
    kv.inject_next_commit_err(KvErr::Conflict);
    let complete_conflict_err = store
      .complete_run(&claim, 101, CronRunStatus::Succeeded, None)
      .await
      .unwrap_err();
    assert_eq!(complete_conflict_err, CronErr::ClaimFenced);
    assert!(!complete_conflict_err.is_retryable());

    kv.inject_next_commit_err(KvErr::AlreadyExists);
    let complete_dup_err = store
      .complete_run(&claim, 101, CronRunStatus::Succeeded, None)
      .await
      .unwrap_err();
    assert_eq!(complete_dup_err, CronErr::ClaimFenced);
    assert!(!complete_dup_err.is_retryable());

    // Retrying complete_run after transient KeyLocked / fault succeeds.
    store
      .complete_run(&claim, 101, CronRunStatus::Succeeded, None)
      .await
      .unwrap();

    // Real generation takeover conflict on complete_run still returns ClaimFenced.
    let job_takeover = JobId::new(2).unwrap();
    store
      .upsert_job(CronJobMeta {
        job_id: job_takeover,
        tenant_id: tenant,
        name: Box::from("takeover-fenced"),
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
    let old_claim = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: job_takeover,
        fire_sec: 200,
        next_fire_sec: 260,
        now_ms: 200_000,
        lease_ms: 5_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(5),
      })
      .await
      .unwrap()
      .unwrap();
    let new_claim = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: job_takeover,
        fire_sec: 200,
        next_fire_sec: 260,
        now_ms: 206_000,
        lease_ms: 5_000,
        owner_node: NodeId::new(2),
        owner_epoch: Epoch::new(5),
      })
      .await
      .unwrap()
      .unwrap();
    assert_eq!(new_claim.claim_gen, 2);
    let fenced_err = store
      .complete_run(&old_claim, 207, CronRunStatus::Succeeded, None)
      .await
      .unwrap_err();
    assert_eq!(fenced_err, CronErr::ClaimFenced);
    assert!(!fenced_err.is_retryable());
    store
      .complete_run(&new_claim, 207, CronRunStatus::Succeeded, None)
      .await
      .unwrap();

    // 3. KeyLocked at poll_expired_run orphan-retirement commit stage also returns CronErr::KeyLocked.
    let orphan_job = JobId::new(3).unwrap();
    store
      .upsert_job(CronJobMeta {
        job_id: orphan_job,
        tenant_id: tenant,
        name: Box::from("orphan-lock"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
          db_name: Box::from("ops"),
          cmd: Box::from("SELECT 3"),
        },
        enabled: true,
        next_fire_sec: 300,
      })
      .await
      .unwrap();
    let _ = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: orphan_job,
        fire_sec: 300,
        next_fire_sec: 360,
        now_ms: 300_000,
        lease_ms: 1_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(5),
      })
      .await
      .unwrap()
      .unwrap();
    assert!(store.remove_job(tenant, orphan_job).await.unwrap());

    kv.inject_next_commit_err(KvErr::KeyLocked);
    let poll_locked_err = store.poll_expired_run(305_000, 10).await.unwrap_err();
    assert_eq!(poll_locked_err, CronErr::KeyLocked);
    assert!(poll_locked_err.is_retryable());

    // Retrying poll_expired_run cleanly retires the orphan once lock clears.
    let expired = store.poll_expired_run(305_000, 10).await.unwrap();
    assert!(expired.is_empty());
  });
}

#[derive(Clone, Default)]
struct BarrierTarget {
  inflight: Rc<Cell<usize>>,
  peak: Rc<Cell<usize>>,
  release_at: usize,
  waiter_li: Rc<RefCell<Vec<Waker>>>,
  fired: Rc<RefCell<Vec<u64>>>,
}

impl CronTarget for BarrierTarget {
  async fn execute(&self, job: &CronJobMeta, _fire_sec: i64) -> CronResult<()> {
    let cur = self.inflight.get() + 1;
    self.inflight.set(cur);
    if cur > self.peak.get() {
      self.peak.set(cur);
    }
    if cur >= self.release_at {
      for w in self.waiter_li.borrow_mut().drain(..) {
        w.wake();
      }
    } else {
      let mut waited = false;
      poll_fn(|cx| {
        if self.peak.get() >= self.release_at || waited {
          Poll::Ready(())
        } else {
          waited = true;
          self.waiter_li.borrow_mut().push(cx.waker().clone());
          Poll::Pending
        }
      })
      .await;
    }
    self.inflight.set(self.inflight.get().saturating_sub(1));
    self.fired.borrow_mut().push(job.job_id.get());
    Ok(())
  }
}

#[test]
fn w06_bounded_concurrency_executes_due_batch_concurrently() {
  block_on(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant = TenantId::new(77).unwrap();
    for id in 1..=8_u64 {
      store
        .upsert_job(CronJobMeta {
          job_id: JobId::new(id).unwrap(),
          tenant_id: tenant,
          name: Box::from(format!("conc-{id}")),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::DbCmd {
            db_name: Box::from("ops"),
            cmd: Box::from("SELECT 1"),
          },
          enabled: true,
          next_fire_sec: 100,
        })
        .await
        .unwrap();
    }

    let target = BarrierTarget {
      release_at: 4,
      ..BarrierTarget::default()
    };
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store.clone(),
      target.clone(),
      RecordingErrorSink::default(),
    )
    .with_max_concurrency(4);

    let stats = sched.tick(100, 16).await.unwrap();
    assert_eq!(stats.polled, 8);
    assert_eq!(stats.succeeded, 8);
    assert_eq!(stats.failed, 0);
    assert_eq!(target.peak.get(), 4);
    assert_eq!(target.fired.borrow().len(), 8);
  });
}

#[derive(Clone)]
struct CountingScanKv {
  inner: MemKvStore,
  scan_cnt: Rc<Cell<usize>>,
}

struct CountingScanTxn<T> {
  inner: T,
  scan_cnt: Rc<Cell<usize>>,
}

impl<T: KvTxn> KvTxn for CountingScanTxn<T> {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for CountingScanKv {
  type Txn = CountingScanTxn<<MemKvStore as KvStore>::Txn>;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(CountingScanTxn {
      inner: self.inner.begin(deadline).await?,
      scan_cnt: Rc::clone(&self.scan_cnt),
    })
  }
}

#[test]
fn w06_event_driven_peek_zero_full_scan_earlier_wake_and_epoch_failover() {
  block_on(async {
    let raw_kv = MemKvStore::new();
    raw_kv.set_epoch(1);
    let scan_cnt = Rc::new(Cell::new(0));
    let kv = CountingScanKv {
      inner: raw_kv.clone(),
      scan_cnt: Rc::clone(&scan_cnt),
    };
    let store = KvCronStore::new(kv);
    let tenant = TenantId::new(901).unwrap();

    // Seed 2,000 future jobs starting at t = 10_000s.
    for idx in 1..=2_000_u64 {
      store
        .upsert_job(CronJobMeta {
          job_id: JobId::new(idx).unwrap(),
          tenant_id: tenant,
          name: Box::from(format!("future-{idx}")),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::DbCmd {
            db_name: Box::from("ops"),
            cmd: Box::from("SELECT 1"),
          },
          enabled: true,
          next_fire_sec: 10_000 + idx as i64,
        })
        .await
        .unwrap();
    }

    // Peeking next_wake_ms performs O(T) index probes (no full scan over 2,000 future tasks).
    scan_cnt.set(0);
    assert_eq!(store.next_wake_ms().await.unwrap(), Some(10_001_000));
    assert!(
      scan_cnt.get() <= 4,
      "expected O(T) index probes, observed {} scans",
      scan_cnt.get()
    );

    let target = RecordingTarget::default();
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store.clone(),
      target.clone(),
      RecordingErrorSink::default(),
    );
    let wake = CronWake::new();
    let now_ms = Rc::new(Cell::new(500_000_u64));
    let sleep_durs: Rc<RefCell<Vec<Duration>>> = Rc::new(RefCell::new(Vec::new()));
    let sleep_waker: Rc<RefCell<Option<Waker>>> = Rc::new(RefCell::new(None));

    let mut loop_fut = pin!(sched.run_until(
      &wake,
      16,
      || now_ms.get(),
      |dur| {
        sleep_durs.borrow_mut().push(dur);
        let slot = Rc::clone(&sleep_waker);
        async move {
          let mut done = false;
          poll_fn(|cx| {
            if done {
              Poll::Ready(())
            } else {
              done = true;
              *slot.borrow_mut() = Some(cx.waker().clone());
              Poll::Pending
            }
          })
          .await;
        }
      },
    ));

    // Step 1: Loop peeks future deadline (10_001s) without polling tick() and sleeps cleanly.
    let dummy_waker = Waker::noop();
    let mut cx = std::task::Context::from_waker(dummy_waker);
    assert!(matches!(loop_fut.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(sleep_durs.borrow().len(), 1);
    assert!(sleep_durs.borrow()[0] >= Duration::from_secs(9_000));
    assert!(target.fired.borrow().is_empty());

    // Step 2: Insert an earlier job at t = 450s (<= now 500s) and wake immediately.
    store
      .upsert_job(CronJobMeta {
        job_id: JobId::new(9_999).unwrap(),
        tenant_id: tenant,
        name: Box::from("early"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
          db_name: Box::from("ops"),
          cmd: Box::from("SELECT 42"),
        },
        enabled: true,
        next_fire_sec: 450,
      })
      .await
      .unwrap();
    wake.notify_schedule();
    assert!(matches!(loop_fut.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(target.fired.borrow().as_slice(), &[(9_999, 450, true)]);
    // Next wake is now the next minute boundary (540s - 500s = 40s), not 10_001s.
    assert_eq!(sleep_durs.borrow().len(), 2);
    assert_eq!(sleep_durs.borrow()[1], Duration::from_secs(40));

    // Step 3: Simulate shard failover to epoch 2, insert due job at 500s, notify epoch + wake.
    raw_kv.set_epoch(2);
    store
      .upsert_job(CronJobMeta {
        job_id: JobId::new(10_000).unwrap(),
        tenant_id: tenant,
        name: Box::from("failover-job"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
          db_name: Box::from("ops"),
          cmd: Box::from("SELECT 99"),
        },
        enabled: true,
        next_fire_sec: 500,
      })
      .await
      .unwrap();
    wake.notify_epoch(2);
    assert!(matches!(loop_fut.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(sched.owner_epoch(), 2);
    assert_eq!(target.fired.borrow().len(), 2);
    assert_eq!(target.fired.borrow()[1].0, 10_000);

    // Step 4: Graceful shutdown wakes sleeping loop and returns accumulated stats.
    wake.shutdown();
    let Poll::Ready(res) = loop_fut.as_mut().poll(&mut cx) else {
      panic!("expected run_until to exit after shutdown");
    };
    let total = res.expect("run_until ok");
    assert_eq!(total.polled, 2);
    assert_eq!(total.succeeded, 2);
  });
}

#[test]
fn rv8_03_next_wake_ms_ignores_ten_thousand_idle_tenants() {
  block_on(async {
    let kv = MemKvStore::new();
    // Seed 10,000 idle tenant rows under colocated TENANT table prefix without any cron jobs/runs.
    let mut batch = Vec::with_capacity(2048);
    let mut fence_li = Vec::new();
    for raw_id in 1..=10_000_u64 {
      let (mut key, _) =
        rel_table_range(true, &raw_id.to_be_bytes(), sys_table_id::TENANT).expect("tenant range");
      key.push(b'r');
      key.extend_from_slice(&raw_id.to_be_bytes());
      if fence_li.is_empty() {
        fence_li.push(kv.shard_fence(&key).expect("fence"));
      }
      batch.push(WriteItem {
        key,
        op: WriteOp::Put(vec![1]),
        cond: WriteCond::None,
      });
      if batch.len() >= 2048 {
        kv.write_batch(&fence_li, &batch, None)
          .await
          .expect("seed batch");
        batch.clear();
      }
    }
    if !batch.is_empty() {
      kv.write_batch(&fence_li, &batch, None)
        .await
        .expect("seed tail");
    }

    let store = KvCronStore::new(kv.clone());
    let active_fire = [
      (10_001_u64, 720_i64),
      (10_002, 680),
      (10_003, 750),
      (10_004, 710),
      (10_005, 700),
    ];
    let mut active_tenants = Vec::with_capacity(active_fire.len());
    for &(tid_raw, fire_sec) in &active_fire {
      let tid = TenantId::new(tid_raw).expect("tid");
      active_tenants.push(tid);
      store
        .upsert_job(CronJobMeta {
          job_id: JobId::new(tid_raw).expect("job"),
          tenant_id: tid,
          name: Box::from(format!("j-{tid_raw}")),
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
        .expect("upsert");
    }

    // Cold probe discovers active tenants once per epoch (never suppressed by prior upsert_job),
    // and subsequent steady-state next_wake_ms calls only probe O(5) active tenants.
    assert_eq!(
      store.next_wake_ms().await.expect("cold next_wake_ms"),
      Some(680_000)
    );
    assert_eq!(store.full_discovery_cnt(), 1);
    let scans_before = kv.scan_call_cnt();
    let wake_ms = store.next_wake_ms().await.expect("next_wake_ms");
    let scans_used = kv.scan_call_cnt() - scans_before;
    assert_eq!(wake_ms, Some(680_000));
    assert_eq!(store.full_discovery_cnt(), 1);
    assert!(
      scans_used <= 15,
      "next_wake_ms must only probe O(5) active tenants, used {scans_used} scans"
    );

    // Explicit tenant-scoped store also probes only configured active tenants in O(5).
    let scoped = KvCronStore::with_tenants(kv.clone(), active_tenants);
    let scans_scoped_before = kv.scan_call_cnt();
    assert_eq!(
      scoped.next_wake_ms().await.expect("scoped next_wake_ms"),
      Some(680_000)
    );
    let scans_scoped = kv.scan_call_cnt() - scans_scoped_before;
    assert!(
      scans_scoped <= 15,
      "scoped next_wake_ms must only probe O(5) active tenants, used {scans_scoped} scans"
    );

    // Cold handle on pre-seeded idle TENANT rows skips non-cron tables without opening cron txns per idle tenant.
    let cold_kv = MemKvStore::new();
    let mut cold_batch = Vec::with_capacity(200);
    let mut cold_fence = Vec::new();
    for raw_id in 1..=100_u64 {
      let (mut key, _) =
        rel_table_range(true, &raw_id.to_be_bytes(), sys_table_id::TENANT).expect("tenant range");
      key.push(b'r');
      key.extend_from_slice(&raw_id.to_be_bytes());
      if cold_fence.is_empty() {
        cold_fence.push(cold_kv.shard_fence(&key).expect("fence"));
      }
      cold_batch.push(WriteItem {
        key,
        op: WriteOp::Put(vec![1]),
        cond: WriteCond::None,
      });
    }
    cold_kv
      .write_batch(&cold_fence, &cold_batch, None)
      .await
      .expect("seed cold");
    let writer = KvCronStore::new(cold_kv.clone());
    let target_tid = TenantId::new(50).expect("t50");
    let j_prev = JobId::new(u64::MAX - 1).expect("prev job");
    let j_max = JobId::new(u64::MAX).expect("max job");
    for (jid, fire) in [(j_prev, 900_i64), (j_max, 950_i64)] {
      writer
        .upsert_job(CronJobMeta {
          job_id: jid,
          tenant_id: target_tid,
          name: Box::from(format!("edge-{}", jid.get())),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::DbCmd {
            db_name: Box::from("ops"),
            cmd: Box::from("SELECT 1"),
          },
          enabled: true,
          next_fire_sec: fire,
        })
        .await
        .expect("upsert");
      let claim = writer
        .claim_due(CronClaimReq {
          tenant_id: target_tid,
          job_id: jid,
          fire_sec: fire,
          next_fire_sec: fire + 60,
          now_ms: 1000,
          lease_ms: 10_000,
          owner_node: NodeId::new(1),
          owner_epoch: Epoch::new(1),
        })
        .await
        .expect("claim")
        .expect("claimed");
      writer
        .complete_run(&claim, fire, CronRunStatus::Succeeded, None)
        .await
        .expect("complete");
    }

    let cold_reader = KvCronStore::new(cold_kv.clone());
    assert_eq!(
      cold_reader.next_wake_ms().await.expect("cold wake"),
      Some(960_000)
    );
    let scans_warm_before = cold_kv.scan_call_cnt();
    assert_eq!(
      cold_reader.next_wake_ms().await.expect("warm wake"),
      Some(960_000)
    );
    assert!(cold_kv.scan_call_cnt() - scans_warm_before <= 4);

    // Typed list_run upper boundary isolates u64::MAX - 1 from u64::MAX without raw byte slices.
    let runs_prev = cold_reader
      .list_run(target_tid, j_prev, None, 8)
      .await
      .expect("runs prev");
    let runs_max = cold_reader
      .list_run(target_tid, j_max, None, 8)
      .await
      .expect("runs max");
    assert_eq!(runs_prev.len(), 1);
    assert_eq!(runs_prev[0].job_id, j_prev);
    assert_eq!(runs_prev[0].fire_sec, 900);
    assert_eq!(runs_max.len(), 1);
    assert_eq!(runs_max[0].job_id, j_max);
    assert_eq!(runs_max[0].fire_sec, 950);
  });
}

#[test]
fn rv8_03_hio_sync_wake_cancellation_epoch_and_zero_lost_wakeup() {
  block_on(async {
    let wake = CronWake::new();
    let tok = wake.abort_token().clone();
    assert!(!tok.is_aborted());

    // 1. Pre-notified schedule permit before first poll is never lost.
    wake.notify_schedule();
    wake.notified().await;

    // 2. Dropping a pending notified() future cleanly unlinks intrusive hio_sync wait nodes.
    let waker = Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    {
      let mut canceled = pin!(wake.notified());
      assert!(matches!(canceled.as_mut().poll(&mut cx), Poll::Pending));
    }

    // 3. Epoch update wakes a subsequent notified() future immediately.
    let mut waiter = pin!(wake.notified());
    assert!(matches!(waiter.as_mut().poll(&mut cx), Poll::Pending));
    wake.notify_epoch(9);
    assert!(matches!(waiter.as_mut().poll(&mut cx), Poll::Ready(())));

    // 4. Concurrent schedule + shutdown under run_until exits cleanly via AbortToken.
    let kv = MemKvStore::new();
    kv.set_epoch(9);
    let store = KvCronStore::new(kv.clone());
    let tenant = TenantId::new(88).unwrap();
    store
      .upsert_job(CronJobMeta {
        job_id: JobId::new(1).unwrap(),
        tenant_id: tenant,
        name: Box::from("wake-race"),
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

    let target = RecordingTarget::default();
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store,
      target.clone(),
      RecordingErrorSink::default(),
    );
    let mut loop_fut = pin!(sched.run_until(&wake, 8, || 120_000, |_| pending::<()>(),));
    assert!(matches!(loop_fut.as_mut().poll(&mut cx), Poll::Pending));
    // Re-synced epoch 9 via Watch + executed due job at 120s.
    assert_eq!(sched.owner_epoch(), 9);
    assert_eq!(target.fired.borrow().as_slice(), &[(1, 120, true)]);

    // Shutdown wakes sleeping loop immediately and trips AbortToken.
    wake.shutdown();
    assert!(tok.is_aborted());
    let Poll::Ready(res) = loop_fut.as_mut().poll(&mut cx) else {
      panic!("run_until must exit immediately upon shutdown AbortSource abort");
    };
    let stats = res.expect("run_until ok");
    assert_eq!(stats.polled, 1);
    assert_eq!(stats.succeeded, 1);
  });
}

#[test]
fn rv18_03_batch_claim_fenced_does_not_orphan_remaining_tasks() {
  struct ContendFirstTarget {
    store: KvCronStore<MemKvStore>,
    raw_kv: MemKvStore,
    tenant: TenantId,
    fired: Rc<RefCell<Vec<u64>>>,
  }

  impl CronTarget for ContendFirstTarget {
    async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
      if job.job_id.get() == 1 {
        // Simulate another epoch/node completing job 1 mid-flight so our complete_run hits ClaimFenced.
        let _ = self
          .store
          .complete_run(
            &CronClaim {
              tenant_id: self.tenant,
              job_id: job.job_id,
              fire_sec,
              owner_node: NodeId::new(2),
              owner_epoch: Epoch::new(self.raw_kv.epoch().get()),
              claim_gen: 1,
              attempt: 1,
            },
            200,
            CronRunStatus::Succeeded,
            None,
          )
          .await;
      } else {
        self.fired.borrow_mut().push(job.job_id.get());
      }
      Ok(())
    }
  }

  block_on(async {
    let kv = MemKvStore::new();
    kv.set_epoch(2);
    let store = KvCronStore::new(kv.clone());
    let tenant = TenantId::new(91).unwrap();
    for id in 1..=4_u64 {
      store
        .upsert_job(CronJobMeta {
          job_id: JobId::new(id).unwrap(),
          tenant_id: tenant,
          name: Box::from(format!("batch-job-{id}")),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::DbCmd {
            db_name: Box::from("ops"),
            cmd: Box::from("SELECT 1"),
          },
          enabled: true,
          next_fire_sec: 200,
        })
        .await
        .unwrap();
    }

    let fired = Rc::new(RefCell::new(Vec::new()));
    let target = ContendFirstTarget {
      store: store.clone(),
      raw_kv: kv.clone(),
      tenant,
      fired: Rc::clone(&fired),
    };
    let sched = ShardCronSched::new(
      2,
      NodeId::new(2),
      store.clone(),
      target,
      RecordingErrorSink::default(),
    )
    .with_max_concurrency(2);

    let stats = sched
      .tick(200, 10)
      .await
      .expect("batch continues past single ClaimFenced");
    assert_eq!(stats.polled, 4);
    assert_eq!(stats.succeeded, 3);
    assert_eq!(stats.failed, 0);

    let mut seen = fired.borrow().clone();
    seen.sort_unstable();
    assert_eq!(seen, vec![2, 3, 4]);

    // Zero claimed tasks left stranded in Running.
    for id in 1..=4_u64 {
      let runs = store
        .list_run(tenant, JobId::new(id).unwrap(), None, 5)
        .await
        .unwrap();
      assert_eq!(runs.len(), 1);
      assert_eq!(runs[0].status, CronRunStatus::Succeeded);
    }
  });
}

#[test]
fn rv18_03_hung_task_times_out_within_lease_without_stalling_batch() {
  struct HangOneTarget {
    completed: Rc<RefCell<Vec<u64>>>,
  }

  impl CronTarget for HangOneTarget {
    async fn execute(&self, job: &CronJobMeta, _fire_sec: i64) -> CronResult<()> {
      if job.job_id.get() == 1 {
        pending::<()>().await;
        Ok(())
      } else {
        self.completed.borrow_mut().push(job.job_id.get());
        Ok(())
      }
    }
  }

  block_on(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv.clone());
    let tenant = TenantId::new(92).unwrap();
    for id in 1..=2_u64 {
      store
        .upsert_job(CronJobMeta {
          job_id: JobId::new(id).unwrap(),
          tenant_id: tenant,
          name: Box::from(format!("hang-job-{id}")),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::DbCmd {
            db_name: Box::from("ops"),
            cmd: Box::from("SELECT 1"),
          },
          enabled: true,
          next_fire_sec: 300,
        })
        .await
        .unwrap();
    }

    let completed = Rc::new(RefCell::new(Vec::new()));
    let err_sink = RecordingErrorSink::default();
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store.clone(),
      HangOneTarget {
        completed: Rc::clone(&completed),
      },
      err_sink.clone(),
    )
    .with_lease_ms(50)
    .with_max_concurrency(2);

    let start = Instant::now();
    let stats = sched
      .tick_with_timeout(300, 8, hio_exec::sleep)
      .await
      .expect("timeout cancels hung task without stalling batch");
    let elapsed = start.elapsed();
    assert!(
      elapsed < Duration::from_millis(500),
      "expected timeout cancellation near lease_ms=50ms, elapsed={elapsed:?}"
    );
    assert_eq!(stats.polled, 2);
    assert_eq!(stats.succeeded, 1);
    assert_eq!(stats.failed, 1);
    assert_eq!(completed.borrow().as_slice(), &[2]);

    let hung_runs = store
      .list_run(tenant, JobId::new(1).unwrap(), None, 5)
      .await
      .unwrap();
    assert_eq!(hung_runs.len(), 1);
    assert_eq!(hung_runs[0].status, CronRunStatus::Failed);
    let ok_runs = store
      .list_run(tenant, JobId::new(2).unwrap(), None, 5)
      .await
      .unwrap();
    assert_eq!(ok_runs.len(), 1);
    assert_eq!(ok_runs[0].status, CronRunStatus::Succeeded);
    assert_eq!(err_sink.err_li.borrow().len(), 1);
    assert_eq!(
      err_sink.err_li.borrow()[0].err_code.as_ref(),
      "CRON_EXEC_TIMEOUT"
    );
  });
}

#[test]
fn rv18_03_cold_restart_avoids_rescan_and_key_locked_isolates_tenant() {
  #[derive(Clone)]
  struct TenantLockKvStore {
    inner: MemKvStore,
    locked_prefix: Rc<Vec<u8>>,
    lock_active: Rc<Cell<bool>>,
  }

  impl KvStore for TenantLockKvStore {
    type Txn = <MemKvStore as KvStore>::Txn;

    fn epoch(&self) -> Epoch {
      self.inner.epoch()
    }

    fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
      self.inner.shard_fence(key)
    }

    fn get(
      &self,
      key: &[u8],
      read_ts: Option<HlcTs>,
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
      self.inner.get(key, read_ts, deadline)
    }

    fn get_versioned(
      &self,
      key: &[u8],
      read_ts: Option<HlcTs>,
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<Option<VersionedVal>>> {
      self.inner.get_versioned(key, read_ts, deadline)
    }

    fn batch_get(
      &self,
      key_li: &[&[u8]],
      read_ts: Option<HlcTs>,
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
      self.inner.batch_get(key_li, read_ts, deadline)
    }

    async fn scan(
      &self,
      range: &KeyRange,
      read_ts: Option<HlcTs>,
      deadline: Option<DeadlineMs>,
    ) -> KvResult<Vec<KvPair>> {
      if self.lock_active.get() && range.start.starts_with(self.locked_prefix.as_slice()) {
        return Err(KvErr::KeyLocked);
      }
      self.inner.scan(range, read_ts, deadline).await
    }

    fn scan_into(
      &self,
      range: &KeyRange,
      read_ts: Option<HlcTs>,
      out: &mut KvBatch,
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<ScanStatus>> {
      self.inner.scan_into(range, read_ts, out, deadline)
    }

    fn write_batch(
      &self,
      fence_li: &[ShardFence],
      item_li: &[WriteItem],
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<HlcTs>> {
      self.inner.write_batch(fence_li, item_li, deadline)
    }

    fn delete_range(
      &self,
      fence_li: &[ShardFence],
      start: &[u8],
      end: &[u8],
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<u64>> {
      self.inner.delete_range(fence_li, start, end, deadline)
    }

    fn begin(&self, deadline: Option<DeadlineMs>) -> impl Future<Output = KvResult<Self::Txn>> {
      self.inner.begin(deadline)
    }
  }

  block_on(async {
    let kv = MemKvStore::new();
    kv.set_epoch(4);

    // Seed 1,000 idle tenants without cron state.
    let mut batch = Vec::with_capacity(1000);
    let mut fence_li = Vec::new();
    for raw_id in 100..=1_099_u64 {
      let (mut key, _) =
        rel_table_range(true, &raw_id.to_be_bytes(), sys_table_id::TENANT).expect("tenant range");
      key.push(b'r');
      key.extend_from_slice(&raw_id.to_be_bytes());
      if fence_li.is_empty() {
        fence_li.push(kv.shard_fence(&key).expect("fence"));
      }
      batch.push(WriteItem {
        key,
        op: WriteOp::Put(vec![1]),
        cond: WriteCond::None,
      });
    }
    kv.write_batch(&fence_li, &batch, None).await.unwrap();

    // Seed 2 active tenants via a setup store, then simulate cold node restart without upsert_job.
    let setup = KvCronStore::new(kv.clone());
    let t1 = TenantId::new(2_001).unwrap();
    let t2 = TenantId::new(2_002).unwrap();
    for (tid, jid) in [(t1, 1_u64), (t2, 2_u64)] {
      setup
        .upsert_job(CronJobMeta {
          job_id: JobId::new(jid).unwrap(),
          tenant_id: tid,
          name: Box::from(format!("active-{jid}")),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::DbCmd {
            db_name: Box::from("ops"),
            cmd: Box::from("SELECT 1"),
          },
          enabled: true,
          next_fire_sec: 100,
        })
        .await
        .unwrap();
      let _ = setup
        .claim_due(CronClaimReq {
          tenant_id: tid,
          job_id: JobId::new(jid).unwrap(),
          fire_sec: 100,
          next_fire_sec: 160,
          now_ms: 100_000,
          lease_ms: 1_000,
          owner_node: NodeId::new(1),
          owner_epoch: Epoch::new(4),
        })
        .await
        .unwrap()
        .unwrap();
    }

    let (t1_run_prefix, _) =
      rel_table_range(true, &t1.get().to_be_bytes(), sys_table_id::CRON_RUN).unwrap();
    let lock_active = Rc::new(Cell::new(false));
    let wrapped = TenantLockKvStore {
      inner: kv.clone(),
      locked_prefix: Rc::new(t1_run_prefix),
      lock_active: Rc::clone(&lock_active),
    };
    let restarted = KvCronStore::new(wrapped);
    assert_eq!(restarted.full_discovery_cnt(), 0);

    for _ in 0..10 {
      let _ = restarted.poll_due(200, 10).await.unwrap();
      let _ = restarted.poll_expired_run(90_000, 10).await.unwrap();
    }
    assert_eq!(
      restarted.full_discovery_cnt(),
      1,
      "cold restart without local writes must discover colocated tenants only once"
    );

    // Tenant 1 hits KeyLocked during lease recovery; tenant 2's expired lease must still recover.
    lock_active.set(true);
    let recovered = restarted.poll_expired_run(105_000, 10).await.unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].tenant_id, t2);
    assert_eq!(recovered[0].job_id, JobId::new(2).unwrap());
  });
}

#[test]
fn rv28_02_cold_upsert_before_discovery_preserves_existing_tenants() {
  block_on(async {
    let kv = MemKvStore::new();
    kv.set_epoch(7);

    // Pre-persist tenant A's due job and an expired Running lease before node restart.
    let setup = KvCronStore::new(kv.clone());
    let tenant_a = TenantId::new(3_001).unwrap();
    let tenant_b = TenantId::new(3_002).unwrap();
    let job_a_due = JobId::new(11).unwrap();
    let job_a_expired = JobId::new(12).unwrap();
    let job_b_due = JobId::new(21).unwrap();

    setup
      .upsert_job(CronJobMeta {
        job_id: job_a_due,
        tenant_id: tenant_a,
        name: Box::from("tenant-a-due"),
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
    setup
      .upsert_job(CronJobMeta {
        job_id: job_a_expired,
        tenant_id: tenant_a,
        name: Box::from("tenant-a-expired"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
          db_name: Box::from("ops"),
          cmd: Box::from("SELECT 2"),
        },
        enabled: true,
        next_fire_sec: 100,
      })
      .await
      .unwrap();
    let _ = setup
      .claim_due(CronClaimReq {
        tenant_id: tenant_a,
        job_id: job_a_expired,
        fire_sec: 100,
        next_fire_sec: 200,
        now_ms: 100_000,
        lease_ms: 1_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(7),
      })
      .await
      .unwrap()
      .unwrap();

    // Fresh undiscovered handle after restart receives tenant B's upsert_job before any probe.
    let restarted = KvCronStore::new(kv);
    assert_eq!(restarted.full_discovery_cnt(), 0);
    restarted
      .upsert_job(CronJobMeta {
        job_id: job_b_due,
        tenant_id: tenant_b,
        name: Box::from("tenant-b-due"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
          db_name: Box::from("ops"),
          cmd: Box::from("SELECT 3"),
        },
        enabled: true,
        next_fire_sec: 130,
      })
      .await
      .unwrap();

    // First next_wake_ms + poll_due execute cold discovery exactly once and return both A and B.
    assert_eq!(restarted.next_wake_ms().await.unwrap(), Some(101_000));
    assert_eq!(restarted.full_discovery_cnt(), 1);
    let due = restarted.poll_due(150, 10).await.unwrap();
    assert_eq!(restarted.full_discovery_cnt(), 1);
    let due_pairs: Vec<(TenantId, JobId)> =
      due.iter().map(|j| (j.tenant_id, j.job_id)).collect();
    assert_eq!(
      due_pairs,
      vec![(tenant_a, job_a_due), (tenant_b, job_b_due)]
    );

    let expired = restarted.poll_expired_run(105_000, 10).await.unwrap();
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].tenant_id, tenant_a);
    assert_eq!(expired[0].job_id, job_a_expired);
    assert_eq!(restarted.full_discovery_cnt(), 1);

    // 10 consecutive wake + due polls perform zero additional full discoveries.
    for _ in 0..10 {
      assert_eq!(restarted.next_wake_ms().await.unwrap(), Some(101_000));
      let polled = restarted.poll_due(150, 10).await.unwrap();
      let pairs: Vec<(TenantId, JobId)> =
        polled.iter().map(|j| (j.tenant_id, j.job_id)).collect();
      assert_eq!(pairs, vec![(tenant_a, job_a_due), (tenant_b, job_b_due)]);
    }
    assert_eq!(restarted.full_discovery_cnt(), 1);
  });
}
