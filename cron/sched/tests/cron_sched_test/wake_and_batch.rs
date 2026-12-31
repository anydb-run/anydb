use std::{
  cell::{Cell, RefCell},
  future::{pending, poll_fn},
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::Duration,
};

use anydb_cron_sched::{CronWake, KvCronStore, ShardCronSched};
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_cron::{
  CronAction, CronClaimReq, CronEngineKind, CronJobMeta, CronResult, CronRunStatus, CronStore,
  CronTarget,
};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DeadlineMs, Epoch, JobId, NodeId, TenantId};
use anydb_store::rel_table_range;
use hlc_clock::HlcTs;

use super::common::{RecordingErrorSink, RecordingTarget, block_on, box_fut};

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
  block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant = TenantId::new(77).unwrap();
    for id in 1..=8_u64 {
      store
        .upsert_job(CronJobMeta {
          job_id: JobId::new(id).unwrap(),
          tenant_id: tenant,
          username: Box::from(""),
          name: Box::from(format!("conc-{id}")),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::EngineCmd {
            engine: CronEngineKind::Pg,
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
  }));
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
  block_on(box_fut(async {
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
          username: Box::from(""),
          name: Box::from(format!("future-{idx}")),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::EngineCmd {
            engine: CronEngineKind::Pg,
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
    // 2 cold discovery + 1 due + 2 lease probes for running and unretired orphan.
    assert!(
      scan_cnt.get() <= 5,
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
    let mut cx = Context::from_waker(dummy_waker);
    assert!(matches!(loop_fut.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(sleep_durs.borrow().len(), 1);
    assert!(sleep_durs.borrow()[0] >= Duration::from_secs(9_000));
    assert!(target.fired.borrow().is_empty());

    // Step 2: Insert an earlier job at t = 450s (<= now 500s) and wake immediately.
    store
      .upsert_job(CronJobMeta {
        job_id: JobId::new(9_999).unwrap(),
        tenant_id: tenant,
        username: Box::from(""),
        name: Box::from("early"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::EngineCmd {
          engine: CronEngineKind::Pg,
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
        username: Box::from(""),
        name: Box::from("failover-job"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::EngineCmd {
          engine: CronEngineKind::Pg,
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
    let poll = loop_fut.as_mut().poll(&mut cx);
    assert!(
      matches!(poll, Poll::Ready(_)),
      "expected run_until to exit after shutdown"
    );
    if let Poll::Ready(res) = poll {
      let total = res.expect("run_until ok");
      assert_eq!(total.polled, 2);
      assert_eq!(total.succeeded, 2);
    }
  }));
}

#[test]
fn rv8_03_next_wake_ms_ignores_ten_thousand_idle_tenants() {
  block_on(box_fut(async {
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
          username: Box::from(""),
          name: Box::from(format!("j-{tid_raw}")),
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
          username: Box::from(""),
          name: Box::from(format!("edge-{}", jid.get())),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::EngineCmd {
            engine: CronEngineKind::Pg,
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
  }));
}

#[test]
fn rv8_03_hio_sync_wake_cancellation_epoch_and_zero_lost_wakeup() {
  block_on(box_fut(async {
    let wake = CronWake::new();
    let tok = wake.abort_token().clone();
    assert!(!tok.is_aborted());

    // 1. Pre-notified schedule permit before first poll is never lost.
    wake.notify_schedule();
    wake.notified().await;

    // 2. Dropping a pending notified() future cleanly unlinks intrusive hio_sync wait nodes.
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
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
        username: Box::from(""),
        name: Box::from("wake-race"),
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
    let poll = loop_fut.as_mut().poll(&mut cx);
    assert!(
      matches!(poll, Poll::Ready(_)),
      "run_until must exit immediately upon shutdown AbortSource abort"
    );
    if let Poll::Ready(res) = poll {
      let stats = res.expect("run_until ok");
      assert_eq!(stats.polled, 1);
      assert_eq!(stats.succeeded, 1);
    }
  }));
}
