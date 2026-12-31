use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_kv_txn::LsmKvStore;
use anydb_mock_kv::MockWallClock;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{
  KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_obj::{
  DeleteCond, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec,
  StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::{PlatDriver, PlatPlatform, buf::io_align, spawn_local, time::sleep};
use hio_cache::RegionCfg;
use hio_exec::{Executor, try_now_ms, yield_now};
use hio_trait::{Clock, DriverCfg, IoDriver, IoResult, Platform};
use hlc_clock::HlcClock;

struct YieldOnce(bool);

impl Future for YieldOnce {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if this.0 {
      Poll::Ready(())
    } else {
      this.0 = true;
      cx.waker().wake_by_ref();
      Poll::Pending
    }
  }
}

#[derive(Clone)]
struct YieldObjStore {
  inner: MemObjStore,
}

impl YieldObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
    }
  }
}

impl ObjStreamStore for YieldObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    YieldOnce(false).await;
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    YieldOnce(false).await;
    self.inner.get_stream(req, on_chunk).await
  }
}

impl ObjStore for YieldObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    YieldOnce(false).await;
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    YieldOnce(false).await;
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(
    &self,
    req: &anydb_spi_obj::ListPageReq,
  ) -> ObjResult<anydb_spi_obj::ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

struct PollCounter<F> {
  fut: F,
  count: Rc<Cell<usize>>,
}

impl<F: Future> Future for PollCounter<F> {
  type Output = F::Output;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: PollCounter does not move out of fut except pinning in place.
    let this = unsafe { self.get_unchecked_mut() };
    this.count.set(this.count.get() + 1);
    // SAFETY: `fut` is structurally pinned inside `PollCounter` and never moved.
    let inner = unsafe { Pin::new_unchecked(&mut this.fut) };
    inner.poll(cx)
  }
}

async fn make_yield_store(
  tag: &str,
  shard_cnt: u64,
) -> (
  PathBuf,
  LsmKvStore<YieldObjStore, MockWallClock, hio::PlatDriver>,
) {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-t02-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);

  let obj = YieldObjStore::new();
  let mut shard_li = Vec::with_capacity(shard_cnt as usize);
  let driver = hio::try_current_driver().expect("active hio driver");
  for sid in 0..shard_cnt {
    let cache_dir = dir.join(format!("cache-{sid}"));
    let disk = open_region_cache(
      driver.clone(),
      RegionCfg::new(&cache_dir, 2, 4 * io_align() as u64),
    )
    .await
    .unwrap();
    let cache = HybridCache::new(512 * 1024, disk);
    let lsm = LsmEngine::open(LsmCfg::mvcc(sid, Epoch(1)), obj.clone(), cache)
      .await
      .unwrap();
    shard_li.push(lsm);
  }
  let clock = HlcClock::new(MockWallClock::new(10_000), 500).unwrap();
  (dir, LsmKvStore::new(clock, shard_li, 1).unwrap())
}

/// Waits until every key has exactly one queued lock waiter (bounded poll).
async fn wait_for_waiter<
  O: ObjStore + ObjStreamStore,
  C: hlc_clock::WallClock,
  D: hio_trait::FsExtDriver,
>(
  store: &LsmKvStore<O, C, D>,
  keys: &[&[u8]],
) {
  for round in 0..200_usize {
    if keys.iter().all(|k| store.waiter_cnt_on(k) == 1) {
      return;
    }
    if round < 8 {
      // First rounds only yield so a warm scheduler can register waiters immediately.
      yield_now().await;
    } else {
      sleep(Duration::from_millis(1)).await;
    }
  }
  for k in keys {
    assert_eq!(store.waiter_cnt_on(k), 1);
  }
}

#[hio::test]
async fn t02_100_concurrent_if_absent_exactly_one_succeeds() {
  for (tag, shards) in [("single", 1_u64), ("multi", 4_u64)] {
    let (dir, store) = make_yield_store(tag, shards).await;
    let ok_cnt = Rc::new(Cell::new(0_usize));
    let fail_cnt = Rc::new(Cell::new(0_usize));
    let winner = Rc::new(RefCell::new(None::<Vec<u8>>));
    let mut handles = Vec::with_capacity(100);

    for i in 0..100_u32 {
      let s = store.clone();
      let ok = Rc::clone(&ok_cnt);
      let fail = Rc::clone(&fail_cnt);
      let win = Rc::clone(&winner);
      handles.push(spawn_local(async move {
        let val = format!("winner:{i:03}").into_bytes();
        let item = WriteItem {
          key: b"unique_key".to_vec(),
          op: WriteOp::Put(val.clone()),
          cond: WriteCond::IfAbsent,
        };
        let fence = s.shard_fence(b"unique_key").unwrap();
        match s.write_batch(&[fence], &[item], None).await {
          Ok(_) => {
            ok.set(ok.get() + 1);
            *win.borrow_mut() = Some(val);
          }
          Err(KvErr::KeyLocked | KvErr::AlreadyExists | KvErr::Conflict) => {
            fail.set(fail.get() + 1);
          }
          Err(other) => panic!("unexpected error: {other:?}"),
        }
      }));
    }
    for h in handles {
      h.await.unwrap();
    }
    assert_eq!(ok_cnt.get(), 1);
    assert_eq!(fail_cnt.get(), 99);
    assert_eq!(
      store.get(b"unique_key", None, None).await.unwrap(),
      *winner.borrow()
    );
    assert_eq!(store.active_lock_cnt(), 0);
    assert_eq!(store.active_waiter_cnt(), 0);

    // Also verify 100 concurrent pessimistic Block + IfAbsent transactions.
    let ok2 = Rc::new(Cell::new(0_usize));
    let fail2 = Rc::new(Cell::new(0_usize));
    let mut handles2 = Vec::with_capacity(100);
    for i in 0..100_u32 {
      let s = store.clone();
      let ok = Rc::clone(&ok2);
      let fail = Rc::clone(&fail2);
      handles2.push(spawn_local(async move {
        let mut tx = s.begin(None).await.unwrap();
        tx.lock_keys(
          &[b"pess_key"],
          LockMode::Exclusive,
          LockWaitPolicy::Block,
          None,
        )
        .await
        .unwrap();
        tx.put_cond(
          b"pess_key".to_vec(),
          format!("p:{i:03}").into_bytes(),
          WriteCond::IfAbsent,
        )
        .unwrap();
        let fence = s.shard_fence(b"pess_key").unwrap();
        match tx.commit(&[fence], None).await {
          Ok(_) => ok.set(ok.get() + 1),
          Err(KvErr::AlreadyExists | KvErr::Conflict) => fail.set(fail.get() + 1),
          Err(other) => panic!("unexpected pessimistic error: {other:?}"),
        }
      }));
    }
    for h in handles2 {
      h.await.unwrap();
    }
    assert_eq!(ok2.get(), 1);
    assert_eq!(fail2.get(), 99);
    assert_eq!(store.active_lock_cnt(), 0);
    assert_eq!(store.active_waiter_cnt(), 0);
    let _ = fs::remove_dir_all(dir);
  }
}

#[hio::test]
async fn t02_unlock_zero_unrelated_wakeups() {
  let (dir, store) = make_yield_store("wakeup", 2).await;
  let mut holder_u = store.begin(None).await.unwrap();
  let mut holder_t = store.begin(None).await.unwrap();
  holder_u
    .lock_keys(
      &[b"unrelated"],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .unwrap();
  holder_t
    .lock_keys(
      &[b"target"],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .unwrap();

  let polls_unrelated = Rc::new(Cell::new(0_usize));
  let polls_target = Rc::new(Cell::new(0_usize));

  let s_u = store.clone();
  let pu = Rc::clone(&polls_unrelated);
  let wait_u = spawn_local(async move {
    let mut tx = s_u.begin(None).await.unwrap();
    let fut = PollCounter {
      fut: tx.lock_keys(
        &[b"unrelated"],
        LockMode::Exclusive,
        LockWaitPolicy::Block,
        None,
      ),
      count: pu,
    };
    fut.await.unwrap();
  });

  let s_t = store.clone();
  let pt = Rc::clone(&polls_target);
  let wait_t = spawn_local(async move {
    let mut tx = s_t.begin(None).await.unwrap();
    let fut = PollCounter {
      fut: tx.lock_keys(
        &[b"target"],
        LockMode::Exclusive,
        LockWaitPolicy::Block,
        None,
      ),
      count: pt,
    };
    fut.await.unwrap();
  });

  // Let both waiters register once.
  sleep(Duration::from_millis(5)).await;
  assert_eq!(polls_unrelated.get(), 1);
  assert_eq!(polls_target.get(), 1);

  // Unlock and relock target repeatedly; unrelated waiter must never be woken.
  for _ in 0..3 {
    holder_t.unlock_keys(&[b"target"]).await.unwrap();
    sleep(Duration::from_millis(2)).await;
    holder_t
      .lock_keys(
        &[b"target"],
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None,
      )
      .await
      .unwrap();
  }
  wait_t.await.unwrap();
  assert_eq!(polls_unrelated.get(), 1);

  holder_u.rollback().await.unwrap();
  holder_t.rollback().await.unwrap();
  wait_u.await.unwrap();
  assert_eq!(store.active_lock_cnt(), 0);
  assert_eq!(store.active_waiter_cnt(), 0);
  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn t02_bidirectional_and_three_way_deadlock_aborts_only_one() {
  let (dir, store) = make_yield_store("deadlock", 2).await;

  // 2-way deadlock: tx1 holds A waits B; tx2 holds B requests A -> only tx2 aborts.
  let mut tx1 = store.begin(None).await.unwrap();
  let mut tx2 = store.begin(None).await.unwrap();
  tx1
    .lock_keys(&[b"A"], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
    .await
    .unwrap();
  tx2
    .lock_keys(&[b"B"], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
    .await
    .unwrap();

  let f_a = store.shard_fence(b"A").unwrap();
  let f_b = store.shard_fence(b"B").unwrap();
  let tx1_wait = spawn_local(async move {
    tx1
      .lock_keys(&[b"B"], LockMode::Exclusive, LockWaitPolicy::Block, None)
      .await
      .unwrap();
    tx1.put(b"A".to_vec(), b"1".to_vec()).unwrap();
    tx1.put(b"B".to_vec(), b"1".to_vec()).unwrap();
    tx1.commit(&[f_a, f_b], None).await.unwrap();
  });
  wait_for_waiter(&store, &[b"B"]).await;

  let err = tx2
    .lock_keys(&[b"A"], LockMode::Exclusive, LockWaitPolicy::Block, None)
    .await
    .unwrap_err();
  assert_eq!(err, KvErr::Conflict);
  tx2.rollback().await.unwrap();
  tx1_wait.await.unwrap();

  // 3-way deadlock: t1 holds X waits Y, t2 holds Y waits Z, t3 holds Z requests X.
  let mut t1 = store.begin(None).await.unwrap();
  let mut t2 = store.begin(None).await.unwrap();
  let mut t3 = store.begin(None).await.unwrap();
  t1.lock_keys(&[b"X"], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
    .await
    .unwrap();
  t2.lock_keys(&[b"Y"], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
    .await
    .unwrap();
  t3.lock_keys(&[b"Z"], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
    .await
    .unwrap();

  let f_x = store.shard_fence(b"X").unwrap();
  let f_y = store.shard_fence(b"Y").unwrap();
  let f_z = store.shard_fence(b"Z").unwrap();
  let h1 = spawn_local(async move {
    t1.lock_keys(&[b"Y"], LockMode::Exclusive, LockWaitPolicy::Block, None)
      .await
      .unwrap();
    t1.commit(&[f_x, f_y], None).await.unwrap();
  });
  let h2 = spawn_local(async move {
    t2.lock_keys(&[b"Z"], LockMode::Exclusive, LockWaitPolicy::Block, None)
      .await
      .unwrap();
    t2.commit(&[f_y, f_z], None).await.unwrap();
  });
  wait_for_waiter(&store, &[b"Y", b"Z"]).await;
  assert_eq!(
    t3.lock_keys(&[b"X"], LockMode::Exclusive, LockWaitPolicy::Block, None)
      .await,
    Err(KvErr::Conflict)
  );
  t3.rollback().await.unwrap();
  h2.await.unwrap();
  h1.await.unwrap();

  // Shared -> Exclusive upgrade deadlock: only second upgrader aborts.
  let mut u1 = store.begin(None).await.unwrap();
  let mut u2 = store.begin(None).await.unwrap();
  u1.lock_keys(&[b"S"], LockMode::Shared, LockWaitPolicy::NoWait, None)
    .await
    .unwrap();
  u2.lock_keys(&[b"S"], LockMode::Shared, LockWaitPolicy::NoWait, None)
    .await
    .unwrap();
  let f_s = store.shard_fence(b"S").unwrap();
  let hu1 = spawn_local(async move {
    u1.lock_keys(&[b"S"], LockMode::Exclusive, LockWaitPolicy::Block, None)
      .await
      .unwrap();
    u1.commit(&[f_s], None).await.unwrap();
  });
  wait_for_waiter(&store, &[b"S"]).await;
  assert_eq!(
    u2.lock_keys(&[b"S"], LockMode::Exclusive, LockWaitPolicy::Block, None)
      .await,
    Err(KvErr::Conflict)
  );
  u2.rollback().await.unwrap();
  hu1.await.unwrap();

  assert_eq!(store.active_lock_cnt(), 0);
  assert_eq!(store.active_waiter_cnt(), 0);
  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn t02_timeout_and_cancel_leave_zero_residue() {
  let (dir, store) = make_yield_store("timeout", 2).await;
  let mut holder = store.begin(None).await.unwrap();
  holder
    .lock_keys(
      &[b"busy_k"],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .unwrap();

  let deadline = DeadlineMs::new(try_now_ms().unwrap_or(0).saturating_add(20));
  let mut handles = Vec::with_capacity(10);
  for _ in 0..10 {
    let s = store.clone();
    handles.push(spawn_local(async move {
      let mut tx = s.begin(None).await.unwrap();
      let res = tx
        .lock_keys(
          &[b"busy_k"],
          LockMode::Exclusive,
          LockWaitPolicy::Block,
          Some(deadline),
        )
        .await;
      assert_eq!(res, Err(KvErr::LockTimeout));
    }));
  }
  for h in handles {
    h.await.unwrap();
  }
  assert_eq!(store.active_waiter_cnt(), 0);
  assert_eq!(store.waiter_cnt_on(b"busy_k"), 0);

  // Batch lock cancelled mid-wait rolls back earlier acquired key `a_free`.
  let mut tx_cancel = store.begin(None).await.unwrap();
  {
    let fut = tx_cancel.lock_keys(
      &[b"busy_k", b"a_free"],
      LockMode::Exclusive,
      LockWaitPolicy::Block,
      None,
    );
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut pinned = pin!(fut);
    assert!(pinned.as_mut().poll(&mut cx).is_pending());
    assert_eq!(store.lock_primary(b"a_free"), Some(b"a_free".to_vec()));
    assert_eq!(store.waiter_cnt_on(b"busy_k"), 1);
  }
  // Future dropped -> auto-dequeue + rollback of `a_free`.
  assert_eq!(store.active_waiter_cnt(), 0);
  assert_eq!(store.lock_primary(b"a_free"), None);

  holder.rollback().await.unwrap();
  assert_eq!(store.active_lock_cnt(), 0);
  let _ = fs::remove_dir_all(dir);
}

struct SimClockPlatDriver {
  plat: Rc<PlatDriver>,
  now_ns: Cell<u64>,
}

impl SimClockPlatDriver {
  fn new(plat: Rc<PlatDriver>, start_ms: u64) -> Self {
    Self {
      plat,
      now_ns: Cell::new(start_ms.saturating_mul(1_000_000)),
    }
  }
}

impl Clock for SimClockPlatDriver {
  fn now_ns(&self) -> u64 {
    self.now_ns.get()
  }
}

impl IoDriver for SimClockPlatDriver {
  type Wake = <PlatDriver as IoDriver>::Wake;

  fn local_wake(&self) -> Self::Wake {
    self.plat.local_wake()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.plat.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    if let Some(dur) = timeout {
      let step_ns = u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX).max(1);
      self.now_ns.set(self.now_ns.get().saturating_add(step_ns));
      self.plat.submit_wait(Some(Duration::ZERO))
    } else {
      self.plat.submit_wait(timeout)
    }
  }

  fn reclaim_idle(&self) {
    self.plat.reclaim_idle();
  }
}

#[test]
fn t02_if39_controllable_clock_exact_deadline_boundary() {
  let (plat, _wake) = <PlatPlatform as Platform>::new_driver(&DriverCfg::new()).unwrap();
  let sim = Rc::new(SimClockPlatDriver::new(Rc::clone(&plat), 100));
  let exec = Executor::with_driver_clock(Rc::clone(&sim));
  exec.block_on(Box::pin(async move {
    assert_eq!(try_now_ms(), Ok(100));

    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let dir = env::temp_dir().join(format!("anydb-t02-simclk-{}-{nonce}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    let _ = fs::create_dir_all(&dir);

    let obj = YieldObjStore::new();
    let disk = open_region_cache(
      Rc::clone(&plat),
      RegionCfg::new(dir.join("cache-0"), 2, 4 * io_align() as u64),
    )
    .await
    .unwrap();
    let cache = HybridCache::new(512 * 1024, disk);
    let lsm = LsmEngine::open(LsmCfg::mvcc(0, Epoch(1)), obj, cache)
      .await
      .unwrap();
    let hlc = HlcClock::new(MockWallClock::new(10_000), 500).unwrap();
    let store = LsmKvStore::new(hlc, vec![lsm], 1).unwrap();

    let mut holder = store.begin(None).await.unwrap();
    holder
      .lock_keys(
        &[b"k_sim"],
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None,
      )
      .await
      .unwrap();

    // Start 100ms + budget 20ms => deadline 120ms.
    let deadline = DeadlineMs::new(try_now_ms().unwrap().saturating_add(20));
    assert_eq!(deadline, DeadlineMs::new(120));

    let s1 = store.clone();
    let ok_wait = spawn_local(async move {
      let mut waiter = s1.begin(None).await.unwrap();
      let res = waiter
        .lock_keys(
          &[b"k_sim"],
          LockMode::Exclusive,
          LockWaitPolicy::Block,
          Some(deadline),
        )
        .await;
      waiter.rollback().await.unwrap();
      res
    });

    // Advance 15ms -> 115ms: waiter stays pending.
    yield_now().await;
    sleep(Duration::from_millis(15)).await;
    assert_eq!(try_now_ms(), Ok(115));
    assert_eq!(store.waiter_cnt_on(b"k_sim"), 1);

    // Advance to 119ms and unlock -> waiter succeeds before 120ms deadline.
    sleep(Duration::from_millis(4)).await;
    assert_eq!(try_now_ms(), Ok(119));
    holder.rollback().await.unwrap();
    assert_eq!(ok_wait.await.unwrap(), Ok(()));

    // Start at 119ms with 20ms budget => deadline 139ms; without unlocking => LockTimeout at 139ms.
    let mut holder2 = store.begin(None).await.unwrap();
    holder2
      .lock_keys(
        &[b"k_sim2"],
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None,
      )
      .await
      .unwrap();
    let deadline2 = DeadlineMs::new(try_now_ms().unwrap().saturating_add(20));
    let mut waiter2 = store.begin(None).await.unwrap();
    assert_eq!(
      waiter2
        .lock_keys(
          &[b"k_sim2"],
          LockMode::Exclusive,
          LockWaitPolicy::Block,
          Some(deadline2),
        )
        .await,
      Err(KvErr::LockTimeout)
    );
    assert!(try_now_ms().unwrap() >= 139);
    assert_eq!(store.active_waiter_cnt(), 0);
    waiter2.rollback().await.unwrap();
    holder2.rollback().await.unwrap();
    assert_eq!(store.active_lock_cnt(), 0);
    let _ = fs::remove_dir_all(dir);
  }));
}
