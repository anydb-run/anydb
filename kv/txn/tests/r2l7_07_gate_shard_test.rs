//! Regression tests for R2L7_07 (per-store KeyGateMgr isolation) and SY1_27 (real shard locks).

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  env,
  error::Error,
  fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_kv_txn::{LsmKvStore, PessAcquireCtx, PessLockClock, PessLockMgr, PessTryAcquire};
use anydb_mock_kv::MockWallClock;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::{PlatDriver, buf::io_align, spawn_local};
use hio_cache::RegionCfg;
use hio_exec::yield_now;
use hlc_clock::HlcClock;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Default)]
struct WalPauseState {
  arm_wal_pause: bool,
  wal_paused: bool,
  entered_waker: Option<Waker>,
  release_waker: Option<Waker>,
}

#[derive(Clone)]
struct PauseWalObj {
  inner: MemObjStore,
  ctrl: Rc<RefCell<WalPauseState>>,
}

impl PauseWalObj {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      ctrl: Rc::new(RefCell::new(WalPauseState::default())),
    }
  }

  fn arm_wal_pause(&self) {
    let mut st = self.ctrl.borrow_mut();
    st.arm_wal_pause = true;
    st.wal_paused = false;
    st.entered_waker = None;
    st.release_waker = None;
  }

  async fn wait_wal_paused(&self) {
    struct WaitEntered(Rc<RefCell<WalPauseState>>);
    impl Future for WaitEntered {
      type Output = ();
      fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut st = self.0.borrow_mut();
        if st.wal_paused {
          Poll::Ready(())
        } else {
          st.entered_waker = Some(cx.waker().clone());
          Poll::Pending
        }
      }
    }
    WaitEntered(Rc::clone(&self.ctrl)).await;
  }

  fn release_wal_pause(&self) {
    let wk = {
      let mut st = self.ctrl.borrow_mut();
      st.wal_paused = false;
      st.release_waker.take()
    };
    if let Some(w) = wk {
      w.wake();
    }
  }
}

impl ObjStreamStore for PauseWalObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

impl ObjStore for PauseWalObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().contains("/wal/") {
      let should_pause = {
        let mut st = self.ctrl.borrow_mut();
        if st.arm_wal_pause {
          st.arm_wal_pause = false;
          st.wal_paused = true;
          true
        } else {
          false
        }
      };
      if should_pause {
        let entered = self.ctrl.borrow_mut().entered_waker.take();
        if let Some(w) = entered {
          w.wake();
        }
        struct WaitRelease(Rc<RefCell<WalPauseState>>);
        impl Future for WaitRelease {
          type Output = ();
          fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            let mut st = self.0.borrow_mut();
            if !st.wal_paused {
              Poll::Ready(())
            } else {
              st.release_waker = Some(cx.waker().clone());
              Poll::Pending
            }
          }
        }
        WaitRelease(Rc::clone(&self.ctrl)).await;
      }
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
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

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

thread_local! {
  static R2L7_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_dir(tag: &str) -> PathBuf {
  let seq = R2L7_SEQ.with(|c| {
    let next = c.get() + 1;
    c.set(next);
    next
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-r2l707-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

async fn open_store_with_shards<O: ObjStore + ObjStreamStore + Clone + 'static>(
  dir: &Path,
  shard_ids: &[u64],
  obj: O,
  base_ms: u64,
) -> TestResult<LsmKvStore<O, MockWallClock, PlatDriver>> {
  let driver = hio::try_current_driver().ok_or("missing active hio driver")?;
  let mut shards = Vec::with_capacity(shard_ids.len());
  for &sid in shard_ids {
    let cache_dir = dir.join(format!("cache-s{sid}"));
    let disk = open_region_cache(
      Rc::clone(&driver),
      RegionCfg::new(&cache_dir, 2, 4 * io_align() as u64),
    )
    .await?;
    let cache = HybridCache::new(512 * 1024, disk);
    let eng = LsmEngine::open_with_cache(LsmCfg::mvcc(sid, Epoch(1)), obj.clone(), cache).await?;
    shards.push(eng);
  }
  let clock = HlcClock::new(MockWallClock::new(base_ms), 5_000)?;
  Ok(LsmKvStore::new(clock, shards, 1)?)
}

#[hio::test]
async fn same_thread_two_stores_shard1_concurrent_writes_do_not_block_or_pollute() -> TestResult {
  let dir_a = next_dir("shard1-a");
  let dir_b = next_dir("shard1-b");
  let obj_a = PauseWalObj::new();
  let obj_b = MemObjStore::new();
  let store_a = open_store_with_shards(&dir_a, &[1], obj_a.clone(), 10_000).await?;
  let store_b = open_store_with_shards(&dir_b, &[1], obj_b, 10_000).await?;

  let shared_key = b"hot-shared-key";
  let fence_a = store_a.shard_fence(shared_key)?;
  let fence_b = store_b.shard_fence(shared_key)?;
  assert_eq!(fence_a.shard, ShardId(1));
  assert_eq!(fence_b.shard, ShardId(1));

  // Store A commits `shared_key` and pauses inside SyncWal while holding its own KeyGateMgr lock.
  obj_a.arm_wal_pause();
  let a_done = Rc::new(Cell::new(false));
  let a_done_flag = Rc::clone(&a_done);
  let store_a_task = store_a.clone();
  let task_a = spawn_local(async move {
    let mut txn_a = store_a_task.begin(None).await?;
    txn_a.put(shared_key.to_vec(), b"value-from-a".to_vec())?;
    let res = txn_a.commit(&[fence_a], None).await;
    a_done_flag.set(true);
    res
  });
  obj_a.wait_wal_paused().await;
  assert!(!a_done.get());

  // Store B on the same thread and same `shard_id = 1` must commit the exact same key immediately
  // without waiting for Store A's gate or WAL completion.
  let mut txn_b = store_b.begin(None).await?;
  txn_b.put(shared_key.to_vec(), b"value-from-b".to_vec())?;
  let _ = txn_b.commit(&[fence_b], None).await?;
  assert!(
    !a_done.get(),
    "store_b commit must not require store_a release"
  );

  // Release Store A and verify zero state pollution between both stores.
  obj_a.release_wal_pause();
  let _ = task_a.await??;
  yield_now().await;
  assert!(a_done.get());

  assert_eq!(
    store_a.get(shared_key, None, None).await?,
    Some(b"value-from-a".to_vec())
  );
  assert_eq!(
    store_b.get(shared_key, None, None).await?,
    Some(b"value-from-b".to_vec())
  );

  drop(store_a);
  drop(store_b);
  let _ = fs::remove_dir_all(&dir_a);
  let _ = fs::remove_dir_all(&dir_b);
  Ok(())
}

#[hio::test]
async fn real_shard_reserve_isolates_identical_keys_across_nonzero_shards() -> TestResult {
  let lock_clk = Rc::new(Cell::new(5_000_u64));
  let lock_mgr = PessLockMgr::with_clock(PessLockClock::Custom(Rc::clone(&lock_clk)));
  let shared_key = b"cross-shard-identical-key".to_vec();

  // Reserving `(ShardId(1), shared_key)` must not collide with `(ShardId(2), shared_key)` or `ShardId(0)`.
  lock_mgr.try_reserve_exclusive_sharded(101, &[(ShardId(1), shared_key.clone())], &shared_key)?;
  lock_mgr.try_reserve_exclusive_sharded(102, &[(ShardId(2), shared_key.clone())], &shared_key)?;
  lock_mgr.try_reserve_exclusive_sharded(103, &[(ShardId(0), shared_key.clone())], &shared_key)?;
  assert_eq!(lock_mgr.active_lock_cnt(), 3);

  // Conflicting reservation on the same `(ShardId(1), shared_key)` is rejected.
  assert_eq!(
    lock_mgr.try_reserve_exclusive_sharded(104, &[(ShardId(1), shared_key.clone())], &shared_key,),
    Err(KvErr::KeyLocked)
  );

  // Releasing ShardId(1) keeps ShardId(2) and ShardId(0) locked.
  lock_mgr.release_txn_shard(ShardId(1), 101);
  assert_eq!(lock_mgr.active_lock_cnt(), 2);
  assert_eq!(
    lock_mgr.try_reserve_exclusive_sharded(105, &[(ShardId(2), shared_key.clone())], &shared_key,),
    Err(KvErr::KeyLocked)
  );

  // TTL lock on real non-zero shard purges when clock advances.
  lock_mgr.release_txn_shard(ShardId(2), 102);
  lock_mgr.release_txn_shard(ShardId(0), 103);
  assert_eq!(lock_mgr.active_lock_cnt(), 0);

  let ttl_ctx = PessAcquireCtx {
    shard: ShardId(7),
    epoch: None,
    txn_id: 201,
    key: &shared_key,
    primary: &shared_key,
    mode: LockMode::Exclusive,
    wait: LockWaitPolicy::NoWait,
    lease_ttl_ms: Some(40),
  };
  if !matches!(
    lock_mgr.try_acquire_key(&ttl_ctx, None, None),
    PessTryAcquire::Granted(None)
  ) {
    return Err("expected Granted for non-zero shard TTL lock".into());
  }
  lock_clk.set(5_050);
  lock_mgr.try_reserve_exclusive_sharded(202, &[(ShardId(7), shared_key.clone())], &shared_key)?;
  assert_eq!(lock_mgr.active_lock_cnt(), 1);
  Ok(())
}

#[hio::test]
async fn multi_nonzero_shard_store_locks_and_commits_without_shard0_domain() -> TestResult {
  let dir = next_dir("multi-nonzero");
  let obj = MemObjStore::new();
  let store = open_store_with_shards(&dir, &[1, 2, 3], obj, 20_000).await?;

  let mut key_s1 = Vec::new();
  let mut key_s2 = Vec::new();
  let mut fence_s1 = None;
  let mut fence_s2 = None;
  for idx in 0..500_u32 {
    let k = format!("nz-key-{idx:04}").into_bytes();
    let f = store.shard_fence(&k)?;
    if f.shard == ShardId(1) && key_s1.is_empty() {
      key_s1 = k;
      fence_s1 = Some(f);
    } else if f.shard == ShardId(2) && key_s2.is_empty() {
      key_s2 = k;
      fence_s2 = Some(f);
    }
    if fence_s1.is_some() && fence_s2.is_some() {
      break;
    }
  }
  let (Some(f1), Some(f2)) = (fence_s1, fence_s2) else {
    return Err("failed to discover keys for shards 1 and 2".into());
  };

  let mut txn = store.begin(None).await?;
  txn
    .lock_keys(
      &[key_s1.as_slice(), key_s2.as_slice()],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await?;
  assert_eq!(store.active_lock_cnt(), 2);
  txn.put(key_s1.clone(), b"v1".to_vec())?;
  txn.put(key_s2.clone(), b"v2".to_vec())?;
  let _ = txn.commit(&[f1, f2], None).await?;
  assert_eq!(store.active_lock_cnt(), 0);
  assert_eq!(store.get(&key_s1, None, None).await?, Some(b"v1".to_vec()));
  assert_eq!(store.get(&key_s2, None, None).await?, Some(b"v2".to_vec()));

  drop(store);
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}
