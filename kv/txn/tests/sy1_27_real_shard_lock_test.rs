//! Regression tests for SY1_27 real per-key shard ID routing in pessimistic locking and delete_range.

use core::cell::Cell;
use std::{
  env,
  error::Error,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_kv_txn::LsmKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, ShardFence};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio::{PlatDriver, buf::io_align, spawn_local};
use hio_cache::RegionCfg;
use hio_exec::yield_now;
use hlc_clock::{HlcClock, WallClock};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Clone)]
struct SharedWallClock(Rc<Cell<u64>>);

impl WallClock for SharedWallClock {
  fn now_ms(&self) -> u64 {
    self.0.get()
  }
}

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_dir(tag: &str) -> PathBuf {
  let seq = DIR_SEQ.with(|c| {
    let next = c.get() + 1;
    c.set(next);
    next
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-sy127-txn-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

async fn open_multi_shard_store(
  tag: &str,
  shard_cnt: usize,
  now_ms: Rc<Cell<u64>>,
) -> TestResult<(
  PathBuf,
  LsmKvStore<MemObjStore, SharedWallClock, PlatDriver>,
)> {
  let dir = next_dir(tag);
  let driver = hio::try_current_driver().ok_or("missing active hio driver")?;
  let obj = MemObjStore::new();
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64)).await?;
  let cache = HybridCache::new(512 * 1024, disk);
  let mut shards = Vec::with_capacity(shard_cnt);
  for sid in 0..shard_cnt {
    let cfg = LsmCfg::mvcc(sid as u64, Epoch::new(1));
    shards.push(LsmEngine::open_with_cache(cfg, obj.clone(), cache.clone()).await?);
  }
  let clock = HlcClock::new(SharedWallClock(now_ms), 5_000)?;
  let store = LsmKvStore::new(clock, shards, 1)?;
  Ok((dir, store))
}

fn find_key_for_shard(
  store: &LsmKvStore<MemObjStore, SharedWallClock, PlatDriver>,
  want_zero: bool,
) -> TestResult<(Vec<u8>, ShardFence)> {
  for idx in 0..10_000_u32 {
    let key = format!("k_{idx:05}").into_bytes();
    let fence = store.shard_fence(&key)?;
    if (fence.shard == ShardId(0)) == want_zero {
      return Ok((key, fence));
    }
  }
  Err("failed to find key matching target shard predicate".into())
}

#[hio::test]
async fn real_shard_pess_lock_routes_locks_waiters_and_delete_range_by_key_shard() -> TestResult {
  let now_ms = Rc::new(Cell::new(1_000));
  let (dir, store) = open_multi_shard_store("lock-route", 4, Rc::clone(&now_ms)).await?;
  let (_key_s0, fence_s0) = find_key_for_shard(&store, true)?;
  let (key_non0, fence_non0) = find_key_for_shard(&store, false)?;
  assert_eq!(fence_s0.shard, ShardId(0));
  assert_ne!(fence_non0.shard, ShardId(0));

  let mut txn_a = store.begin(None).await?;
  let keys_non0 = [key_non0.as_slice()];
  txn_a
    .lock_keys(
      &keys_non0,
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await?;

  assert!(store.lock_primary(&key_non0).is_some());
  assert_eq!(store.active_lock_cnt(), 1);

  let mut range_end = key_non0.clone();
  range_end.push(0xff);
  let del_err = store
    .delete_range(&[fence_non0], &key_non0, &range_end, None)
    .await
    .err()
    .ok_or("delete_range must reject key locked on real shard")?;
  assert_eq!(del_err, KvErr::KeyLocked);

  let store_waiter = store.clone();
  let key_waiter = key_non0.clone();
  let now_waiter = Rc::clone(&now_ms);
  let waiter_done = Rc::new(Cell::new(false));
  let waiter_done_flag = Rc::clone(&waiter_done);
  let waiter_task = spawn_local(async move {
    let mut txn_b = store_waiter.begin(None).await?;
    let keys_waiter = [key_waiter.as_slice()];
    txn_b
      .lock_keys(
        &keys_waiter,
        LockMode::Exclusive,
        LockWaitPolicy::Block,
        Some(DeadlineMs(now_waiter.get() + 5_000)),
      )
      .await?;
    waiter_done_flag.set(true);
    txn_b.rollback().await
  });

  yield_now().await;
  assert_eq!(store.waiter_cnt_on(&key_non0), 1);
  assert!(!waiter_done.get());

  txn_a.unlock_keys(&keys_non0).await?;
  txn_a.rollback().await?;
  waiter_task.await??;

  assert!(waiter_done.get());
  assert_eq!(store.waiter_cnt_on(&key_non0), 0);
  assert_eq!(store.active_lock_cnt(), 0);

  drop(store);
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[hio::test]
async fn real_shard_cross_shard_commit_and_drop_cleanup_release_all_shards() -> TestResult {
  let now_ms = Rc::new(Cell::new(2_000));
  let (dir, store) = open_multi_shard_store("cross-drop", 4, Rc::clone(&now_ms)).await?;
  let (key_s0, fence_s0) = find_key_for_shard(&store, true)?;
  let (key_non0, fence_non0) = find_key_for_shard(&store, false)?;

  {
    let mut txn_drop = store.begin(None).await?;
    let keys_both = [key_s0.as_slice(), key_non0.as_slice()];
    txn_drop
      .lock_keys(
        &keys_both,
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None,
      )
      .await?;
    assert!(store.lock_primary(&key_s0).is_some());
    assert!(store.lock_primary(&key_non0).is_some());
    assert_eq!(store.active_lock_cnt(), 2);
  }

  assert_eq!(store.active_lock_cnt(), 0);
  assert!(store.lock_primary(&key_s0).is_none());
  assert!(store.lock_primary(&key_non0).is_none());

  let mut txn_commit = store.begin(None).await?;
  let keys_commit = [key_s0.as_slice(), key_non0.as_slice()];
  txn_commit
    .lock_keys(
      &keys_commit,
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await?;
  txn_commit.put(key_s0.clone(), b"v0".to_vec())?;
  txn_commit.put(key_non0.clone(), b"v1".to_vec())?;
  let _ = txn_commit.commit(&[fence_s0, fence_non0], None).await?;

  assert_eq!(store.active_lock_cnt(), 0);
  assert_eq!(store.get(&key_s0, None, None).await?, Some(b"v0".to_vec()));
  assert_eq!(
    store.get(&key_non0, None, None).await?,
    Some(b"v1".to_vec())
  );

  drop(store);
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}
