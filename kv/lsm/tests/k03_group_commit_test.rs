use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{
  collections::BTreeMap,
  env, fs,
  io::Error as StdIoError,
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::{MIN_BLOCK_SIZE, WalOp};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;
use hio::{spawn_local, time::sleep};
use hio_cache::RegionCfg;

#[derive(Default)]
struct CountingState {
  wal_puts: usize,
  sst_puts: usize,
  delay_ms: u64,
  pause_next_wal: bool,
  pause_next_sst: bool,
  fail_wal_suffix: Option<String>,
  max_frozen: usize,
  max_queued_wal_bytes: usize,
}

#[derive(Clone)]
struct CountingObjStore {
  inner: MemObjStore,
  state: Rc<RefCell<CountingState>>,
}

impl CountingObjStore {
  fn new(delay_ms: u64) -> Self {
    Self {
      inner: MemObjStore::new(),
      state: Rc::new(RefCell::new(CountingState {
        delay_ms,
        ..CountingState::default()
      })),
    }
  }

  fn wal_puts(&self) -> usize {
    self.state.borrow().wal_puts
  }

  fn reset_wal_puts(&self) {
    self.state.borrow_mut().wal_puts = 0;
  }

  fn pause_next_wal(&self) {
    self.state.borrow_mut().pause_next_wal = true;
  }

  fn record_window(&self, frozen: usize, queued: usize) {
    let mut st = self.state.borrow_mut();
    st.max_frozen = st.max_frozen.max(frozen);
    st.max_queued_wal_bytes = st.max_queued_wal_bytes.max(queued);
  }
}

struct SuspendForever;

impl Future for SuspendForever {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    Poll::Pending
  }
}

impl ObjStore for CountingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let (is_wal, is_sst, delay_ms, pause, fail_wal) = {
      let mut st = self.state.borrow_mut();
      let is_wal = key.as_str().contains("/wal/");
      let is_sst = key.as_str().contains("/sst/");
      let mut pause = is_wal && st.pause_next_wal;
      if pause {
        st.pause_next_wal = false;
      }
      if is_sst && st.pause_next_sst {
        st.pause_next_sst = false;
        pause = true;
      }
      let fail_wal = is_wal
        && st
          .fail_wal_suffix
          .as_ref()
          .is_some_and(|sfx| key.as_str().ends_with(sfx));
      if is_wal {
        st.wal_puts += 1;
      }
      if is_sst {
        st.sst_puts += 1;
      }
      (is_wal, is_sst, st.delay_ms, pause, fail_wal)
    };
    if fail_wal {
      return Err(ObjErr::Io(Box::new(StdIoError::other(
        "injected wal put failure",
      ))));
    }
    if pause {
      SuspendForever.await;
    }
    if (is_wal || is_sst) && delay_ms > 0 {
      sleep(Duration::from_millis(delay_ms)).await;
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

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
}

async fn open_with_cfg(
  tag: &str,
  mut cfg: LsmCfg,
  obj: CountingObjStore,
) -> (PathBuf, LsmEngine<CountingObjStore, hio::PlatDriver>) {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-k03-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 16 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  let engine = LsmEngine::open_paginated(cfg, obj, cache).await.unwrap();
  (dir, engine)
}

#[hio::test]
async fn k03_100_sync_writes_coalesce_into_single_wal_put() {
  let obj = CountingObjStore::new(0);
  let mut cfg = LsmCfg::new(1, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  cfg.wal_group_max_bytes = 64 * 1024;
  cfg.wal_group_max_records = 128;
  let (dir1, e1) = open_with_cfg("grp1", cfg, obj.clone()).await;

  let mut handles = Vec::with_capacity(100);
  for i in 0..100_u32 {
    let eng = e1.clone();
    handles.push(spawn_local(async move {
      eng
        .put(
          format!("k:{i:03}").into_bytes(),
          format!("v:{i:03}").into_bytes(),
        )
        .await
        .unwrap()
    }));
  }
  let mut seqs = Vec::with_capacity(100);
  for h in handles {
    seqs.push(h.await.unwrap());
  }
  seqs.sort_unstable();
  let expected: Vec<u64> = (1..=100).collect();
  assert_eq!(seqs, expected);
  assert_eq!(obj.wal_puts(), 1);
  assert_eq!(e1.durable_wal_seq(), 100);

  let (dir2, e2) = open_with_cfg("grp2", LsmCfg::new(1, Epoch(2)), obj).await;
  for i in 0..100_u32 {
    assert_eq!(
      e2.get(format!("k:{i:03}").as_bytes()).await.unwrap(),
      Some(format!("v:{i:03}").into_bytes())
    );
  }
  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}

#[hio::test]
async fn k03_byte_and_time_batch_cutting() {
  let obj = CountingObjStore::new(0);
  let mut cfg = LsmCfg::new(2, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  cfg.wal_group_max_bytes = 200;
  cfg.wal_group_max_records = 100;
  let (dir1, e1) = open_with_cfg("cut1", cfg, obj.clone()).await;

  let mut handles = Vec::new();
  for i in 0..10_u32 {
    let eng = e1.clone();
    handles.push(spawn_local(async move {
      eng
        .put(format!("b:{i:02}").into_bytes(), vec![b'x'; 80])
        .await
        .unwrap()
    }));
  }
  for h in handles {
    let _ = h.await.unwrap();
  }
  assert!(obj.wal_puts() >= 5, "expected byte cap to split batches");

  // Time window flushes a single small write promptly without waiting for byte cap.
  let obj2 = CountingObjStore::new(0);
  let mut cfg2 = LsmCfg::new(3, Epoch(1));
  cfg2.durability = DurabilityMode::SyncWal;
  cfg2.wal_group_max_bytes = 64 * 1024;
  cfg2.wal_group_flush_interval_ms = 15;
  let (dir2, e2) = open_with_cfg("cut2", cfg2, obj2.clone()).await;
  let start = Instant::now();
  assert_eq!(e2.put(b"single".to_vec(), b"ok".to_vec()).await.unwrap(), 1);
  assert!(start.elapsed() >= Duration::from_millis(10));
  assert_eq!(obj2.wal_puts(), 1);

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}

#[hio::test]
async fn k03_mixed_async_and_sync_writes_match_on_reopen() {
  let obj = CountingObjStore::new(1);
  let (dir1, e1) = open_with_cfg("mix1", LsmCfg::new(4, Epoch(1)), obj.clone()).await;

  let mut handles = Vec::new();
  for i in 0..40_u32 {
    let eng = e1.clone();
    let mode = if i % 2 == 0 {
      DurabilityMode::AsyncBatch
    } else {
      DurabilityMode::SyncWal
    };
    handles.push(spawn_local(async move {
      let key = format!("hot:{}", i % 5).into_bytes();
      let val = format!("val:{i:03}").into_bytes();
      eng
        .write_batch(vec![WalOp::put(key, val)], Some(mode))
        .await
        .unwrap()
    }));
  }
  for h in handles {
    let _ = h.await.unwrap();
  }
  let _ = e1.flush_wal().await.unwrap();

  let mut online = BTreeMap::new();
  for k in 0..5_u32 {
    let key = format!("hot:{k}");
    online.insert(key.clone(), e1.get(key.as_bytes()).await.unwrap());
  }

  let (dir2, e2) = open_with_cfg("mix2", LsmCfg::new(4, Epoch(2)), obj).await;
  for (key, expected) in online {
    assert_eq!(e2.get(key.as_bytes()).await.unwrap(), expected);
  }
  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}

#[hio::test]
async fn k03_slow_disk_backpressure_bounds_frozen_layers_and_wal_queue() {
  let obj = CountingObjStore::new(3);
  let mut cfg = LsmCfg::new(5, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.memtable_max_byte = 128;
  cfg.max_imm_layers = 2;
  cfg.wal_pending_max_bytes = 1024;
  let (dir1, e1) = open_with_cfg("bp1", cfg, obj.clone()).await;

  let mut handles = Vec::new();
  for i in 0..24_u32 {
    let eng = e1.clone();
    let st = obj.clone();
    handles.push(spawn_local(async move {
      eng
        .put(format!("bp:{i:03}").into_bytes(), vec![b'z'; 160])
        .await
        .unwrap();
      let win = eng.async_loss_window();
      st.record_window(win.frozen_layers, win.queued_wal_bytes);
    }));
  }
  for h in handles {
    h.await.unwrap();
  }
  e1.close().await.unwrap();

  let (max_frozen, max_queued) = {
    let st = obj.state.borrow();
    (st.max_frozen, st.max_queued_wal_bytes)
  };
  assert!(
    max_frozen <= 2,
    "frozen layers exceeded budget: {max_frozen}"
  );
  assert!(
    max_queued <= 1024,
    "queued wal bytes exceeded budget: {max_queued}"
  );

  let (dir2, e2) = open_with_cfg("bp2", LsmCfg::new(5, Epoch(2)), obj).await;
  for i in 0..24_u32 {
    assert_eq!(
      e2.get(format!("bp:{i:03}").as_bytes()).await.unwrap(),
      Some(vec![b'z'; 160])
    );
  }
  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}

#[hio::test]
async fn k03_async_loss_window_observability_and_graceful_close() {
  let obj = CountingObjStore::new(0);
  let (dir1, e1) = open_with_cfg("win1", LsmCfg::new(6, Epoch(1)), obj.clone()).await;

  let w0 = e1.async_loss_window();
  assert_eq!(w0.unpersisted_records, 0);
  assert_eq!(w0.unpersisted_bytes, 0);
  assert!(!w0.closed);

  e1.put(b"k1".to_vec(), b"v1".to_vec()).await.unwrap();
  e1.put(b"k2".to_vec(), b"v2".to_vec()).await.unwrap();
  let w1 = e1.async_loss_window();
  assert_eq!(w1.unpersisted_records, 2);
  assert!(w1.unpersisted_bytes > 0);
  assert_eq!(w1.acked_seq, 2);
  assert_eq!(w1.durable_seq, 0);

  e1.close().await.unwrap();
  let w2 = e1.async_loss_window();
  assert!(w2.closed);
  assert_eq!(w2.unpersisted_records, 0);
  assert_eq!(w2.unpersisted_bytes, 0);
  assert_eq!(w2.frozen_layers, 0);
  assert_eq!(w2.durable_seq, 2);

  assert_eq!(
    e1.put(b"k3".to_vec(), b"v3".to_vec()).await,
    Err(LsmErr::Closed)
  );
  let (dir2, e2) = open_with_cfg("win2", LsmCfg::new(6, Epoch(2)), obj).await;
  assert_eq!(e2.get(b"k1").await.unwrap(), Some(b"v1".to_vec()));
  assert_eq!(e2.get(b"k2").await.unwrap(), Some(b"v2".to_vec()));
  assert_eq!(e2.get(b"k3").await.unwrap(), None);

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}

#[hio::test]
async fn k03_leader_cancel_hands_off_to_remaining_waiters() {
  let obj = CountingObjStore::new(0);
  let mut cfg = LsmCfg::new(7, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  let (dir1, e1) = open_with_cfg("handoff1", cfg, obj.clone()).await;

  let follower_done = Rc::new(Cell::new(false));
  let eng_f = e1.clone();
  let fd = Rc::clone(&follower_done);
  let follower = spawn_local(async move {
    let seq = eng_f
      .put(b"follower".to_vec(), b"ok".to_vec())
      .await
      .unwrap();
    fd.set(true);
    seq
  });

  // Leader pauses inside Fault/SuspendForever on WAL put, then is dropped/cancelled.
  obj.pause_next_wal();
  {
    let leader_fut = e1.put(b"leader".to_vec(), b"cancel".to_vec());
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut pinned = pin!(leader_fut);
    assert!(pinned.as_mut().poll(&mut cx).is_pending());
    assert!(pinned.as_mut().poll(&mut cx).is_pending());
  }
  obj.reset_wal_puts();

  let fseq = follower.await.unwrap();
  assert!(follower_done.get());
  assert_eq!(fseq, 1);
  assert_eq!(e1.get(b"leader").await.unwrap(), None);
  assert_eq!(e1.get(b"follower").await.unwrap(), Some(b"ok".to_vec()));

  let _ = fs::remove_dir_all(dir1);
}

#[hio::test]
async fn sf11_split_wal_partial_persist_preserves_seq_and_blocks_ghost_writes() {
  let obj = CountingObjStore::new(0);
  let mut cfg = LsmCfg::new(8, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.wal_group_max_bytes = 64 * 1024;
  let (dir1, e1) = open_with_cfg("sf11_a", cfg, obj.clone()).await;

  assert_eq!(e1.put(b"pre".to_vec(), b"v1".to_vec()).await.unwrap(), 1);

  // Pause flush at SST write so `in_flight_flush.flushed_seq == 1` (`split_at = Some(1)`).
  obj.state.borrow_mut().pause_next_sst = true;
  {
    let flush_fut = e1.flush();
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut pinned = pin!(flush_fut);
    assert!(pinned.as_mut().poll(&mut cx).is_pending());
    assert!(pinned.as_mut().poll(&mut cx).is_pending());
  }

  // Allow seg1 (`wal/.../1`, pending async write) to persist, fail seg2 (`wal/.../2`, sync batch).
  obj.state.borrow_mut().fail_wal_suffix = Some(format!("{:020}", 2));
  let h1 = {
    let eng = e1.clone();
    spawn_local(async move {
      eng
        .write_batch(
          vec![WalOp::put(b"ghost1".to_vec(), b"bad1".to_vec())],
          Some(DurabilityMode::SyncWal),
        )
        .await
    })
  };
  let h2 = {
    let eng = e1.clone();
    spawn_local(async move {
      eng
        .write_batch(
          vec![WalOp::put(b"ghost2".to_vec(), b"bad2".to_vec())],
          Some(DurabilityMode::SyncWal),
        )
        .await
    })
  };

  assert!(h1.await.unwrap().is_err());
  assert!(h2.await.unwrap().is_err());
  assert_eq!(e1.durable_wal_seq(), 1);
  assert_eq!(e1.next_seq(), 2);
  assert_eq!(e1.get(b"pre").await.unwrap(), Some(b"v1".to_vec()));
  assert_eq!(e1.get(b"ghost1").await.unwrap(), None);
  assert_eq!(e1.get(b"ghost2").await.unwrap(), None);

  // Clear fault and verify fresh write takes seq 2 cleanly and flush + reopen match state.
  obj.state.borrow_mut().fail_wal_suffix = None;
  let clean_seq = e1
    .write_batch(
      vec![WalOp::put(b"clean".to_vec(), b"ok".to_vec())],
      Some(DurabilityMode::SyncWal),
    )
    .await
    .unwrap();
  assert_eq!(clean_seq, 2);
  assert_eq!(e1.next_seq(), 3);
  e1.flush().await.unwrap().unwrap();

  let (dir2, e2) = open_with_cfg("sf11_b", LsmCfg::new(8, Epoch(2)), obj).await;
  assert_eq!(e2.get(b"pre").await.unwrap(), Some(b"v1".to_vec()));
  assert_eq!(e2.get(b"clean").await.unwrap(), Some(b"ok".to_vec()));
  assert_eq!(e2.get(b"ghost1").await.unwrap(), None);
  assert_eq!(e2.get(b"ghost2").await.unwrap(), None);
  assert_eq!(e2.next_seq(), 3);

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}
