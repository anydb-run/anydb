//! Regression tests for LR2_41 (K5): WAL segment cache hygiene on close and reopen.

use core::{
  cell::{Cell, RefCell},
  error::Error,
  future::Future,
};
use std::rc::Rc;

use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, SharedWalSegCache};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, spawn_local, yield_now};
use hio_sync::Notify;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Engine = LsmEngine<GateGetObjStore, PlatDriver, MockHybridCache>;

#[derive(Clone)]
struct GateGetObjStore {
  inner: MemObjStore,
  gate_key: Rc<RefCell<Option<String>>>,
  entered: Rc<Cell<bool>>,
  get_calls: Rc<Cell<u64>>,
  release: Rc<Notify>,
}

impl GateGetObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      gate_key: Rc::new(RefCell::new(None)),
      entered: Rc::new(Cell::new(false)),
      get_calls: Rc::new(Cell::new(0)),
      release: Rc::new(Notify::new()),
    }
  }

  fn arm_get_gate(&self, key: String) {
    self.entered.set(false);
    *self.gate_key.borrow_mut() = Some(key);
  }

  fn take_gate(&self, key: &ObjKey) -> bool {
    let mut gate = self.gate_key.borrow_mut();
    if gate.as_deref() == Some(key.as_str()) {
      *gate = None;
      true
    } else {
      false
    }
  }
}

impl ObjStreamStore for GateGetObjStore {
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

impl ObjStore for GateGetObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_calls.set(self.get_calls.get() + 1);
    let data = self.inner.get(key).await?;
    if self.take_gate(key) {
      self.entered.set(true);
      self.release.notified().await;
    }
    Ok(data)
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

async fn open_engine(
  shard_id: u64,
  epoch: u64,
  obj: GateGetObjStore,
  wal_cache: SharedWalSegCache,
) -> TestResult<Engine> {
  let mut cfg = LsmCfg::new(shard_id, Epoch(epoch));
  cfg.durability = DurabilityMode::SyncWal;
  cfg.wal_seg_cache = Some(wal_cache);
  let cache = MockHybridCache::new(MockCacheCfg::default());
  Ok(LsmEngine::open_with_cache(cfg, obj, cache).await?)
}

#[hio::test]
async fn in_flight_wal_read_does_not_repopulate_after_mark_closed() -> TestResult {
  let obj = GateGetObjStore::new();
  let shared = SharedWalSegCache::new(64 * 1024);
  let e1 = open_engine(1, 1, obj.clone(), shared.clone()).await?;

  for seq in 1_u64..=5 {
    e1.write_batch(
      vec![WalOp::put(
        format!("k:{seq}").into_bytes(),
        vec![u8::try_from(seq)?; 64],
      )],
      Some(DurabilityMode::SyncWal),
    )
    .await?;
  }

  let meta = e1.list_wal_window_meta().await?;
  let (_, seg5_key) = meta
    .sealed_seg_li
    .iter()
    .find(|(seq, _)| *seq == 5)
    .cloned()
    .ok_or("missing sealed wal segment 5")?;

  obj.arm_get_gate(seg5_key.as_str().to_owned());
  let e_read = e1.clone();
  let key_read = seg5_key.clone();
  let read_task = spawn_local(async move { e_read.read_wal_segment(5, &key_read).await });
  while !obj.entered.get() {
    yield_now().await;
  }

  e1.mark_closed();
  obj.release.notify_one();

  let read_res = read_task
    .await
    .map_err(|err| format!("wal read task failed: {err}"))??;
  assert!(read_res.is_some());
  assert_eq!(shared.stats().cached_segs, 0);
  assert_eq!(shared.stats().indexed_segs, 0);
  Ok(())
}

#[hio::test]
async fn in_flight_wal_read_does_not_repopulate_after_close() -> TestResult {
  let obj = GateGetObjStore::new();
  let shared = SharedWalSegCache::new(64 * 1024);
  let e1 = open_engine(2, 1, obj.clone(), shared.clone()).await?;

  let seq = e1
    .write_batch(
      vec![WalOp::put(b"k:1".to_vec(), vec![7_u8; 64])],
      Some(DurabilityMode::SyncWal),
    )
    .await?;
  let meta = e1.list_wal_window_meta().await?;
  let (_, seg_key) = meta
    .sealed_seg_li
    .iter()
    .find(|(first_seq, _)| *first_seq == seq)
    .cloned()
    .ok_or("missing sealed wal segment")?;

  obj.arm_get_gate(seg_key.as_str().to_owned());
  let e_read = e1.clone();
  let key_read = seg_key.clone();
  let read_task = spawn_local(async move { e_read.read_wal_segment(seq, &key_read).await });
  while !obj.entered.get() {
    yield_now().await;
  }

  e1.close().await?;
  obj.release.notify_one();

  let read_res = read_task
    .await
    .map_err(|err| format!("wal read task failed: {err}"))??;
  assert!(read_res.is_some());
  assert_eq!(shared.stats().cached_segs, 0);
  assert_eq!(shared.stats().indexed_segs, 0);
  Ok(())
}

#[hio::test]
async fn open_with_shared_wal_cache_evicts_only_reopened_shard() -> TestResult {
  let obj = GateGetObjStore::new();
  let shared = SharedWalSegCache::new(64 * 1024);
  let e1_old = open_engine(1, 1, obj.clone(), shared.clone()).await?;
  let e2 = open_engine(2, 1, obj.clone(), shared.clone()).await?;

  let seq1 = e1_old
    .write_batch(vec![WalOp::put(b"k1".to_vec(), vec![1_u8; 64])], None)
    .await?;
  let seq2 = e2
    .write_batch(vec![WalOp::put(b"k2".to_vec(), vec![2_u8; 64])], None)
    .await?;
  let key1 = e1_old
    .list_wal_window_meta()
    .await?
    .sealed_seg_li
    .iter()
    .find(|(s, _)| *s == seq1)
    .map(|(_, k)| k.clone())
    .ok_or("missing shard 1 wal segment")?;
  let key2 = e2
    .list_wal_window_meta()
    .await?
    .sealed_seg_li
    .iter()
    .find(|(s, _)| *s == seq2)
    .map(|(_, k)| k.clone())
    .ok_or("missing shard 2 wal segment")?;

  assert!(e1_old.read_wal_segment(seq1, &key1).await?.is_some());
  assert!(e2.read_wal_segment(seq2, &key2).await?.is_some());
  assert_eq!(shared.stats().cached_segs, 2);
  assert_eq!(shared.stats().indexed_segs, 2);
  drop(e1_old);

  // Reopening shard 1 evicts only shard 1 entries while shard 2 stays cached in `shared`.
  let e1_new = open_engine(1, 2, obj.clone(), shared.clone()).await?;
  assert_eq!(shared.stats().cached_segs, 1);
  assert_eq!(shared.stats().indexed_segs, 1);
  assert_eq!(shared.stats().index_del_cnt, 1);

  let gets_before = obj.get_calls.get();
  assert!(e2.read_wal_segment(seq2, &key2).await?.is_some());
  assert_eq!(obj.get_calls.get(), gets_before);
  assert!(e1_new.read_wal_segment(seq1, &key1).await?.is_some());
  assert_eq!(obj.get_calls.get(), gets_before + 1);

  e1_new.close().await?;
  e2.close().await?;
  Ok(())
}
