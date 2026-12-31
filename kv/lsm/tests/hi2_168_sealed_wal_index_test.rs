//! Regression tests for HI2_168 sealed WAL index seeding and wal_write_gen consistency.

use core::{cell::Cell, future::Future};
use std::{
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::MIN_BLOCK_SIZE;
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, buf::io_align, spawn_local, yield_now};
use hio_cache::RegionCfg;
use hio_sync::Notify;

async fn open_lsm(
  tag: &str,
  shard_id: u64,
  epoch: u64,
  obj: GateListObjStore,
) -> (PathBuf, LsmEngine<GateListObjStore, PlatDriver>) {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-lsm-hi2-168-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk);
  let mut cfg = LsmCfg::new(shard_id, Epoch(epoch));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.durability = DurabilityMode::SyncWal;
  let lsm = LsmEngine::open(cfg, obj, cache).await.unwrap();
  (dir, lsm)
}

#[derive(Clone)]
struct GateListObjStore {
  inner: MemObjStore,
  gate_remaining: Rc<Cell<usize>>,
  entered: Rc<Cell<usize>>,
  release: Rc<Notify>,
  list_cnt: Rc<Cell<usize>>,
}

impl GateListObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      gate_remaining: Rc::new(Cell::new(0)),
      entered: Rc::new(Cell::new(0)),
      release: Rc::new(Notify::new()),
      list_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStreamStore for GateListObjStore {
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

impl ObjStore for GateListObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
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
    self.list_cnt.set(self.list_cnt.get().saturating_add(1));
    let page = self.inner.list_page(req).await?;
    let remaining = self.gate_remaining.get();
    if remaining > 0 {
      self.gate_remaining.set(remaining - 1);
      self.entered.set(self.entered.get().saturating_add(1));
      self.release.notified().await;
    }
    Ok(page)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[hio::test]
async fn hi2_168_initial_seed_rescans_after_concurrent_wal_upload() {
  let obj = GateListObjStore::new();
  let (dir, e) = open_lsm("rescan", 21, 1, obj.clone()).await;
  let e = Rc::new(e);
  obj.gate_remaining.set(1);
  let e_list = Rc::clone(&e);
  let listing = spawn_local(async move { e_list.list_wal_window_meta().await });
  while obj.entered.get() == 0 {
    yield_now().await;
  }

  // Mutate the WAL while the seeding scan is paused after capturing a stale page.
  e.put(b"k:0001".to_vec(), b"v:0001".to_vec()).await.unwrap();
  obj.release.notify_one();

  let meta = listing.await.unwrap().unwrap();
  assert_eq!(meta.sealed_seg_li.len(), 1);
  assert!(obj.list_cnt.get() >= 2);
  let list_after = obj.list_cnt.get();
  let polled = e.list_wal_window_meta().await.unwrap();
  assert_eq!(polled.sealed_seg_li.len(), 1);
  assert_eq!(obj.list_cnt.get(), list_after);

  e.close().await.unwrap();
  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn hi2_168_bounded_rescan_keeps_unseeded_on_continuous_wal_changes() {
  let obj = GateListObjStore::new();
  let (dir, e) = open_lsm("bounded", 22, 1, obj.clone()).await;
  let e = Rc::new(e);
  obj.gate_remaining.set(64);
  let done = Rc::new(Cell::new(false));
  let e_list = Rc::clone(&e);
  let done_list = Rc::clone(&done);
  let listing = spawn_local(async move {
    let res = e_list.list_wal_window_meta().await;
    done_list.set(true);
    res
  });

  let mut handled = 0_usize;
  loop {
    while !done.get() && obj.entered.get() == handled {
      yield_now().await;
    }
    if done.get() {
      break;
    }
    handled = obj.entered.get();
    e.put(
      format!("k:{handled:04}").into_bytes(),
      vec![(handled & 0xff) as u8],
    )
    .await
    .unwrap();
    obj.release.notify_one();
  }

  let meta = listing.await.unwrap().unwrap();
  assert!(handled >= 2);
  assert!(meta.sealed_seg_li.len() < handled);

  // Exhausted rescans must not seed; the next un-gated call lists again and seeds fully.
  obj.gate_remaining.set(0);
  let lists_before = obj.list_cnt.get();
  let seeded = e.list_wal_window_meta().await.unwrap();
  assert!(obj.list_cnt.get() > lists_before);
  assert_eq!(seeded.sealed_seg_li.len(), handled);
  let lists_after = obj.list_cnt.get();
  let polled = e.list_wal_window_meta().await.unwrap();
  assert_eq!(polled.sealed_seg_li.len(), handled);
  assert_eq!(obj.list_cnt.get(), lists_after);

  e.close().await.unwrap();
  let _ = fs::remove_dir_all(dir);
}
