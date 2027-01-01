use core::{
  cell::Cell,
  future::{Future, pending},
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::{MIN_BLOCK_SIZE, WalOp, WalRecord, decode_wal_stream, encode_wal_frame_ref};
use anydb_kv_lsm::{
  DurabilityMode, LsmCfg, LsmEngine, SharedWalSegCache, WalWindowMeta, wal_key_str,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, buf::io_align, spawn_local, yield_now};
use hio_cache::RegionCfg;
use hio_sync::Notify;

async fn open_lsm<O: ObjStore + ObjStreamStore + Clone + 'static>(
  tag: &str,
  shard_id: u64,
  epoch: u64,
  durability: DurabilityMode,
  obj: O,
) -> (PathBuf, LsmEngine<O, PlatDriver>) {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-lsm-t06-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk);
  let mut cfg = LsmCfg::new(shard_id, Epoch(epoch));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.durability = durability;
  let lsm = LsmEngine::open(cfg, obj, cache).await.unwrap();
  (dir, lsm)
}

async fn collect_wal_records<O: ObjStore>(
  e: &LsmEngine<O, PlatDriver>,
) -> (WalWindowMeta, Vec<WalRecord>) {
  let meta = e.list_wal_window_meta().await.unwrap();
  let mut records = Vec::new();
  let mut last_seq = None;
  for (first_seq, obj_key) in meta.sealed_seg_li.iter() {
    if let Some(seg) = e.read_wal_segment(*first_seq, obj_key).await.unwrap() {
      for rec in seg.iter() {
        if rec.seq >= meta.min_retained_seq && last_seq.is_none_or(|p| rec.seq > p) {
          last_seq = Some(rec.seq);
          records.push(rec.clone());
        }
      }
    }
  }
  for rec in &meta.pending_li {
    if rec.seq >= meta.min_retained_seq && last_seq.is_none_or(|p| rec.seq > p) {
      last_seq = Some(rec.seq);
      records.push(rec.clone());
    }
  }
  (meta, records)
}

#[hio::test]
async fn t06_wal_read_window_merges_persisted_and_pending_without_dups() {
  let obj = MemObjStore::new();
  let (dir1, e1) = open_lsm("mix", 1, 1, DurabilityMode::AsyncBatch, obj.clone()).await;

  e1.put(b"k1".to_vec(), b"v1".to_vec()).await.unwrap();
  e1.put(b"k2".to_vec(), b"v2".to_vec()).await.unwrap();
  assert_eq!(e1.flush_wal().await.unwrap(), Some(2));

  // Leave seq 3 in pending_wal without flushing to ObjStore yet.
  e1.put(b"k3".to_vec(), b"v3".to_vec()).await.unwrap();

  let (meta, recs) = collect_wal_records(&e1).await;
  assert!(!meta.has_prefix_gap);
  assert_eq!(meta.min_retained_seq, 1);
  let seqs: Vec<u64> = recs.iter().map(|r| r.seq).collect();
  assert_eq!(seqs, vec![1, 2, 3]);

  // Repeated sealed segment reads share the same Rc<[WalRecord]> with zero deep clone.
  let (first_seq, ref first_key) = meta.sealed_seg_li[0];
  let r1 = e1
    .read_wal_segment(first_seq, first_key)
    .await
    .unwrap()
    .unwrap();
  let r2 = e1
    .read_wal_segment(first_seq, first_key)
    .await
    .unwrap()
    .unwrap();
  assert!(Rc::ptr_eq(&r1, &r2));

  // After close + reopen, all 3 records remain readable cleanly from disk.
  e1.close().await.unwrap();
  let (dir2, e2) = open_lsm("mix2", 1, 2, DurabilityMode::SyncWal, obj).await;
  let (meta2, recs2) = collect_wal_records(&e2).await;
  assert!(!meta2.has_prefix_gap);
  assert_eq!(
    recs2.iter().map(|r| r.seq).collect::<Vec<_>>(),
    vec![1, 2, 3]
  );

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}

#[hio::test]
async fn t06_truncate_wal_before_persists_low_watermark_and_restarts() {
  let obj = MemObjStore::new();
  let (dir1, e1) = open_lsm("wm1", 2, 1, DurabilityMode::SyncWal, obj.clone()).await;
  for i in 1..=6_u32 {
    e1.write_batch(
      vec![WalOp::put(format!("k:{i}").into_bytes(), vec![i as u8])],
      Some(DurabilityMode::SyncWal),
    )
    .await
    .unwrap();
  }

  // Truncate seq < 4: persists Manifest.low_watermark_seq = 4 and removes wal/1..=3.
  let deleted = e1.truncate_wal_before(4).await.unwrap();
  assert_eq!(deleted, 3);
  assert_eq!(e1.low_watermark_seq(), 4);
  assert_eq!(e1.manifest_snapshot().low_watermark_seq, 4);
  for seq in 1..=3 {
    let k = ObjKey::parse(&wal_key_str(2, seq)).unwrap();
    assert!(
      matches!(obj.head(&k).await, Err(ObjErr::NotFound)),
      "wal/{seq} must be deleted"
    );
  }
  for seq in 4..=6 {
    let k = ObjKey::parse(&wal_key_str(2, seq)).unwrap();
    assert!(
      obj.head(&k).await.unwrap().size_byte > 0,
      "wal/{seq} must be retained"
    );
  }

  e1.close().await.unwrap();
  let (dir2, e2) = open_lsm("wm2", 2, 2, DurabilityMode::SyncWal, obj).await;
  assert_eq!(e2.low_watermark_seq(), 4);
  let (meta, recs) = collect_wal_records(&e2).await;
  assert!(meta.has_prefix_gap);
  assert_eq!(meta.min_retained_seq, 4);
  assert_eq!(
    recs.iter().map(|r| r.seq).collect::<Vec<_>>(),
    vec![4, 5, 6]
  );
  assert_eq!(e2.get(b"k:1").await.unwrap(), Some(vec![1]));

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}

#[hio::test]
async fn t06_in_flight_commit_ts_guard_tracks_min_and_drops_on_cancel() {
  let obj = MemObjStore::new();
  let (dir, e) = open_lsm("guard", 3, 1, DurabilityMode::SyncWal, obj).await;
  assert_eq!(e.min_in_flight_commit_ts(), None);

  let g1 = e.begin_commit_ts(200, 1);
  let g2 = e.begin_commit_ts(100, 5);
  assert_eq!(e.min_in_flight_commit_ts(), Some((100, 5)));
  drop(g2);
  assert_eq!(e.min_in_flight_commit_ts(), Some((200, 1)));

  // Cancelling a future holding a CommitTsGuard never leaks.
  {
    let eng = e.clone();
    let fut = async move {
      let _g3 = eng.begin_commit_ts(50, 0);
      pending::<()>().await;
    };
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut pinned = pin!(fut);
    assert_eq!(pinned.as_mut().poll(&mut cx), Poll::Pending);
    assert_eq!(e.min_in_flight_commit_ts(), Some((50, 0)));
  }
  assert_eq!(e.min_in_flight_commit_ts(), Some((200, 1)));
  drop(g1);
  assert_eq!(e.min_in_flight_commit_ts(), None);

  let _ = fs::remove_dir_all(dir);
}

#[derive(Clone)]
struct CountingObjStore {
  inner: MemObjStore,
  get_cnt: Rc<Cell<usize>>,
  list_cnt: Rc<Cell<usize>>,
}

impl CountingObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      get_cnt: Rc::new(Cell::new(0)),
      list_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStreamStore for CountingObjStore {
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

impl ObjStore for CountingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_cnt.set(self.get_cnt.get() + 1);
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
    self.list_cnt.set(self.list_cnt.get() + 1);
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[hio::test]
async fn t06_wal_seg_cache_eviction_and_incremental_meta_listing() {
  let obj = CountingObjStore::new();
  let seg_len = encode_wal_frame_ref(1, &[WalOp::put(b"k:0001".to_vec(), b"v:0001".to_vec())])
    .unwrap()
    .len();
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-lsm-t06-segcache-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk);
  let mut cfg = LsmCfg::new(4, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.durability = DurabilityMode::SyncWal;
  cfg.wal_seg_cache = Some(SharedWalSegCache::new(64 * seg_len));
  let e = LsmEngine::open(cfg, obj.clone(), cache).await.unwrap();

  for seq in 1..=68_u64 {
    e.put(
      format!("k:{seq:04}").into_bytes(),
      format!("v:{seq:04}").into_bytes(),
    )
    .await
    .unwrap();
  }

  let list_before = obj.list_cnt.get();
  let meta1 = e.list_wal_window_meta().await.unwrap();
  assert_eq!(meta1.sealed_seg_li.len(), 68);
  let seed_pages = obj.list_cnt.get() - list_before;
  assert_eq!(seed_pages, 2);

  // Subsequent metadata calls must be served from `sealed_wal_index` with zero list_page RPCs.
  let list_mid = obj.list_cnt.get();
  let meta2 = e.list_wal_window_meta().await.unwrap();
  assert_eq!(meta2.sealed_seg_li.len(), 68);
  assert_eq!(obj.list_cnt.get() - list_mid, 0);

  obj.get_cnt.set(0);
  let mut first_rcs = Vec::with_capacity(68);
  for (first_seq, obj_key) in meta2.sealed_seg_li.iter() {
    let rec_rc = e
      .read_wal_segment(*first_seq, obj_key)
      .await
      .unwrap()
      .unwrap();
    first_rcs.push((*first_seq, obj_key.clone(), rec_rc));
  }
  assert_eq!(obj.get_cnt.get(), 68);

  // Segments 5..=68 (64 slots) remain cached (`Rc::ptr_eq`, 0 extra gets); older 1..=4 were evicted.
  obj.get_cnt.set(0);
  for (first_seq, obj_key, prev_rc) in &first_rcs[4..] {
    let hit_rc = e
      .read_wal_segment(*first_seq, obj_key)
      .await
      .unwrap()
      .unwrap();
    assert!(Rc::ptr_eq(prev_rc, &hit_rc));
  }
  assert_eq!(obj.get_cnt.get(), 0);

  let (old_seq, ref old_key, ref old_rc) = first_rcs[0];
  let reloaded_rc = e.read_wal_segment(old_seq, old_key).await.unwrap().unwrap();
  assert!(!Rc::ptr_eq(old_rc, &reloaded_rc));
  assert_eq!(obj.get_cnt.get(), 1);

  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn t06_sealed_wal_meta_stays_in_memory_after_seed() {
  let obj = CountingObjStore::new();
  let (dir, e) = open_lsm("seeded-meta", 14, 1, DurabilityMode::SyncWal, obj.clone()).await;

  // Empty shard: the first call seeds once, then repeated polling issues no list_page RPC.
  let empty_first = e.list_wal_window_meta().await.unwrap();
  assert!(empty_first.sealed_seg_li.is_empty());
  let empty_seed_lists = obj.list_cnt.get();
  assert!(empty_seed_lists >= 1);
  let empty_second = e.list_wal_window_meta().await.unwrap();
  assert!(empty_second.sealed_seg_li.is_empty());
  assert_eq!(obj.list_cnt.get(), empty_seed_lists);

  // Sealed uploads keep the in-memory index fresh without any listing RPC.
  for seq in 1..=4_u64 {
    e.put(
      format!("k:{seq:04}").into_bytes(),
      format!("v:{seq:04}").into_bytes(),
    )
    .await
    .unwrap();
  }
  let list_before = obj.list_cnt.get();
  let seeded = e.list_wal_window_meta().await.unwrap();
  assert_eq!(seeded.sealed_seg_li.len(), 4);
  assert_eq!(obj.list_cnt.get(), list_before);
  let polled = e.list_wal_window_meta().await.unwrap();
  assert!(Rc::ptr_eq(&seeded.sealed_seg_li, &polled.sealed_seg_li));
  assert_eq!(
    polled
      .sealed_seg_li
      .iter()
      .map(|&(seq, _)| seq)
      .collect::<Vec<_>>(),
    seeded
      .sealed_seg_li
      .iter()
      .map(|&(seq, _)| seq)
      .collect::<Vec<_>>()
  );
  assert_eq!(obj.list_cnt.get(), list_before);

  let _ = fs::remove_dir_all(dir);
}

async fn decode_all_wal_seqs_in_obj<O: ObjStore>(obj: &O, shard_id: u64) -> Vec<u64> {
  let prefix = format!("shard/{shard_id}/wal/");
  let page = obj
    .list_page(&ListPageReq {
      prefix: prefix.into_boxed_str(),
      start_after: None,
      limit: 1_024,
    })
    .await
    .unwrap();
  let mut seqs = Vec::new();
  for meta in page.item_li {
    let data = obj.get(&meta.key).await.unwrap();
    let recovered = decode_wal_stream(&data.data).unwrap();
    assert!(!recovered.truncated_tail);
    for rec in recovered.record_li {
      seqs.push(rec.seq);
    }
  }
  seqs
}

#[hio::test]
async fn r2l7_01_flush_persists_async_wal_without_cdc_sequence_gap() {
  let obj = MemObjStore::new();
  let (dir1, e1) = open_lsm("r2l7_flush", 10, 1, DurabilityMode::AsyncBatch, obj.clone()).await;

  for seq in 1..=5_u64 {
    let got = e1
      .put(format!("k:{seq}").into_bytes(), vec![seq as u8])
      .await
      .unwrap();
    assert_eq!(got, seq);
  }
  assert_eq!(e1.flush_wal().await.unwrap(), Some(5));

  // Write seq 6..=10 only to pending_wal, then trigger LsmEngine::flush() directly.
  for seq in 6..=10_u64 {
    let got = e1
      .put(format!("k:{seq}").into_bytes(), vec![seq as u8])
      .await
      .unwrap();
    assert_eq!(got, seq);
  }
  let sst_meta = e1
    .flush()
    .await
    .unwrap()
    .expect("flush must emit an SST for pending_wal");
  assert_eq!(sst_meta.entry_cnt, 10);
  assert!(e1.manifest_snapshot().wal_flushed_seq >= 10);

  // Append seq 11..=15 and flush WAL; WAL segments must remain contiguous 1..=15.
  for seq in 11..=15_u64 {
    let got = e1
      .put(format!("k:{seq}").into_bytes(), vec![seq as u8])
      .await
      .unwrap();
    assert_eq!(got, seq);
  }
  assert_eq!(e1.flush_wal().await.unwrap(), Some(15));

  assert_eq!(
    decode_all_wal_seqs_in_obj(&obj, 10).await,
    (1..=15).collect::<Vec<_>>()
  );
  let (meta, recs) = collect_wal_records(&e1).await;
  assert!(!meta.has_prefix_gap);
  assert_eq!(
    recs.iter().map(|r| r.seq).collect::<Vec<_>>(),
    (1..=15).collect::<Vec<_>>()
  );

  e1.close().await.unwrap();
  let (dir2, e2) = open_lsm("r2l7_flush_reopen", 10, 2, DurabilityMode::SyncWal, obj).await;
  let (meta2, recs2) = collect_wal_records(&e2).await;
  assert!(!meta2.has_prefix_gap);
  assert_eq!(
    recs2.iter().map(|r| r.seq).collect::<Vec<_>>(),
    (1..=15).collect::<Vec<_>>()
  );
  for seq in 1..=15_u64 {
    assert_eq!(
      e2.get(format!("k:{seq}").as_bytes()).await.unwrap(),
      Some(vec![seq as u8])
    );
  }

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}

#[hio::test]
async fn r2l7_01_backpressure_auto_flush_persists_contiguous_wal_segments() {
  let obj = MemObjStore::new();
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-lsm-r2l7-bp-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk);
  let mut cfg = LsmCfg::new(11, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.memtable_max_byte = 256;
  cfg.max_imm_layers = 1;
  let e = LsmEngine::open(cfg, obj.clone(), cache).await.unwrap();

  let mut acked = Vec::new();
  for i in 1..=20_u64 {
    let seq = e
      .put(
        format!("bp:{i:04}").into_bytes(),
        vec![(i & 0xff) as u8; 160],
      )
      .await
      .unwrap();
    acked.push(seq);
  }
  // Automatic backpressure flush must have advanced wal_flushed_seq past multiple layers.
  assert!(e.manifest_snapshot().wal_flushed_seq > 1);
  let _ = e.flush_wal().await.unwrap();

  assert_eq!(decode_all_wal_seqs_in_obj(&obj, 11).await, acked);
  let (meta, recs) = collect_wal_records(&e).await;
  assert!(!meta.has_prefix_gap);
  assert_eq!(recs.iter().map(|r| r.seq).collect::<Vec<_>>(), acked);

  e.close().await.unwrap();
  let _ = fs::remove_dir_all(dir);
}

#[derive(Clone)]
struct GateGetObjStore {
  inner: MemObjStore,
  target_key: ObjKey,
  armed: Rc<Cell<bool>>,
  entered: Rc<Cell<bool>>,
  release: Rc<Notify>,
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
    let data = self.inner.get(key).await?;
    if self.armed.get() && key == &self.target_key {
      self.armed.set(false);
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

#[hio::test]
async fn r2l7_01_concurrent_truncate_wal_before_blocks_stale_cache_reinsert() {
  let target_key = ObjKey::parse(&wal_key_str(12, 1)).unwrap();
  let armed = Rc::new(Cell::new(false));
  let entered = Rc::new(Cell::new(false));
  let release = Rc::new(Notify::new());
  let obj = GateGetObjStore {
    inner: MemObjStore::new(),
    target_key: target_key.clone(),
    armed: Rc::clone(&armed),
    entered: Rc::clone(&entered),
    release: Rc::clone(&release),
  };
  let (dir, e) = open_lsm("trunc_race", 12, 1, DurabilityMode::SyncWal, obj.clone()).await;
  let e = Rc::new(e);
  for i in 1..=3_u64 {
    assert_eq!(
      e.put(format!("k:{i}").into_bytes(), vec![i as u8])
        .await
        .unwrap(),
      i
    );
  }

  // Pause read_wal_segment(1) after fetching bytes from ObjStore and before caching.
  armed.set(true);
  let e_reader = Rc::clone(&e);
  let key_reader = target_key.clone();
  let reader = spawn_local(async move { e_reader.read_wal_segment(1, &key_reader).await });
  while !entered.get() {
    yield_now().await;
  }

  // Truncate and delete wal/1 while the stale reader holds pre-delete bytes in flight.
  assert_eq!(e.truncate_wal_before(3).await.unwrap(), 2);
  assert!(matches!(obj.head(&target_key).await, Err(ObjErr::NotFound)));

  release.notify_one();
  let in_flight = reader
    .await
    .unwrap()
    .unwrap()
    .expect("in-flight pre-truncate read must decode wal/1");
  assert_eq!(in_flight[0].seq, 1);

  // The post-truncate read must observe None (never stale bytes inserted into wal_seg_cache).
  assert!(e.read_wal_segment(1, &target_key).await.unwrap().is_none());

  e.close().await.unwrap();
  let _ = fs::remove_dir_all(dir);
}
