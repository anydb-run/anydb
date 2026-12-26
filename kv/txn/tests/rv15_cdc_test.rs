use core::{
  cell::{Cell, RefCell},
  future::Future,
};
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine};
use anydb_kv_txn::{
  LsmKvStore, PrepareItem, PrepareReq, ShardWalCdcCache, encode_mvcc_key, encode_mvcc_val,
  participant_abort_with_gate, participant_prepare_with_gate, poll_shard_cdc_cached,
};
use anydb_mock_kv::MockWallClock;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{CdcCursor, CdcSource, KvStore, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio::{PlatDriver, try_current_driver};
use hio_cache::RegionCfg;
use hlc_clock::{HlcClock, HlcTs};

fn next_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-txn-rv15-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

#[derive(Clone)]
struct CountingObjStore {
  inner: MemObjStore,
  get_cnt: Rc<Cell<usize>>,
}

impl CountingObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      get_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStreamStore for CountingObjStore {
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
    if !key.as_str().contains("tail") {
      self.get_cnt.set(self.get_cnt.get() + 1);
    }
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

async fn open_lsm<O: ObjStore + ObjStreamStore + Clone + 'static>(
  dir: &Path,
  shard_id: u64,
  obj: O,
) -> LsmEngine<O, PlatDriver> {
  let driver = try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(dir, 2, 16 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  let mut cfg = LsmCfg::new(shard_id, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  LsmEngine::open(cfg, obj, cache).await.unwrap()
}

#[hio::test]
async fn rv15_same_ts_cache_invalidated_by_post_cache_pending_intent() {
  let dir = next_dir("intent-inval");
  let obj = MemObjStore::new();
  let sub0 = dir.join("s0");
  let sub1 = dir.join("s1");
  let _ = fs::create_dir_all(&sub0);
  let _ = fs::create_dir_all(&sub1);
  let eng0 = open_lsm(&sub0, 0, obj.clone()).await;
  let eng1 = open_lsm(&sub1, 1, obj).await;
  let clock = HlcClock::new(MockWallClock::new(1_000), 500).unwrap();
  let prep_clock = HlcClock::new(MockWallClock::new(1_000), 500).unwrap();
  let store = LsmKvStore::new(clock, vec![eng0, eng1.clone()], 1).unwrap();
  let shard0 = store.shard(0).unwrap();

  let batch_ts = HlcTs::new(1_000, 1);
  let mut ops = Vec::with_capacity(40);
  for i in 0..40_u32 {
    let key = format!("k_{i:03}").into_bytes();
    ops.push(WalOp::put(
      encode_mvcc_key(&key, batch_ts),
      encode_mvcc_val(&WriteOp::Put(vec![b'x'; 8])),
    ));
  }
  shard0
    .write_batch(ops, Some(DurabilityMode::SyncWal))
    .await
    .unwrap();

  // Page 1 starts from ZERO, page 2 enters multi-shard `same_ts` path and warms `same_ts_cache`.
  let p1 = store.poll_cdc(CdcCursor::ZERO, 10, None).await.unwrap();
  assert_eq!(p1.event_li.len(), 10);
  assert!(p1.has_more);
  assert_eq!(p1.event_li[0].commit_ts, batch_ts);

  let p2 = store.poll_cdc(p1.next_cursor, 10, None).await.unwrap();
  assert_eq!(p2.event_li.len(), 10);
  assert!(p2.has_more);

  // Inject a durable pending intent on shard 1 BEFORE `batch_ts` without touching shard 0 bounds.
  let older_start_ts = HlcTs::new(batch_ts.physical_ms - 50, 0);
  let prep = PrepareReq {
    txn_id: 9001,
    start_ts: older_start_ts,
    primary_key: b"late_intent".to_vec(),
    is_primary: true,
    lock_ttl_ms: 5_000,
    item_li: vec![PrepareItem {
      key: b"late_intent".to_vec(),
      op: WriteOp::Put(b"v".to_vec()),
      cond: WriteCond::None,
      txn_source: 0,
      conflict_ts: older_start_ts,
    }],
  };
  let _ = participant_prepare_with_gate(&eng1, &prep_clock, prep, store.key_gates())
    .await
    .unwrap();

  // Next poll must NOT hit `same_ts_cache` while shard 1 `resolved_ts <= batch_ts`.
  let blocked = store.poll_cdc(p2.next_cursor, 10, None).await.unwrap();
  assert!(
    blocked.event_li.is_empty(),
    "pending intent at start_ts <= cached commit_ts must invalidate same_ts_cache"
  );

  // Once the late intent aborts, `resolved_ts` advances past `batch_ts` and remaining 20 events resume.
  participant_abort_with_gate(
    &eng1,
    9001,
    older_start_ts,
    b"late_intent",
    store.key_gates(),
  )
  .await
  .unwrap();
  let mut remaining = Vec::new();
  let mut cur = p2.next_cursor;
  loop {
    let p = store.poll_cdc(cur, 10, None).await.unwrap();
    remaining.extend(p.event_li);
    cur = p.next_cursor;
    if !p.has_more {
      break;
    }
  }
  assert_eq!(remaining.len(), 20);

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn rv15_oversized_20k_event_segment_decodes_once_during_pagination() {
  let dir = next_dir("oversized-seg");
  let obj = CountingObjStore::new();
  let eng = open_lsm(&dir, 0, obj.clone()).await;
  let clock = HlcClock::new(MockWallClock::new(2_000), 500).unwrap();
  let store = LsmKvStore::new(clock, vec![eng.clone()], 1).unwrap();
  let fences = [ShardFence::new(ShardId(0), NodeId(1), Epoch(1))];

  // Write 20_000 keys (> MAX_DECODED_SEG_EVENTS = 16_384) into one SyncWal sealed segment.
  let mut items = Vec::with_capacity(20_000);
  for i in 0..20_000_u32 {
    items.push(WriteItem {
      key: format!("big_{i:05}").into_bytes(),
      op: WriteOp::Put(vec![1_u8]),
      cond: WriteCond::None,
    });
  }
  let batch_ts = store.write_batch(&fences, &items, None).await.unwrap();

  let cache = RefCell::new(ShardWalCdcCache::new());
  // Seed initial intent state before measuring steady-state pagination segment reads.
  let _ = poll_shard_cdc_cached(&eng, &cache, CdcCursor::ZERO, 0, false)
    .await
    .unwrap();
  obj.get_cnt.set(0);

  let first = poll_shard_cdc_cached(&eng, &cache, CdcCursor::ZERO, 16, false)
    .await
    .unwrap();
  assert_eq!(first.page.event_li.len(), 16);
  assert!(first.page.has_more);
  let gets_after_first = obj.get_cnt.get();
  assert_eq!(gets_after_first, 1);

  let stats = cache.borrow().decoded_seg_alloc_stats(1);
  assert!(matches!(stats, Some((20_000, _, 2))));

  // Subsequent 10 pages with limit=16 must hit cached `oversized_seg` with zero extra segment reads.
  let mut cur = first.page.next_cursor;
  let mut collected = first.page.event_li;
  for _ in 0..10 {
    let next = poll_shard_cdc_cached(&eng, &cache, cur, 16, false)
      .await
      .unwrap();
    assert_eq!(next.page.event_li.len(), 16);
    assert!(next.page.has_more);
    cur = next.page.next_cursor;
    collected.extend(next.page.event_li);
  }
  assert_eq!(collected.len(), 176);
  assert_eq!(obj.get_cnt.get(), 1);

  // Mid-segment pagination preserves exact 1-based `seq` via `after_ts_seq_base` in O(limit) memory.
  let mut mid_cur = CdcCursor::new(batch_ts, 10_000);
  for page_idx in 0..5_u32 {
    let mid = poll_shard_cdc_cached(&eng, &cache, mid_cur, 16, false)
      .await
      .unwrap();
    assert_eq!(mid.page.event_li.len(), 16);
    assert!(mid.page.has_more);
    for (offset, ev) in mid.page.event_li.iter().enumerate() {
      let idx = 10_000 + page_idx * 16 + offset as u32;
      assert_eq!(ev.seq, idx + 1);
      assert_eq!(ev.key, format!("big_{idx:05}").into_bytes());
    }
    mid_cur = mid.page.next_cursor;
  }

  let tail = poll_shard_cdc_cached(&eng, &cache, CdcCursor::new(batch_ts, 19_990), 16, false)
    .await
    .unwrap();
  assert_eq!(tail.page.event_li.len(), 10);
  assert!(!tail.page.has_more);
  assert_eq!(tail.page.event_li[0].seq, 19_991);
  assert_eq!(tail.page.event_li[9].seq, 20_000);
  assert_eq!(tail.page.event_li[9].key, b"big_19999");
  assert_eq!(obj.get_cnt.get(), 1);

  let _ = fs::remove_dir_all(&dir);
}
