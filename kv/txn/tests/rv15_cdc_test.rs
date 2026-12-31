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
  KeyGateMgr, LsmKvStore, PrepareItem, PrepareReq, ShardWalCdcCache, encode_mvcc_key,
  encode_mvcc_val, participant_abort_with_gate, participant_prepare_with_gate,
  poll_shard_cdc_cached,
};
use anydb_mock_kv::MockWallClock;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{CdcCursor, CdcSource, KvStore, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio::{PlatDriver, buf::io_align, try_current_driver};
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
  drop_wal_key_once: Rc<RefCell<Option<String>>>,
}

impl CountingObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      get_cnt: Rc::new(Cell::new(0)),
      drop_wal_key_once: Rc::new(RefCell::new(None)),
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
    let should_drop = self
      .drop_wal_key_once
      .borrow()
      .as_deref()
      .is_some_and(|target| key.as_str() == target);
    if should_drop {
      *self.drop_wal_key_once.borrow_mut() = None;
      return Err(ObjErr::NotFound);
    }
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
  let disk = open_region_cache(driver, RegionCfg::new(dir, 2, 4 * io_align() as u64))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk);
  let mut cfg = LsmCfg::mvcc(shard_id, Epoch(1));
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

#[hio::test]
async fn r2l7_07_cdc_reseed_on_missing_segment_and_wal_truncation() {
  let dir = next_dir("cdc-reseed");
  let obj = CountingObjStore::new();
  let eng = open_lsm(&dir, 0, obj.clone()).await;
  let clock = HlcClock::new(MockWallClock::new(1_000), 500).unwrap();
  let gates = KeyGateMgr::new();

  // Initial seed scan populates `intents_seeded = true` and `intent_seq = 1`.
  let t0 = HlcTs::new(1_000, 0);
  eng
    .write_batch(
      vec![WalOp::put(
        encode_mvcc_key(b"k_init", t0),
        encode_mvcc_val(&WriteOp::Put(b"v0".to_vec())),
      )],
      Some(DurabilityMode::SyncWal),
    )
    .await
    .unwrap();
  let cache = RefCell::new(ShardWalCdcCache::new());
  let p0 = poll_shard_cdc_cached(&eng, &cache, CdcCursor::ZERO, 16, false)
    .await
    .unwrap();
  assert_eq!(p0.page.event_li.len(), 1);

  // Trigger missing-segment reseed inside `sync_shard_intents` while an intent is active.
  let pend_start = HlcTs::new(1_500, 0);
  participant_prepare_with_gate(
    &eng,
    &clock,
    PrepareReq {
      txn_id: 501,
      start_ts: pend_start,
      primary_key: b"k_pend".to_vec(),
      is_primary: true,
      lock_ttl_ms: 60_000,
      item_li: vec![PrepareItem {
        key: b"k_pend".to_vec(),
        op: WriteOp::Put(b"vp".to_vec()),
        cond: WriteCond::None,
        txn_source: 0,
        conflict_ts: pend_start,
      }],
    },
    &gates,
  )
  .await
  .unwrap();
  let prep_seg_key = eng
    .list_wal_window_meta()
    .await
    .unwrap()
    .sealed_seg_li
    .last()
    .expect("sealed prepare segment")
    .1
    .as_str()
    .to_owned();

  let t_mid = HlcTs::new(1_400, 0);
  eng
    .write_batch(
      vec![WalOp::put(
        encode_mvcc_key(b"k_mid", t_mid),
        encode_mvcc_val(&WriteOp::Put(b"vm".to_vec())),
      )],
      Some(DurabilityMode::SyncWal),
    )
    .await
    .unwrap();
  let t_post = HlcTs::new(2_000, 0);
  eng
    .write_batch(
      vec![WalOp::put(
        encode_mvcc_key(b"k_post", t_post),
        encode_mvcc_val(&WriteOp::Put(b"vp2".to_vec())),
      )],
      Some(DurabilityMode::SyncWal),
    )
    .await
    .unwrap();

  *obj.drop_wal_key_once.borrow_mut() = Some(prep_seg_key);
  let bound_page = poll_shard_cdc_cached(&eng, &cache, p0.page.next_cursor, 0, false)
    .await
    .unwrap();
  assert!(bound_page.resolved_ts <= pend_start);

  let p_mid = poll_shard_cdc_cached(&eng, &cache, p0.page.next_cursor, 16, false)
    .await
    .unwrap();
  assert!(p_mid.resolved_ts <= pend_start);
  assert_eq!(p_mid.page.event_li.len(), 1);
  assert_eq!(p_mid.page.event_li[0].key, b"k_mid");

  // Trigger watermark-gap reseed (`intent_seq < min_retained_seq - 1`) after WAL truncation.
  let t_pad = HlcTs::new(1_420, 0);
  let t_keep = HlcTs::new(1_450, 0);
  let t_after = HlcTs::new(2_100, 0);
  for (key, ts) in [
    (b"k_pad".as_slice(), t_pad),
    (b"k_keep".as_slice(), t_keep),
    (b"k_after".as_slice(), t_after),
  ] {
    eng
      .write_batch(
        vec![WalOp::put(
          encode_mvcc_key(key, ts),
          encode_mvcc_val(&WriteOp::Put(b"vx".to_vec())),
        )],
        Some(DurabilityMode::SyncWal),
      )
      .await
      .unwrap();
  }
  eng.flush().await.unwrap();
  let deleted = eng.truncate_wal_before(6).await.unwrap();
  assert!(deleted >= 1);

  let keep_cur = CdcCursor::new(t_keep, 1);
  let blocked = poll_shard_cdc_cached(&eng, &cache, keep_cur, 16, false)
    .await
    .unwrap();
  assert!(blocked.resolved_ts <= pend_start);
  assert!(blocked.page.event_li.is_empty());

  participant_abort_with_gate(&eng, 501, pend_start, b"k_pend", &gates)
    .await
    .unwrap();
  let resumed = poll_shard_cdc_cached(&eng, &cache, keep_cur, 16, false)
    .await
    .unwrap();
  assert_eq!(resumed.resolved_ts, HlcTs::new(u64::MAX, u32::MAX));
  assert_eq!(resumed.page.event_li.len(), 1);
  assert_eq!(resumed.page.event_li[0].key, b"k_after");
  assert!(!resumed.page.has_more);

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn rv15_multi_shard_20k_same_ts_limit16_streaming_and_intent_block() {
  let dir = next_dir("multi-20k");
  let obj = CountingObjStore::new();
  let mut eng_li = Vec::with_capacity(4);
  for sid in 0..4_u64 {
    let sub = dir.join(format!("s{sid}"));
    let _ = fs::create_dir_all(&sub);
    eng_li.push(open_lsm(&sub, sid, obj.clone()).await);
  }
  let clock = HlcClock::new(MockWallClock::new(3_000), 500).unwrap();
  let prep_clock = HlcClock::new(MockWallClock::new(3_000), 500).unwrap();
  let store = LsmKvStore::new(clock, eng_li, 1).unwrap();
  let fences: Vec<ShardFence> = (0..4_u64)
    .map(|sid| ShardFence::new(ShardId(sid), NodeId(1), Epoch(1)))
    .collect();

  let mut items = Vec::with_capacity(20_000);
  for i in 0..20_000_u32 {
    items.push(WriteItem {
      key: format!("m20k_{i:05}").into_bytes(),
      op: WriteOp::Put(vec![1_u8]),
      cond: WriteCond::None,
    });
  }
  let batch_ts = store.write_batch(&fences, &items, None).await.unwrap();
  obj.get_cnt.set(0);

  let mut cur = CdcCursor::ZERO;
  let mut collected = Vec::with_capacity(20_000);
  for _ in 0..625 {
    let p = store.poll_cdc(cur, 16, None).await.unwrap();
    assert_eq!(p.event_li.len(), 16);
    assert!(p.has_more);
    cur = p.next_cursor;
    collected.extend(p.event_li);
  }
  assert_eq!(collected.len(), 10_000);
  let gets_halfway = obj.get_cnt.get();
  let mut total_sealed_segs = 0_usize;
  for sid in 0..4_usize {
    total_sealed_segs += store
      .shard(sid)
      .unwrap()
      .list_wal_window_meta()
      .await
      .unwrap()
      .sealed_seg_li
      .len();
  }
  assert!(
    total_sealed_segs <= 12 && gets_halfway > 0 && gets_halfway <= total_sealed_segs,
    "expected O(1) segment reads per shard (<= {total_sealed_segs} sealed segments across 4 shards), got {gets_halfway}"
  );

  // Inject a pending intent with `start_ts <= batch_ts` on shard 1 after bookmark warmup.
  let older_start_ts = HlcTs::new(batch_ts.physical_ms - 50, 0);
  let shard1 = store.shard(1).unwrap();
  let prep = PrepareReq {
    txn_id: 9002,
    start_ts: older_start_ts,
    primary_key: b"late_20k_intent".to_vec(),
    is_primary: true,
    lock_ttl_ms: 5_000,
    item_li: vec![PrepareItem {
      key: b"late_20k_intent".to_vec(),
      op: WriteOp::Put(b"v".to_vec()),
      cond: WriteCond::None,
      txn_source: 0,
      conflict_ts: older_start_ts,
    }],
  };
  let _ = participant_prepare_with_gate(shard1, &prep_clock, prep, store.key_gates())
    .await
    .unwrap();
  let blocked = store.poll_cdc(cur, 16, None).await.unwrap();
  assert!(blocked.event_li.is_empty());
  assert_eq!(blocked.next_cursor, cur);
  // The blocked poll seals and reads exactly one prepare WAL segment on shard 1.
  let gets_after_block = obj.get_cnt.get();
  assert_eq!(gets_after_block, gets_halfway + 1);

  participant_abort_with_gate(
    shard1,
    9002,
    older_start_ts,
    b"late_20k_intent",
    store.key_gates(),
  )
  .await
  .unwrap();
  // Prepare and abort each seal one extra WAL segment on shard 1.
  let mut total_sealed_segs_after = 0_usize;
  for sid in 0..4_usize {
    total_sealed_segs_after += store
      .shard(sid)
      .unwrap()
      .list_wal_window_meta()
      .await
      .unwrap()
      .sealed_seg_li
      .len();
  }
  assert_eq!(total_sealed_segs_after, total_sealed_segs + 2);

  let mut resumed_poll_idx = 0_usize;
  let mut gets_after_abort_first = 0_usize;
  loop {
    let p = store.poll_cdc(cur, 16, None).await.unwrap();
    if resumed_poll_idx == 0 {
      // The first resumed poll reads exactly the one newly sealed abort WAL segment.
      assert_eq!(obj.get_cnt.get(), gets_after_block + 1);
      gets_after_abort_first = obj.get_cnt.get();
    }
    resumed_poll_idx += 1;
    cur = p.next_cursor;
    collected.extend(p.event_li);
    if !p.has_more {
      break;
    }
  }
  assert_eq!(collected.len(), 20_000);
  for (idx, ev) in collected.iter().enumerate() {
    assert_eq!(ev.commit_ts, batch_ts);
    assert_eq!(ev.seq, (idx + 1) as u32);
    assert_eq!(ev.key, format!("m20k_{idx:05}").into_bytes());
  }
  // All remaining resumed pagination polls perform zero extra segment reads.
  assert_eq!(obj.get_cnt.get(), gets_after_abort_first);
  assert_eq!(obj.get_cnt.get(), gets_halfway + 2);

  let _ = fs::remove_dir_all(&dir);
}
