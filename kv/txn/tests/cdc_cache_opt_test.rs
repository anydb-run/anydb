//! Regression tests for CDC cache fast paths, `evict_before` bounds, and `sync_shard_intents`.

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
  CdcPollErr, KeyGateMgr, PrepareItem, PrepareReq, ShardWalCdcCache, encode_mvcc_key,
  encode_mvcc_val, participant_abort_with_gate, participant_commit_with_gate,
  participant_prepare_with_gate, poll_shard_cdc_cached,
};
use anydb_mock_kv::MockWallClock;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcOp, WriteCond, WriteOp};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, buf::io_align, try_current_driver};
use hio_cache::RegionCfg;
use hlc_clock::{HlcClock, HlcTs};

fn next_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-txn-cdc-opt-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

#[derive(Clone, Default)]
struct MeteredObjStore {
  inner: MemObjStore,
  wal_get_cnt: Rc<Cell<usize>>,
}

impl ObjStreamStore for MeteredObjStore {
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

impl ObjStore for MeteredObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().contains("/wal/") {
      self.wal_get_cnt.set(self.wal_get_cnt.get() + 1);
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
  durability: DurabilityMode,
  obj: O,
) -> LsmEngine<O, PlatDriver> {
  let driver = try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(dir, 2, 4 * io_align() as u64))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk);
  let mut cfg = LsmCfg::mvcc(shard_id, Epoch(1));
  cfg.durability = durability;
  LsmEngine::open(cfg, obj, cache).await.unwrap()
}

type ExpectedCdcEntry = (HlcTs, CdcOp, Vec<u8>, Option<Vec<u8>>);

#[hio::test]
async fn cdc_cache_hit_direct_emit_prefix_skip_and_pending_filter() {
  let dir = next_dir("cache-hit");
  let obj = MeteredObjStore::default();
  let eng = open_lsm(&dir, 0, DurabilityMode::AsyncBatch, obj.clone()).await;

  // Seal 12 distinct WAL segments with multiple keys, overwrites, and deletes.
  let mut expected: Vec<ExpectedCdcEntry> = Vec::new();
  for seg_idx in 0..12_u64 {
    let ts = HlcTs::new(1_000 + seg_idx * 10, 0);
    let mut ops = Vec::new();
    for k_idx in 0..5_u32 {
      let key = format!("k:{seg_idx:02}:{k_idx:02}").into_bytes();
      if k_idx == 4 {
        ops.push(WalOp::put(
          encode_mvcc_key(&key, ts),
          encode_mvcc_val(&WriteOp::Delete),
        ));
        expected.push((ts, CdcOp::Delete, key, None));
      } else {
        let val = format!("v:{seg_idx:02}:{k_idx:02}").into_bytes();
        ops.push(WalOp::put(
          encode_mvcc_key(&key, ts),
          encode_mvcc_val(&WriteOp::Put(val.clone())),
        ));
        expected.push((ts, CdcOp::Put, key, Some(val)));
      }
    }
    eng.write_batch(ops, None).await.unwrap();
    eng.flush_wal().await.unwrap();
  }

  // Add 2 unflushed pending_li records at the tail.
  let pend_ts1 = HlcTs::new(2_000, 0);
  let pend_ts2 = HlcTs::new(2_010, 0);
  eng
    .write_batch(
      vec![WalOp::put(
        encode_mvcc_key(b"pend:01", pend_ts1),
        encode_mvcc_val(&WriteOp::Put(b"pv1".to_vec())),
      )],
      None,
    )
    .await
    .unwrap();
  eng
    .write_batch(
      vec![WalOp::put(
        encode_mvcc_key(b"pend:02", pend_ts2),
        encode_mvcc_val(&WriteOp::Put(b"pv2".to_vec())),
      )],
      None,
    )
    .await
    .unwrap();
  expected.push((
    pend_ts1,
    CdcOp::Put,
    b"pend:01".to_vec(),
    Some(b"pv1".to_vec()),
  ));
  expected.push((
    pend_ts2,
    CdcOp::Put,
    b"pend:02".to_vec(),
    Some(b"pv2".to_vec()),
  ));

  let cache = RefCell::new(ShardWalCdcCache::new());
  let mut cur = CdcCursor::ZERO;
  let mut actual: Vec<CdcEvent> = Vec::new();
  loop {
    let p = poll_shard_cdc_cached(&eng, &cache, cur, 3, false)
      .await
      .unwrap();
    assert!(p.page.event_li.len() <= 3);
    cur = p.page.next_cursor;
    actual.extend(p.page.event_li);
    if !p.page.has_more {
      break;
    }
  }

  assert_eq!(actual.len(), expected.len());
  for (ev, (ts, op, key, val)) in actual.iter().zip(expected.iter()) {
    assert_eq!(ev.commit_ts, *ts);
    assert_eq!(ev.op, *op);
    assert_eq!(&ev.key, key);
    assert_eq!(&ev.val, val);
  }

  // Repeated caught-up poll at tip and re-pagination of last sealed segment must do 0 WAL gets.
  let gets_before = obj.wal_get_cnt.get();
  for _ in 0..5 {
    let empty_page = poll_shard_cdc_cached(&eng, &cache, cur, 16, false)
      .await
      .unwrap();
    assert!(empty_page.page.event_li.is_empty());
    assert!(!empty_page.page.has_more);
    assert_eq!(empty_page.page.next_cursor, cur);
  }

  let last_sealed_ts = HlcTs::new(1_000 + 11 * 10, 0);
  let p_hit = poll_shard_cdc_cached(&eng, &cache, CdcCursor::new(last_sealed_ts, 2), 2, false)
    .await
    .unwrap();
  assert_eq!(p_hit.page.event_li.len(), 2);
  assert!(p_hit.page.has_more);
  assert_eq!(p_hit.page.event_li[0].seq, 3);
  assert_eq!(p_hit.page.event_li[1].seq, 4);
  assert_eq!(obj.wal_get_cnt.get(), gets_before);

  // Append one more sealed segment and verify verified-prefix incremental tail extension works.
  let ts_tail = HlcTs::new(2_100, 0);
  eng
    .write_batch(
      vec![WalOp::put(
        encode_mvcc_key(b"tail:01", ts_tail),
        encode_mvcc_val(&WriteOp::Put(b"tv1".to_vec())),
      )],
      None,
    )
    .await
    .unwrap();
  eng.flush_wal().await.unwrap();
  let p_tail = poll_shard_cdc_cached(&eng, &cache, cur, 16, false)
    .await
    .unwrap();
  assert_eq!(p_tail.page.event_li.len(), 1);
  assert_eq!(p_tail.page.event_li[0].key, b"tail:01");
  assert_eq!(p_tail.page.event_li[0].commit_ts, ts_tail);

  eng.close().await.unwrap();
  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn cdc_evict_before_partial_truncation_preserves_retained_decoded_and_expires_old() {
  let dir = next_dir("evict-before");
  let obj = MeteredObjStore::default();
  let eng = open_lsm(&dir, 1, DurabilityMode::SyncWal, obj.clone()).await;

  // Segment 1: seq 1..=3, Segment 2: seq 4..=6, Segment 3: seq 7..=9.
  for seg in 0..3_u64 {
    let mut ops = Vec::new();
    for step in 0..3_u64 {
      let seq_hint = seg * 3 + step + 1;
      let ts = HlcTs::new(3_000 + seq_hint, 0);
      let key = format!("ev:{seq_hint:02}").into_bytes();
      ops.push(WalOp::put(
        encode_mvcc_key(&key, ts),
        encode_mvcc_val(&WriteOp::Put(vec![seq_hint as u8])),
      ));
    }
    eng
      .write_batch(ops, Some(DurabilityMode::SyncWal))
      .await
      .unwrap();
    eng.flush().await.unwrap();
  }
  // Note: SyncWal writes 1 WalRecord per write_batch (seq 1, 2, 3), each in its own segment!
  // Let's add multi-record segment or check summaries at seq 1, 2, 3.
  let cache = RefCell::new(ShardWalCdcCache::new());
  let p_all = poll_shard_cdc_cached(&eng, &cache, CdcCursor::ZERO, 2, false)
    .await
    .unwrap();
  assert_eq!(p_all.page.event_li.len(), 2);
  assert!(cache.borrow().seg_summary(1).is_some());
  assert!(cache.borrow().seg_summary(2).is_some());
  assert!(cache.borrow().seg_summary(3).is_some());
  assert!(cache.borrow().decoded_seg_alloc_stats(1).is_some());

  // Populate decoded_map for segment 3 (`first_seq = 3`) as well.
  let p_seg3 = poll_shard_cdc_cached(
    &eng,
    &cache,
    CdcCursor::new(HlcTs::new(3_006, 0), 1),
    2,
    false,
  )
  .await
  .unwrap();
  assert_eq!(p_seg3.page.event_li.len(), 2);
  assert!(cache.borrow().decoded_seg_alloc_stats(3).is_some());

  // Truncate before seq 2 (deletes segment 1, keeps segments 2 and 3).
  assert!(eng.truncate_wal_before(2).await.unwrap() >= 1);
  let err_expired = poll_shard_cdc_cached(&eng, &cache, CdcCursor::ZERO, 8, false)
    .await
    .unwrap_err();
  assert!(matches!(err_expired, CdcPollErr::Expired(_)));
  assert!(cache.borrow().seg_summary(1).is_none());
  assert!(cache.borrow().decoded_seg_alloc_stats(1).is_none());
  assert!(cache.borrow().seg_summary(2).is_some());
  assert!(cache.borrow().seg_summary(3).is_some());
  // Segment 3 (`first_seq = 3 >= min_retained_seq = 2`) remains valid in decoded cache.
  assert!(cache.borrow().decoded_seg_alloc_stats(3).is_some());

  let gets_before = obj.wal_get_cnt.get();
  let p_after_trunc = poll_shard_cdc_cached(
    &eng,
    &cache,
    CdcCursor::new(HlcTs::new(3_006, 0), 1),
    8,
    false,
  )
  .await
  .unwrap();
  assert_eq!(p_after_trunc.page.event_li.len(), 3);
  assert_eq!(p_after_trunc.page.event_li[0].key, b"ev:07");
  assert_eq!(obj.wal_get_cnt.get(), gets_before);

  eng.close().await.unwrap();
  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn cdc_intent_sync_inline_long_overwrite_and_min_ts_recompute() {
  let dir = next_dir("intent-sync");
  let obj = MeteredObjStore::default();
  let eng = open_lsm(&dir, 2, DurabilityMode::SyncWal, obj.clone()).await;
  let clock = HlcClock::new(MockWallClock::new(1_000), 500).unwrap();
  let gates = KeyGateMgr::new();

  // Seed initial committed record so `intents_seeded = true`.
  eng
    .write_batch(
      vec![WalOp::put(
        encode_mvcc_key(b"seed", HlcTs::new(100, 0)),
        encode_mvcc_val(&WriteOp::Put(b"s".to_vec())),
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

  // Prepare intent #1 (inline short value <= 4 bytes) at ts = 200.
  let ts1 = HlcTs::new(200, 0);
  participant_prepare_with_gate(
    &eng,
    &clock,
    PrepareReq {
      txn_id: 11,
      start_ts: ts1,
      primary_key: b"k_short".to_vec(),
      is_primary: true,
      lock_ttl_ms: 60_000,
      item_li: vec![PrepareItem {
        key: b"k_short".to_vec(),
        op: WriteOp::Put(b"ab".to_vec()),
        cond: WriteCond::None,
        txn_source: 0,
        conflict_ts: ts1,
      }],
    },
    &gates,
  )
  .await
  .unwrap();

  // Prepare intent #2 (non-inline value > 4 bytes) at ts = 300.
  let ts2 = HlcTs::new(300, 0);
  participant_prepare_with_gate(
    &eng,
    &clock,
    PrepareReq {
      txn_id: 12,
      start_ts: ts2,
      primary_key: b"k_long".to_vec(),
      is_primary: true,
      lock_ttl_ms: 60_000,
      item_li: vec![PrepareItem {
        key: b"k_long".to_vec(),
        op: WriteOp::Put(b"long_payload_value".to_vec()),
        cond: WriteCond::None,
        txn_source: 0,
        conflict_ts: ts2,
      }],
    },
    &gates,
  )
  .await
  .unwrap();

  // Commit data at ts = 400; both intents hold resolved_ts <= 200.
  let ts_data = HlcTs::new(400, 0);
  eng
    .write_batch(
      vec![WalOp::put(
        encode_mvcc_key(b"after_intents", ts_data),
        encode_mvcc_val(&WriteOp::Put(b"d".to_vec())),
      )],
      Some(DurabilityMode::SyncWal),
    )
    .await
    .unwrap();

  let b1 = poll_shard_cdc_cached(&eng, &cache, p0.page.next_cursor, 0, false)
    .await
    .unwrap();
  assert_eq!(b1.resolved_ts, ts1);

  // Repeated `limit == 0` bound check when no new WAL segments arrived must do 0 WAL gets.
  let gets_after_b1 = obj.wal_get_cnt.get();
  let b1_repeat = poll_shard_cdc_cached(&eng, &cache, p0.page.next_cursor, 0, false)
    .await
    .unwrap();
  assert_eq!(b1_repeat.resolved_ts, ts1);
  assert_eq!(obj.wal_get_cnt.get(), gets_after_b1);

  // Abort intent #1 (earliest); resolved_ts must advance from ts1 (200) to ts2 (300), not MAX.
  participant_abort_with_gate(&eng, 11, ts1, b"k_short", &gates)
    .await
    .unwrap();
  let b2 = poll_shard_cdc_cached(&eng, &cache, p0.page.next_cursor, 16, false)
    .await
    .unwrap();
  assert_eq!(b2.resolved_ts, ts2);
  assert!(b2.page.event_li.is_empty());

  // Commit intent #2 at ts = 350; resolved_ts becomes MAX and delivers both k_long and after_intents.
  let ts2_commit = HlcTs::new(350, 0);
  participant_commit_with_gate(&eng, &clock, 12, ts2, ts2_commit, &gates)
    .await
    .unwrap();
  let p_final = poll_shard_cdc_cached(&eng, &cache, p0.page.next_cursor, 16, false)
    .await
    .unwrap();
  assert_eq!(p_final.resolved_ts, HlcTs::new(u64::MAX, u32::MAX));
  assert_eq!(p_final.page.event_li.len(), 2);
  assert_eq!(p_final.page.event_li[0].key, b"k_long");
  assert_eq!(
    p_final.page.event_li[0].val.as_deref(),
    Some(b"long_payload_value".as_slice())
  );
  assert_eq!(p_final.page.event_li[1].key, b"after_intents");

  eng.close().await.unwrap();
  let _ = fs::remove_dir_all(dir);
}
