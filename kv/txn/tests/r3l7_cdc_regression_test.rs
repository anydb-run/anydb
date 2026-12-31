//! Regressions for R3L7_01 (`sync_shard_intents` ascending replay) and R3L7_03 (O(N) CDC pagination).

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
  CdcPollErr, KeyGateMgr, LsmKvStore, PrepareItem, PrepareReq, ShardWalCdcCache, encode_mvcc_key,
  encode_mvcc_val, participant_commit_with_gate, participant_prepare_with_gate,
  poll_shard_cdc_cached,
};
use anydb_mock_kv::MockWallClock;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{CdcCursor, CdcOp, CdcSource, KvErr, WriteCond, WriteOp};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, buf::io_align};
use hio_cache::RegionCfg;
use hlc_clock::{HlcClock, HlcTs};

fn next_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-txn-r3l7-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

#[derive(Clone, Default)]
struct FaultWalObjStore {
  inner: MemObjStore,
  fail_wal_once: Rc<Cell<bool>>,
  wal_tail_reqs: Rc<Cell<usize>>,
}

impl FaultWalObjStore {
  fn record_tail_probe(&self, raw: &str) {
    if raw.contains("wal_tail") {
      self.wal_tail_reqs.set(self.wal_tail_reqs.get() + 1);
    }
  }
}

impl ObjStreamStore for FaultWalObjStore {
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

impl ObjStore for FaultWalObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.record_tail_probe(key.as_str());
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.record_tail_probe(key.as_str());
    if key.as_str().contains("/wal/") && self.fail_wal_once.replace(false) {
      return Err(ObjErr::Backend(Box::from("injected wal read error")));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.record_tail_probe(key.as_str());
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.record_tail_probe(req.prefix.as_ref());
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

async fn open_sync_lsm<O: ObjStore + ObjStreamStore + Clone + 'static>(
  dir: &Path,
  shard_id: u64,
  obj: O,
) -> LsmEngine<O, PlatDriver> {
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(dir, 2, 4 * io_align() as u64))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk);
  let mut cfg = LsmCfg::mvcc(shard_id, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  LsmEngine::open(cfg, obj, cache).await.unwrap()
}

#[hio::test]
async fn r3l7_01_sealed_wal_error_and_newer_segment_preserves_pending_intent_and_resolved_ts() {
  let obj = FaultWalObjStore::default();
  let dir = next_dir("r3l7-01");
  let eng = open_sync_lsm(&dir, 61, obj.clone()).await;
  let clock = HlcClock::new(MockWallClock::new(10), 500).unwrap();

  // Seed 40 initial committed records below ts=10 and advance `intent_seq = 40`.
  for i in 0..40_u32 {
    let key = format!("init:{i:02}").into_bytes();
    let ts = HlcTs::new(2, i + 1);
    let op = WalOp::put(
      encode_mvcc_key(&key, ts),
      encode_mvcc_val(&WriteOp::Put(vec![1_u8])),
    );
    eng
      .write_batch(vec![op], Some(DurabilityMode::SyncWal))
      .await
      .unwrap();
  }

  let cache = RefCell::new(ShardWalCdcCache::new());
  let p1 = poll_shard_cdc_cached(&eng, &cache, CdcCursor::ZERO, 64, false)
    .await
    .unwrap();
  assert_eq!(p1.page.event_li.len(), 40);
  assert!(!p1.page.has_more);

  // Seal a segment containing a pending 2PC Prepare intent `(pending_k, start_ts = 10)`.
  let gates = KeyGateMgr::new();
  let start_ts = HlcTs::new(10, 0);
  participant_prepare_with_gate(
    &eng,
    &clock,
    PrepareReq {
      txn_id: 777,
      start_ts,
      primary_key: b"pending_k".to_vec(),
      is_primary: true,
      lock_ttl_ms: 60_000,
      item_li: vec![PrepareItem {
        key: b"pending_k".to_vec(),
        op: WriteOp::Put(b"pending_val".to_vec()),
        cond: WriteCond::None,
        txn_source: 0,
        conflict_ts: start_ts,
      }],
    },
    &gates,
  )
  .await
  .unwrap();

  // Fail poll #2 during sealed WAL segment discovery before advancing `intent_seq`.
  obj.fail_wal_once.set(true);
  let wal_err = poll_shard_cdc_cached(&eng, &cache, p1.page.next_cursor, 64, false)
    .await
    .unwrap_err();
  assert!(
    matches!(
      wal_err,
      CdcPollErr::Kv(KvErr::Internal(ref msg)) if msg.contains("injected wal read error")
    ),
    "expected wal read error, got {wal_err:?}"
  );

  // Seal newer segments (`seq > 41`, `commit_ts = 20..70`) without resolving `txn_id = 777`.
  for i in 0..50_u64 {
    let key = format!("post:{i:02}").into_bytes();
    let ts = HlcTs::new(20 + i, 0);
    let op = WalOp::put(
      encode_mvcc_key(&key, ts),
      encode_mvcc_val(&WriteOp::Put(vec![2_u8])),
    );
    eng
      .write_batch(vec![op], Some(DurabilityMode::SyncWal))
      .await
      .unwrap();
  }

  // `resolved_ts` must remain clamped <= 10 and never release post-10 events ahead of the intent.
  let p2 = poll_shard_cdc_cached(&eng, &cache, p1.page.next_cursor, 64, false)
    .await
    .unwrap();
  assert!(
    p2.resolved_ts <= start_ts,
    "expected resolved_ts <= {start_ts:?}, got {:?}",
    p2.resolved_ts
  );
  assert!(
    p2.page.event_li.is_empty(),
    "events past start_ts=10 must stay blocked while pending intent exists: {:?}",
    p2.page.event_li
  );

  // Commit the pending intent at commit_ts=12; CDC must deliver `pending_k` before `post:*`.
  let commit_ts = HlcTs::new(12, 0);
  participant_commit_with_gate(&eng, &clock, 777, start_ts, commit_ts, &gates)
    .await
    .unwrap();

  let p3 = poll_shard_cdc_cached(&eng, &cache, p1.page.next_cursor, 64, false)
    .await
    .unwrap();
  assert_eq!(p3.resolved_ts, HlcTs::new(u64::MAX, u32::MAX));
  assert_eq!(p3.page.event_li.len(), 51);
  assert!(!p3.page.has_more);
  assert_eq!(p3.page.event_li[0].key, b"pending_k");
  assert_eq!(p3.page.event_li[0].commit_ts, commit_ts);
  assert_eq!(p3.page.event_li[0].op, CdcOp::Put);
  assert_eq!(
    p3.page.event_li[0].val.as_deref(),
    Some(b"pending_val".as_slice())
  );
  assert_eq!(p3.page.event_li[1].key, b"post:00");
  assert_eq!(p3.page.event_li[50].key, b"post:49");
  assert_eq!(obj.wal_tail_reqs.get(), 0);

  eng.close().await.unwrap();
  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn r3l7_03_poll_cdc_paginates_10000_same_ts_plus_10_gt_events_cleanly() {
  let obj = MemObjStore::new();
  let dir = next_dir("r3l7-03");
  let mut shard_li = Vec::with_capacity(2);
  for sid in 0..2_u64 {
    let sub = dir.join(format!("s{sid}"));
    let _ = fs::create_dir_all(&sub);
    shard_li.push(open_sync_lsm(&sub, sid, obj.clone()).await);
  }
  let clock = HlcClock::new(MockWallClock::new(5_000), 500).unwrap();
  let store = LsmKvStore::new(clock, shard_li, 1).unwrap();
  let shard0 = store.shard(0).unwrap();

  let same_ts = HlcTs::new(5_000, 1);
  for chunk_start in (0..10_000_u32).step_by(1_000) {
    let mut ops = Vec::with_capacity(1_000);
    for i in chunk_start..(chunk_start + 1_000) {
      let key = format!("same:{i:05}").into_bytes();
      ops.push(WalOp::put(
        encode_mvcc_key(&key, same_ts),
        encode_mvcc_val(&WriteOp::Put(vec![1_u8])),
      ));
    }
    shard0
      .write_batch(ops, Some(DurabilityMode::SyncWal))
      .await
      .unwrap();
  }
  for i in 0..10_u64 {
    let key = format!("gt:{i:02}").into_bytes();
    let ts = HlcTs::new(5_001 + i, 0);
    shard0
      .write_batch(
        vec![WalOp::put(
          encode_mvcc_key(&key, ts),
          encode_mvcc_val(&WriteOp::Put(vec![2_u8])),
        )],
        Some(DurabilityMode::SyncWal),
      )
      .await
      .unwrap();
  }

  // Poll from the middle of the 10,000 same-ts slice (enters multi-shard loop and warms cache).
  let p_mid = store
    .poll_cdc(CdcCursor::new(same_ts, 5_000), 8, None)
    .await
    .unwrap();
  assert!(p_mid.has_more);
  assert_eq!(p_mid.event_li.len(), 8);
  for (offset, ev) in p_mid.event_li.iter().enumerate() {
    let idx = 5_000 + offset;
    assert_eq!(ev.commit_ts, same_ts);
    assert_eq!(ev.seq, (idx + 1) as u32);
    assert_eq!(ev.key, format!("same:{idx:05}").into_bytes());
  }
  assert_eq!(p_mid.next_cursor, CdcCursor::new(same_ts, 5_008));

  // Fast-path follow-up page inside the cached same-ts slice.
  let p_cached = store.poll_cdc(p_mid.next_cursor, 8, None).await.unwrap();
  assert!(p_cached.has_more);
  assert_eq!(p_cached.event_li.len(), 8);
  assert_eq!(p_cached.event_li[0].seq, 5_009);
  assert_eq!(p_cached.event_li[7].seq, 5_016);

  // Boundary crossing: misses same_ts_cache (`9996 + 8 >= 10000`) and fills gap with `> same_ts`.
  let p_cross = store
    .poll_cdc(CdcCursor::new(same_ts, 9_996), 8, None)
    .await
    .unwrap();
  assert!(p_cross.has_more);
  assert_eq!(p_cross.event_li.len(), 8);
  for (i, ev) in p_cross.event_li[..4].iter().enumerate() {
    assert_eq!(ev.commit_ts, same_ts);
    assert_eq!(ev.key, format!("same:{:05}", 9_996 + i).into_bytes());
  }
  for (i, ev) in p_cross.event_li[4..8].iter().enumerate() {
    assert_eq!(ev.commit_ts, HlcTs::new(5_001 + i as u64, 0));
    assert_eq!(ev.key, format!("gt:{i:02}").into_bytes());
  }
  assert_eq!(p_cross.next_cursor, CdcCursor::new(HlcTs::new(5_004, 0), 1));

  // Remaining 6 events finish with `has_more == false`.
  let p_tail = store.poll_cdc(p_cross.next_cursor, 8, None).await.unwrap();
  assert!(!p_tail.has_more);
  assert_eq!(p_tail.event_li.len(), 6);
  for (offset, ev) in p_tail.event_li.iter().enumerate() {
    let idx = 4 + offset;
    assert_eq!(ev.commit_ts, HlcTs::new(5_001 + idx as u64, 0));
    assert_eq!(ev.key, format!("gt:{idx:02}").into_bytes());
  }

  drop(store);
  let _ = fs::remove_dir_all(dir);
}
