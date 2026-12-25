use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  collections::BTreeMap,
  env, fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_kv_txn::{
  CommitUsageMeter, LsmKvStore, NamespaceUsageDelta, PrepareItem, PrepareReq, participant_abort,
  participant_prepare,
};
use anydb_mock_kv::conformance::verify_cdc_source_with_writes;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{
  CdcCursor, CdcEvent, CdcOp, CdcSource, KvStore, KvTxn, ShardFence, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;
use hio::spawn_local;
use hio_cache::RegionCfg;
use hio_exec::yield_now;
use hlc_clock::{HlcClock, MockWallClock};

thread_local! {
  static T06_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_dir(tag: &str) -> PathBuf {
  let seq = T06_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-txn-t06-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

#[derive(Default)]
struct PauseState {
  pause_next_wal: bool,
  paused: bool,
  entered_waker: Option<Waker>,
  release_waker: Option<Waker>,
}

#[derive(Clone)]
struct PauseWalObj {
  inner: MemObjStore,
  st: Rc<RefCell<PauseState>>,
}

impl PauseWalObj {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      st: Rc::new(RefCell::new(PauseState::default())),
    }
  }

  fn arm_pause_next_wal(&self) {
    let mut s = self.st.borrow_mut();
    s.pause_next_wal = true;
    s.paused = false;
    s.entered_waker = None;
    s.release_waker = None;
  }

  async fn wait_paused(&self) {
    struct WaitPaused(Rc<RefCell<PauseState>>);
    impl Future for WaitPaused {
      type Output = ();
      fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut s = self.0.borrow_mut();
        if s.paused {
          Poll::Ready(())
        } else {
          s.entered_waker = Some(cx.waker().clone());
          Poll::Pending
        }
      }
    }
    WaitPaused(Rc::clone(&self.st)).await;
  }

  fn release(&self) {
    let w = {
      let mut s = self.st.borrow_mut();
      s.paused = false;
      s.release_waker.take()
    };
    if let Some(wk) = w {
      wk.wake();
    }
  }
}

impl ObjStore for PauseWalObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().contains("/wal/") {
      let pause = {
        let mut s = self.st.borrow_mut();
        if s.pause_next_wal {
          s.pause_next_wal = false;
          s.paused = true;
          true
        } else {
          false
        }
      };
      if pause {
        if let Some(w) = self.st.borrow_mut().entered_waker.take() {
          w.wake();
        }
        struct WaitRelease(Rc<RefCell<PauseState>>);
        impl Future for WaitRelease {
          type Output = ();
          fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            let mut s = self.0.borrow_mut();
            if !s.paused {
              Poll::Ready(())
            } else {
              s.release_waker = Some(cx.waker().clone());
              Poll::Pending
            }
          }
        }
        WaitRelease(Rc::clone(&self.st)).await;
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
  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

async fn open_store<O: ObjStore + Clone>(
  dir: &Path,
  shard_cnt: u64,
  epoch: u64,
  obj: O,
  base_ms: u64,
) -> LsmKvStore<O, MockWallClock, hio::PlatDriver> {
  let mut shard_li = Vec::with_capacity(shard_cnt as usize);
  let driver = hio::try_current_driver().expect("active hio driver");
  for sid in 0..shard_cnt {
    let cache_dir = dir.join(format!("cache-s{sid}-e{epoch}"));
    let disk = open_region_cache(driver.clone(), RegionCfg::new(&cache_dir, 2, 16 * 1024))
      .await
      .unwrap();
    let cache = HybridCache::new(512 * 1024, disk, obj.clone());
    let lsm = LsmEngine::open(LsmCfg::new(sid, Epoch(epoch)), obj.clone(), cache)
      .await
      .unwrap();
    shard_li.push(lsm);
  }
  let clock = HlcClock::new(MockWallClock::new(base_ms), 500).unwrap();
  LsmKvStore::new(clock, shard_li, epoch).unwrap()
}

fn collect_fences<O: ObjStore, W: hlc_clock::WallClock>(
  store: &LsmKvStore<O, W, hio::PlatDriver>,
  shard_cnt: usize,
) -> Vec<ShardFence> {
  let mut out = Vec::new();
  for i in 0..1024_u32 {
    let f = store.shard_fence(format!("probe:{i}").as_bytes()).unwrap();
    if !out.iter().any(|x: &ShardFence| x.shard == f.shard) {
      out.push(f);
    }
    if out.len() == shard_cnt {
      break;
    }
  }
  out
}

async fn drain_all<S: CdcSource>(
  src: &S,
  mut cursor: CdcCursor,
  page_size: usize,
) -> Vec<CdcEvent> {
  let mut out = Vec::new();
  loop {
    let page = src.poll_cdc(cursor, page_size, None).await.unwrap();
    assert!(page.event_li.len() <= page_size);
    for pair in page.event_li.windows(2) {
      assert!(pair[0].cursor() < pair[1].cursor());
    }
    cursor = page.next_cursor;
    out.extend(page.event_li);
    if !page.has_more {
      break;
    }
  }
  out
}

#[hio::test]
async fn t06_lsm_kv_store_passes_cdc_spi_conformance() {
  for (tag, shard_cnt) in [("single", 1_u64), ("multi", 4_u64)] {
    let dir = next_dir(tag);
    let obj = MemObjStore::new();
    let store = open_store(&dir, shard_cnt, 1, obj, 10_000).await;
    verify_cdc_source_with_writes(&store).await.unwrap();
    let _ = fs::remove_dir_all(&dir);
  }
}

#[hio::test]
async fn t06_retention_4095_4096_4097_restart_overwrite_delete_range_and_rollback() {
  let dir = next_dir("ret");
  let obj = MemObjStore::new();
  let store1 = open_store(&dir, 4, 1, obj.clone(), 20_000).await;
  let fences = collect_fences(&store1, 4);

  type EventTuple = (u8, CdcOp, Vec<u8>, Option<Vec<u8>>);
  let mut expected: Vec<EventTuple> = Vec::new();

  // Write 4095 + 4096 + 4097 across batches, plus overwrites and txn_source tag.
  for batch_sz in [4095_u32, 4096, 4097] {
    let mut tx = store1.begin(None).await.unwrap();
    let src = if batch_sz == 4096 { 9_u64 } else { 0_u64 };
    tx.set_txn_source(src);
    let mut batch_map = BTreeMap::new();
    for i in 0..batch_sz {
      let k = format!("k:{batch_sz}:{i:05}").into_bytes();
      let v = format!("v:{batch_sz}:{i:05}").into_bytes();
      tx.put(k.clone(), v.clone()).unwrap();
      batch_map.insert(k, v);
    }
    tx.commit(&fences, None).await.unwrap();
    for (k, v) in batch_map {
      expected.push((src as u8, CdcOp::Put, k, Some(v)));
    }
  }

  // Same-key overwrite + delete_range + rollback (must produce 0 CDC events & 0 leaked intents).
  store1
    .write_batch(
      &fences,
      &[
        WriteItem {
          key: b"k:4095:00001".to_vec(),
          op: WriteOp::Put(b"overwritten-1".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: b"k:4095:00002".to_vec(),
          op: WriteOp::Put(b"overwritten-2".to_vec()),
          cond: WriteCond::None,
        },
      ],
      None,
    )
    .await
    .unwrap();
  expected.push((
    0,
    CdcOp::Put,
    b"k:4095:00001".to_vec(),
    Some(b"overwritten-1".to_vec()),
  ));
  expected.push((
    0,
    CdcOp::Put,
    b"k:4095:00002".to_vec(),
    Some(b"overwritten-2".to_vec()),
  ));

  let mut tx_rb = store1.begin(None).await.unwrap();
  tx_rb.put(b"rb:key".to_vec(), b"never".to_vec()).unwrap();
  tx_rb.rollback().await.unwrap();

  // Aborted 2PC participant prepare must also leak 0 intents and 0 CDC events.
  let s0 = store1.shard(0).unwrap();
  let p_clock = HlcClock::new(MockWallClock::new(25_000), 500).unwrap();
  let p_ts = p_clock.now().unwrap();
  participant_prepare(
    s0,
    &p_clock,
    PrepareReq {
      txn_id: 909,
      start_ts: p_ts,
      primary_key: b"abort:pk".to_vec(),
      is_primary: true,
      lock_ttl_ms: 5_000,
      item_li: vec![PrepareItem {
        key: b"abort:pk".to_vec(),
        op: WriteOp::Put(b"bad".to_vec()),
        cond: WriteCond::None,
        txn_source: 0,
        conflict_ts: p_ts,
      }],
    },
  )
  .await
  .unwrap();
  participant_abort(s0, 909, p_ts, b"abort:pk").await.unwrap();

  // delete_range on 3 keys.
  let del_cnt = store1
    .delete_range(&fences, b"k:4095:00000", b"k:4095:00003", None)
    .await
    .unwrap();
  assert_eq!(del_cnt, 3);
  for i in 0..3 {
    expected.push((
      0,
      CdcOp::Delete,
      format!("k:4095:{i:05}").into_bytes(),
      None,
    ));
  }

  // Read first half before restart, then close all engines, reopen at epoch 2, resume with cursor!
  let mut cursor = CdcCursor::ZERO;
  let mut actual = Vec::new();
  for _ in 0..500 {
    let p = store1.poll_cdc(cursor, 7, None).await.unwrap();
    assert!(p.event_li.len() <= 7);
    cursor = p.next_cursor;
    actual.extend(p.event_li);
    if !p.has_more {
      break;
    }
  }
  for idx in 0..4 {
    store1.shard(idx).unwrap().close().await.unwrap();
  }

  let store2 = open_store(&dir, 4, 2, obj.clone(), 30_000).await;
  assert_eq!(store2.durable_intent_cnt().await.unwrap(), 0);
  actual.extend(drain_all(&store2, cursor, 7).await);

  let actual_tuples: Vec<EventTuple> = actual
    .into_iter()
    .map(|e| (e.txn_source, e.op, e.key, e.val))
    .collect();
  assert_eq!(actual_tuples.len(), expected.len());
  assert_eq!(actual_tuples, expected);

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn t06_out_of_order_commits_gated_by_resolved_ts_zero_skips() {
  let dir = next_dir("ooo");
  let obj = PauseWalObj::new();
  let store = open_store(&dir, 2, 1, obj.clone(), 40_000).await;
  let k_a = (0..1024_u32)
    .map(|i| format!("k_a:{i}").into_bytes())
    .find(|k| store.shard_fence(k).unwrap().shard.0 == 1)
    .unwrap();
  let k_b = (0..1024_u32)
    .map(|i| format!("k_b:{i}").into_bytes())
    .find(|k| store.shard_fence(k).unwrap().shard.0 == 0)
    .unwrap();
  let k_after = (0..1024_u32)
    .map(|i| format!("k_after:{i}").into_bytes())
    .find(|k| store.shard_fence(k).unwrap().shard.0 == 0)
    .unwrap();
  let f_a = [store.shard_fence(&k_a).unwrap()];
  let f_b = [store.shard_fence(&k_b).unwrap()];

  // Commit A gets earlier commit_ts on Shard 1 and pauses on WAL Put (independent group_commit).
  obj.arm_pause_next_wal();
  let store_a = store.clone();
  let k_a_put = k_a.clone();
  let h_a = spawn_local(async move {
    let mut tx = store_a.begin(None).await.unwrap();
    tx.put(k_a_put, b"va".to_vec()).unwrap();
    tx.commit(&f_a, None).await.unwrap().commit_ts
  });
  obj.wait_paused().await;

  // Commit B gets later commit_ts on Shard 0 and completes WAL Put BEFORE Commit A!
  let mut tx_b = store.begin(None).await.unwrap();
  tx_b.put(k_b.clone(), b"vb".to_vec()).unwrap();
  let ts_b = tx_b.commit(&f_b, None).await.unwrap().commit_ts;

  // While Commit A is in flight, resolved_ts blocks Commit B so cursor never jumps over Commit A!
  let mid_page = store.poll_cdc(CdcCursor::ZERO, 10, None).await.unwrap();
  assert!(
    mid_page.event_li.is_empty(),
    "resolved_ts must hold back Commit B while earlier Commit A is in flight"
  );
  assert_eq!(mid_page.next_cursor, CdcCursor::ZERO);

  // Release Commit A; now both A and B appear in strict commit_ts order!
  obj.release();
  let ts_a = h_a.await.unwrap();
  assert!(ts_a < ts_b);

  let final_page = store
    .poll_cdc(mid_page.next_cursor, 10, None)
    .await
    .unwrap();
  assert_eq!(final_page.event_li.len(), 2);
  assert_eq!(final_page.event_li[0].commit_ts, ts_a);
  assert_eq!(final_page.event_li[0].key, k_a);
  assert_eq!(final_page.event_li[1].commit_ts, ts_b);
  assert_eq!(final_page.event_li[1].key, k_b);

  // Also test 2PC pending intent blocking later single-shard commit until intent commits/aborts.
  let s0 = store.shard(0).unwrap();
  let p_clock = HlcClock::new(MockWallClock::new(39_900), 500).unwrap();
  let intent_start = p_clock.now().unwrap();
  participant_prepare(
    s0,
    &p_clock,
    PrepareReq {
      txn_id: 77,
      start_ts: intent_start,
      primary_key: b"k_intent".to_vec(),
      is_primary: true,
      lock_ttl_ms: 5_000,
      item_li: vec![PrepareItem {
        key: b"k_intent".to_vec(),
        op: WriteOp::Put(b"vi".to_vec()),
        cond: WriteCond::None,
        txn_source: 0,
        conflict_ts: intent_start,
      }],
    },
  )
  .await
  .unwrap();

  let ts_after = store
    .write_batch(
      &f_b,
      &[WriteItem {
        key: k_after.clone(),
        op: WriteOp::Put(b"vafter".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .unwrap();
  assert!(ts_after > intent_start);
  let gated = store
    .poll_cdc(final_page.next_cursor, 10, None)
    .await
    .unwrap();
  assert!(gated.event_li.is_empty());

  participant_abort(s0, 77, intent_start, b"k_intent")
    .await
    .unwrap();
  let released = store
    .poll_cdc(final_page.next_cursor, 10, None)
    .await
    .unwrap();
  assert_eq!(released.event_li.len(), 1);
  assert_eq!(released.event_li[0].key, k_after);
  assert_eq!(store.durable_intent_cnt().await.unwrap(), 0);

  yield_now().await;
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn t06_expired_cursor_errors_without_advancing_and_recovers_after_restart() {
  let dir = next_dir("exp");
  let obj = MemObjStore::new();
  let store1 = open_store(&dir, 1, 1, obj.clone(), 50_000).await;
  let fence = [store1.shard_fence(b"k1").unwrap()];

  let mut ts_li = Vec::new();
  for i in 1..=5_u32 {
    let ts = store1
      .write_batch(
        &fence,
        &[WriteItem {
          key: format!("k:{i}").into_bytes(),
          op: WriteOp::Put(vec![i as u8]),
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .unwrap();
    ts_li.push(ts);
  }

  // Truncate wal/1..=2 so retained window starts at seq 3 (ts_li[2]).
  assert_eq!(
    store1
      .shard(0)
      .unwrap()
      .truncate_wal_before(3)
      .await
      .unwrap(),
    2
  );

  // ZERO and lagged cursor ts_li[0] must fail without advancing.
  assert!(store1.poll_cdc(CdcCursor::ZERO, 10, None).await.is_err());
  assert!(
    store1
      .poll_cdc(CdcCursor::new(ts_li[0], 1), 10, None)
      .await
      .is_err()
  );
  assert!(
    store1
      .poll_cdc(CdcCursor::new(ts_li[2], 0), 10, None)
      .await
      .is_err()
  );

  // Contiguous boundary cursor (ts_li[2], 1) succeeds and resumes after restart!
  let boundary = CdcCursor::new(ts_li[2], 1);
  let p1 = store1.poll_cdc(boundary, 1, None).await.unwrap();
  assert_eq!(p1.event_li.len(), 1);
  assert_eq!(p1.event_li[0].key, b"k:4");
  store1.shard(0).unwrap().close().await.unwrap();

  let store2 = open_store(&dir, 1, 2, obj, 51_000).await;
  assert!(store2.poll_cdc(CdcCursor::ZERO, 10, None).await.is_err());
  let p2 = store2.poll_cdc(p1.next_cursor, 10, None).await.unwrap();
  assert_eq!(p2.event_li.len(), 1);
  assert_eq!(p2.event_li[0].key, b"k:5");
  assert_eq!(store2.get(b"k:1", None, None).await.unwrap(), Some(vec![1]));

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn t06_same_ts_merge_cache_and_wal_cache_invalidate_on_watermark_advance() {
  use hlc_clock::HlcTs;

  let dir = next_dir("cache_inv");
  let obj = MemObjStore::new();
  let store = open_store(&dir, 4, 1, obj, 60_000).await;
  let fences = collect_fences(&store, 4);

  // Batch 1 at ts1 (seq 1 per shard).
  let ts1 = store
    .write_batch(
      &fences,
      &(0..8_u32)
        .map(|i| WriteItem {
          key: format!("b1:{i:02}").into_bytes(),
          op: WriteOp::Put(vec![1]),
          cond: WriteCond::None,
        })
        .collect::<Vec<_>>(),
      None,
    )
    .await
    .unwrap();

  // Batch 2 at same commit_ts ts2 across all 4 shards (40 keys, seq 2 per shard).
  let ts2 = store
    .write_batch(
      &fences,
      &(0..40_u32)
        .map(|i| WriteItem {
          key: format!("b2:{i:02}").into_bytes(),
          op: WriteOp::Put(vec![2]),
          cond: WriteCond::None,
        })
        .collect::<Vec<_>>(),
      None,
    )
    .await
    .unwrap();
  assert!(ts2 > ts1);

  // Batch 3 at ts3 (seq 3 per shard).
  let ts3 = store
    .write_batch(
      &fences,
      &(0..8_u32)
        .map(|i| WriteItem {
          key: format!("b3:{i:02}").into_bytes(),
          op: WriteOp::Put(vec![3]),
          cond: WriteCond::None,
        })
        .collect::<Vec<_>>(),
      None,
    )
    .await
    .unwrap();
  assert!(ts3 > ts2);

  // Paginate into the middle of ts2 (populating both ShardWalCdcCache and SameTsMergeCache).
  let p1 = store.poll_cdc(CdcCursor::ZERO, 10, None).await.unwrap();
  assert_eq!(p1.event_li.len(), 10);
  assert!(p1.has_more);
  assert_eq!(p1.next_cursor.commit_ts, ts2);

  let p2 = store.poll_cdc(p1.next_cursor, 7, None).await.unwrap();
  assert_eq!(p2.event_li.len(), 7);
  assert!(p2.has_more);
  assert_eq!(p2.next_cursor.commit_ts, ts2);
  let mid_ts2_cursor = p2.next_cursor;

  // Advance watermark on shard 0 to the WAL record for ts2: deletes ts1 while retaining ts2.
  let s0 = store.shard(0).unwrap();
  let meta1 = s0.list_wal_window_meta().await.unwrap();
  let mut s0_wm = None;
  for (first_seq, key) in &meta1.sealed_seg_li {
    if let Some(seg) = s0.read_wal_segment(*first_seq, key).await.unwrap()
      && let Some(seq) = seg
        .iter()
        .find(|r| {
          r.op_li()
            .iter()
            .any(|op| op.key.windows(3).any(|w| w == b"b2:"))
        })
        .map(|r| r.seq)
    {
      s0_wm = Some(seq);
      break;
    }
  }
  let s0_wm = s0_wm.expect("wal seq for b2");
  assert!(s0_wm >= 3);
  assert!(s0.truncate_wal_before(s0_wm).await.unwrap() >= 2);

  // Expired cursors at ZERO and ts1 must error repeatedly without advancing (ShardWalCdcCache invalidated).
  for _ in 0..3 {
    assert!(store.poll_cdc(CdcCursor::ZERO, 7, None).await.is_err());
    assert!(
      store
        .poll_cdc(CdcCursor::new(ts1, 1), 7, None)
        .await
        .is_err()
    );
  }

  // Continuing from mid_ts2_cursor invalidates SameTsMergeCache cleanly and drains remaining ts2 + ts3.
  let mut actual: Vec<(HlcTs, Vec<u8>)> = p1
    .event_li
    .into_iter()
    .chain(p2.event_li)
    .map(|e| (e.commit_ts, e.key))
    .collect();
  for ev in drain_all(&store, mid_ts2_cursor, 7).await {
    actual.push((ev.commit_ts, ev.key));
  }
  assert_eq!(actual.len(), 56);
  for pair in actual.windows(2) {
    assert!(
      pair[0] < pair[1],
      "events out of order: {:?} vs {:?}",
      pair[0],
      pair[1]
    );
  }

  // Now truncate past ts2 on shard 0: SameTsMergeCache for mid_ts2_cursor must also be invalidated.
  let meta2 = s0.list_wal_window_meta().await.unwrap();
  let mut s0_wm3 = None;
  for (first_seq, key) in &meta2.sealed_seg_li {
    if let Some(seg) = s0.read_wal_segment(*first_seq, key).await.unwrap()
      && let Some(seq) = seg
        .iter()
        .find(|r| {
          r.op_li()
            .iter()
            .any(|op| op.key.windows(3).any(|w| w == b"b3:"))
        })
        .map(|r| r.seq)
    {
      s0_wm3 = Some(seq);
      break;
    }
  }
  let s0_wm3 = s0_wm3.expect("wal seq for b3");
  assert!(s0.truncate_wal_before(s0_wm3).await.unwrap() >= 1);
  for _ in 0..3 {
    assert!(store.poll_cdc(mid_ts2_cursor, 7, None).await.is_err());
  }

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn t06_commit_ts_guard_async_cancel_and_pending_intent_no_leak() {
  use hlc_clock::HlcTs;

  let dir = next_dir("guard_cancel");
  let obj = PauseWalObj::new();
  let store = open_store(&dir, 2, 1, obj.clone(), 70_000).await;

  let k_s0 = (0..1024_u32)
    .map(|i| format!("gs0:{i}").into_bytes())
    .find(|k| store.shard_fence(k).unwrap().shard.0 == 0)
    .unwrap();
  let k_s1 = (0..1024_u32)
    .map(|i| format!("gs1:{i}").into_bytes())
    .find(|k| store.shard_fence(k).unwrap().shard.0 == 1)
    .unwrap();
  let f0 = [store.shard_fence(&k_s0).unwrap()];
  let f1 = [store.shard_fence(&k_s1).unwrap()];

  let ts_head = store
    .write_batch(
      &f0,
      &[WriteItem {
        key: k_s0.clone(),
        op: WriteOp::Put(b"head".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .unwrap();
  let head_cur = CdcCursor::new(ts_head, 1);
  assert_eq!(
    store
      .poll_cdc(CdcCursor::ZERO, 10, None)
      .await
      .unwrap()
      .next_cursor,
    head_cur
  );

  // Arm WAL pause on shard 1 during single-shard commit so CommitTsGuard is active mid-await.
  obj.arm_pause_next_wal();
  type FlagSlot = Rc<RefCell<(bool, Option<Waker>)>>;
  let cancelled: FlagSlot = Rc::new(RefCell::new((false, None)));
  let done: FlagSlot = Rc::new(RefCell::new((false, None)));
  struct FlagFut(FlagSlot);
  impl Future for FlagFut {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
      let mut s = self.0.borrow_mut();
      if s.0 {
        Poll::Ready(())
      } else {
        s.1 = Some(cx.waker().clone());
        Poll::Pending
      }
    }
  }
  let store_c = store.clone();
  let k_s1_cancel = k_s1.clone();
  let c_flag = Rc::clone(&cancelled);
  let d_flag = Rc::clone(&done);
  let _guard_task = spawn_local(async move {
    let commit_fut = async {
      let mut tx = store_c.begin(None).await.unwrap();
      tx.put(k_s1_cancel, b"cancelled_val".to_vec()).unwrap();
      tx.commit(&f1, None).await
    };
    let _ = hio::select(FlagFut(c_flag), commit_fut).await;
    let w = {
      let mut d = d_flag.borrow_mut();
      d.0 = true;
      d.1.take()
    };
    if let Some(wk) = w {
      wk.wake();
    }
  });
  obj.wait_paused().await;

  let min_inflight = store.shard(1).unwrap().min_in_flight_commit_ts();
  assert!(
    min_inflight.is_some(),
    "CommitTsGuard must be registered while commit awaits WAL"
  );

  // Commit on shard 0 at a later timestamp while shard 1's commit is paused.
  let ts_later = store
    .write_batch(
      &f0,
      &[WriteItem {
        key: k_s0.clone(),
        op: WriteOp::Put(b"later".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .unwrap();
  let (ms, log) = min_inflight.unwrap();
  assert!(ts_later > HlcTs::new(ms, log));

  // While CommitTsGuard is active, shard 0's later commit is held back without cursor advancement.
  let held = store.poll_cdc(head_cur, 10, None).await.unwrap();
  assert!(held.event_li.is_empty());
  assert_eq!(held.next_cursor, head_cur);

  // Cancel the in-flight commit future via select drop, wait for task cleanup, then release WAL mock.
  {
    let w = {
      let mut c = cancelled.borrow_mut();
      c.0 = true;
      c.1.take()
    };
    if let Some(wk) = w {
      wk.wake();
    }
  }
  FlagFut(done).await;
  obj.release();
  yield_now().await;

  // Guard must be dropped immediately with zero leak, unblocking ts_later without leaking cancelled_val.
  assert_eq!(store.shard(1).unwrap().min_in_flight_commit_ts(), None);
  let unblocked = store.poll_cdc(head_cur, 10, None).await.unwrap();
  assert_eq!(unblocked.event_li.len(), 1);
  assert_eq!(unblocked.event_li[0].key, k_s0);
  assert_eq!(
    unblocked.event_li[0].val.as_deref(),
    Some(b"later".as_slice())
  );
  assert_eq!(unblocked.event_li[0].commit_ts, ts_later);

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn t06_commit_boundary_namespace_metering_same_ts_100_by_7_and_idempotent_replay() {
  let dir = next_dir("meter");
  let obj = MemObjStore::new();
  let store = open_store(&dir, 4, 1, obj, 50_000).await;
  let meter = Rc::new(CommitUsageMeter::new());
  store.set_commit_meter(Rc::clone(&meter));
  let fences = collect_fences(&store, 4);

  // 1. Cross-shard + single-shard commits classify b't', b'm', b'o' precisely and ignore other keys.
  let mut tx = store.begin(None).await.unwrap();
  tx.put(b"t_row_01".to_vec(), b"payload_t1".to_vec())
    .unwrap(); // 8 + 10 = 18, row +1
  tx.put(b"m_cat_01".to_vec(), b"cat_m1".to_vec()).unwrap(); // 8 + 6 = 14, row +1
  tx.put(b"o_obj_01".to_vec(), b"obj_o1".to_vec()).unwrap(); // 8 + 6 = 14, row +1
  tx.put(b"z_ignored".to_vec(), b"ignored_val".to_vec())
    .unwrap(); // unclassified
  tx.commit(&fences, None).await.unwrap();

  let snap1 = meter.snapshot();
  assert_eq!(
    snap1,
    NamespaceUsageDelta {
      data_bytes: 18,
      catalog_meta_bytes: 14,
      obj_meta_bytes: 14,
      write_rows: 3,
    }
  );

  // 2. Rollback and conflict must emit zero CDC events and zero meter delta.
  let mut tx_rb = store.begin(None).await.unwrap();
  tx_rb
    .put(b"t_rb".to_vec(), b"rollback_val".to_vec())
    .unwrap();
  tx_rb
    .put(b"m_rb".to_vec(), b"rollback_meta".to_vec())
    .unwrap();
  tx_rb.rollback().await.unwrap();
  assert_eq!(meter.snapshot(), snap1);

  // 3. Overwrite & delete track signed net bytes and row deltas accurately.
  let mut tx_upd = store.begin(None).await.unwrap();
  tx_upd.put(b"t_row_01".to_vec(), b"v2".to_vec()).unwrap(); // (8+2) - 18 = -8, row 0
  tx_upd.delete(b"o_obj_01".to_vec()).unwrap(); // 0 - 14 = -14, row -1
  tx_upd.commit(&fences, None).await.unwrap();
  let snap2 = meter.snapshot();
  assert_eq!(
    snap2,
    NamespaceUsageDelta {
      data_bytes: 10,
      catalog_meta_bytes: 14,
      obj_meta_bytes: 0,
      write_rows: 2,
    }
  );

  // 4. Replaying an already-committed txn_id must leave totals invariant.
  assert!(!meter.record_commit(1, snap1));
  assert_eq!(meter.snapshot(), snap2);
  let meter2 = Rc::new(CommitUsageMeter::new());
  let d = NamespaceUsageDelta {
    data_bytes: 10,
    catalog_meta_bytes: 14,
    obj_meta_bytes: 0,
    write_rows: 2,
  };
  assert!(meter2.record_commit(42, d));
  assert!(!meter2.record_commit(42, d));
  assert_eq!(meter2.snapshot(), d);

  // 5. Same-timestamp 100 events fetched in pages of 7 + checkpoint restart with zero loss/duplication.
  let head_before = store
    .poll_cdc(CdcCursor::default(), 64, None)
    .await
    .unwrap()
    .next_cursor;
  let mut items = Vec::with_capacity(100);
  for i in 0..100_u32 {
    items.push(WriteItem {
      key: format!("t_same_{i:03}").into_bytes(),
      op: WriteOp::Put(b"val".to_vec()),
      cond: WriteCond::None,
    });
  }
  store.write_batch(&fences, &items, None).await.unwrap();
  let mut all_events = Vec::new();
  let mut cur = head_before;
  let mut first_half_cur = None;
  loop {
    let page = store.poll_cdc(cur, 7, None).await.unwrap();
    assert!(page.event_li.len() <= 7);
    all_events.extend(page.event_li);
    cur = page.next_cursor;
    if first_half_cur.is_none() && all_events.len() >= 49 {
      first_half_cur = Some((cur, all_events.len()));
    }
    if !page.has_more {
      break;
    }
  }
  assert_eq!(all_events.len(), 100);
  // Resuming from mid-stream checkpoint cursor yields exact remaining events with zero dups/gaps.
  let (resume_cur, prefix_len) = first_half_cur.unwrap();
  let tail = drain_all(&store, resume_cur, 7).await;
  assert_eq!(prefix_len + tail.len(), 100);
  assert_eq!(tail[0].key, all_events[prefix_len].key);

  let _ = fs::remove_dir_all(&dir);
}
