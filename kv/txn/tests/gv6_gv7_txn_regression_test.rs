//! Regression tests for GV6_21, GV6_55 (KV), GV6_70, GV7_12, GV7_40, and CG1_14.

#[path = "support/t06_env.rs"]
mod t06_env;

use core::{
  cell::RefCell,
  error::Error,
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{fs, path::Path, rc::Rc};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_lsm::{LsmCfg, LsmEngine, SharedWalSegCache};
use anydb_kv_txn::{
  CommitUsageMeter, IntentOp, IntentRecord, KvNamespace, LsmKvStore, MvccKeyBuf, PrepareItem,
  PrepareReq, TxnDecision, TxnRecord, TxnTrackRecord, decode_intent_record,
  decode_mvcc_val_with_source, decode_txn_record, decode_txn_track, encode_intent_record,
  encode_mvcc_key, encode_txn_record, encode_txn_track, encode_user_end, encode_user_prefix,
  participant_abort_with_gate, participant_cleanup_floor, participant_prepare_with_gate,
};
use anydb_mock_kv::MockWallClock;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{CdcCursor, CdcSource, KvErr, KvStore, KvTxn, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::{PlatDriver, buf, spawn_local};
use hio_cache::RegionCfg;
use hlc_clock::{HlcClock, HlcTs};
use t06_env::{collect_fences, next_dir, open_store};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Default)]
struct HookState {
  fail_sst_read_prefix: Option<&'static str>,
  pause_range_read_prefix: Option<&'static str>,
  pause_put_prefix: Option<&'static str>,
  pause_put_skip_cnt: usize,
  pause_get_prefix: Option<&'static str>,
  pause_skip_cnt: usize,
  paused: bool,
  entered_waker: Option<Waker>,
  release_waker: Option<Waker>,
}

#[derive(Clone, Default)]
struct HookObjStore {
  inner: MemObjStore,
  st: Rc<RefCell<HookState>>,
}

impl HookObjStore {
  fn arm_fail_next_sst_read(&self, prefix: &'static str) {
    self.st.borrow_mut().fail_sst_read_prefix = Some(prefix);
  }

  fn arm_pause_range_read(&self, prefix: &'static str) {
    let mut s = self.st.borrow_mut();
    s.pause_range_read_prefix = Some(prefix);
    s.paused = false;
    s.entered_waker = None;
    s.release_waker = None;
  }

  fn arm_pause_put(&self, prefix: &'static str, skip_cnt: usize) {
    let mut s = self.st.borrow_mut();
    s.pause_put_prefix = Some(prefix);
    s.pause_put_skip_cnt = skip_cnt;
    s.paused = false;
    s.entered_waker = None;
    s.release_waker = None;
  }

  fn arm_pause_get(&self, prefix: &'static str, skip_cnt: usize) {
    let mut s = self.st.borrow_mut();
    s.pause_get_prefix = Some(prefix);
    s.pause_skip_cnt = skip_cnt;
    s.paused = false;
    s.entered_waker = None;
    s.release_waker = None;
  }

  async fn wait_paused(&self) {
    struct WaitPaused(Rc<RefCell<HookState>>);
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

  fn wait_release(&self) -> impl Future<Output = ()> {
    struct WaitRelease(Rc<RefCell<HookState>>);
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
    WaitRelease(Rc::clone(&self.st))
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

impl ObjStreamStore for HookObjStore {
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

fn match_pause(
  slot: &mut Option<&'static str>,
  skip: &mut usize,
  paused: &mut bool,
  key: &str,
) -> bool {
  if slot.is_some_and(|pfx| key.starts_with(pfx)) {
    if *skip > 0 {
      *skip -= 1;
    } else {
      *slot = None;
      *paused = true;
      return true;
    }
  }
  false
}

impl ObjStore for HookObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let should_pause = {
      let mut s = self.st.borrow_mut();
      let mut skip = s.pause_put_skip_cnt;
      let mut slot = s.pause_put_prefix;
      let mut paused = s.paused;
      let hit = match_pause(&mut slot, &mut skip, &mut paused, key.as_str());
      s.pause_put_skip_cnt = skip;
      s.pause_put_prefix = slot;
      s.paused = paused;
      hit
    };
    if should_pause {
      if let Some(w) = self.st.borrow_mut().entered_waker.take() {
        w.wake();
      }
      self.wait_release().await;
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let (should_fail, should_pause) = {
      let mut s = self.st.borrow_mut();
      let fail = s
        .fail_sst_read_prefix
        .take_if(|pfx| key.as_str().starts_with(*pfx))
        .is_some();
      let pause = if !fail {
        let mut skip = s.pause_skip_cnt;
        let mut slot = s.pause_get_prefix;
        let mut paused = s.paused;
        let hit = match_pause(&mut slot, &mut skip, &mut paused, key.as_str());
        s.pause_skip_cnt = skip;
        s.pause_get_prefix = slot;
        s.paused = paused;
        hit
      } else {
        false
      };
      (fail, pause)
    };
    if should_fail {
      return Err(ObjErr::Backend(Box::from("injected confirm read error")));
    }
    if should_pause {
      if let Some(w) = self.st.borrow_mut().entered_waker.take() {
        w.wake();
      }
      self.wait_release().await;
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let (should_fail, should_pause) = {
      let mut s = self.st.borrow_mut();
      let fail = s
        .fail_sst_read_prefix
        .take_if(|pfx| key.as_str().starts_with(*pfx))
        .is_some();
      let mut zero = 0;
      let pause = if !fail {
        let mut slot = s.pause_range_read_prefix;
        let mut paused = s.paused;
        let hit = match_pause(&mut slot, &mut zero, &mut paused, key.as_str());
        s.pause_range_read_prefix = slot;
        s.paused = paused;
        hit
      } else {
        false
      };
      (fail, pause)
    };
    if should_fail {
      return Err(ObjErr::Backend(Box::from("injected confirm read error")));
    }
    if should_pause {
      if let Some(w) = self.st.borrow_mut().entered_waker.take() {
        w.wake();
      }
      self.wait_release().await;
    }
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

fn find_key_on_shard(
  store: &LsmKvStore<HookObjStore, MockWallClock, PlatDriver>,
  target_shard: ShardId,
  prefix: &str,
) -> TestResult<Vec<u8>> {
  for i in 0..4096_u32 {
    let key = format!("{prefix}:{i:04}").into_bytes();
    if store.shard_fence(&key)?.shard == target_shard {
      return Ok(key);
    }
  }
  Err("no key mapped to target shard".into())
}

#[hio::test]
async fn gv6_21_confirm_error_retries_and_queue_stays_bounded() -> TestResult {
  let dir = next_dir("gv6-21");
  let obj = HookObjStore::default();
  let store = open_store(&dir, 2, 1, obj.clone(), 50_000).await;
  let fences = collect_fences(&store, 2);
  let k0 = find_key_on_shard(&store, fences[0].shard, "k0")?;
  let k1 = find_key_on_shard(&store, fences[1].shard, "k1")?;

  // 1. T1 commits across two shards; transient confirm read failure keeps T1 queued without
  // poisoning the shard engine into `Uncertain`.
  let mut tx1 = store.begin(None).await?;
  tx1.put(k0.clone(), b"v1a".to_vec())?;
  tx1.put(k1.clone(), b"v1b".to_vec())?;
  let t1_res = tx1.commit(&fences, None).await?;
  assert_eq!(store.pending_confirm_cnt(), 1);

  let primary_sid = store.shard_fence(&k0.clone().min(k1.clone()))?.shard.0;
  let primary_eng = store
    .shard(primary_sid as usize)
    .ok_or("missing primary shard")?;
  while primary_eng.flush().await?.is_some() {}
  let fail_pfx: &'static str = if primary_sid == 0 {
    "shard/0/sst/"
  } else {
    "shard/1/sst/"
  };
  obj.arm_fail_next_sst_read(fail_pfx);
  let first_clean = store.cleanup_confirmed_txns(t1_res.commit_ts, None).await?;
  assert_eq!(first_clean.cleaned_cnt, 0);
  assert_eq!(
    store.pending_confirm_cnt(),
    1,
    "failed confirm must stay queued for retry instead of being swallowed"
  );

  // 2. Subsequent cleanup retries T1 and advances TXN_FLOOR_KEY past T1..T10.
  let mut last_ts = t1_res.commit_ts;
  for round in 2..=10_u32 {
    let mut tx = store.begin(None).await?;
    tx.put(k0.clone(), format!("v{round}a").into_bytes())?;
    tx.put(k1.clone(), format!("v{round}b").into_bytes())?;
    last_ts = tx.commit(&fences, None).await?.commit_ts;
  }
  let second_clean = store.cleanup_confirmed_txns(last_ts, None).await?;
  assert!(second_clean.cleaned_cnt >= 10);
  assert_eq!(store.pending_confirm_cnt(), 0);
  let s0 = store.shard(0).ok_or("missing shard 0")?;
  let floor = participant_cleanup_floor(s0)
    .await?
    .ok_or("expected persisted TXN_FLOOR_KEY")?;
  assert!(floor.safe_ts >= last_ts);

  // 3. 200 cross-shard 2PC commits without manual cleanup stay bounded below drain threshold (64).
  for round in 0..200_u32 {
    let mut tx = store.begin(None).await?;
    tx.put(k0.clone(), format!("b{round}a").into_bytes())?;
    tx.put(k1.clone(), format!("b{round}b").into_bytes())?;
    let _ = tx.commit(&fences, None).await?;
    assert!(
      store.pending_confirm_cnt() <= 64,
      "pending_confirm_q grew past bound: {}",
      store.pending_confirm_cnt()
    );
  }

  // 4. Cancelling `cleanup_confirmed_txns` mid-`.await` preserves queued confirms & releases gate.
  let mut tx_cancel = store.begin(None).await?;
  tx_cancel.put(k0.clone(), b"cancel_a".to_vec())?;
  tx_cancel.put(k1.clone(), b"cancel_b".to_vec())?;
  let cancel_ts = tx_cancel.commit(&fences, None).await?.commit_ts;
  while primary_eng.flush().await?.is_some() {}
  let queued_before_cancel = store.pending_confirm_cnt();
  assert!(queued_before_cancel > 0);
  obj.arm_pause_range_read(fail_pfx);
  {
    let mut fut = Box::pin(store.cleanup_confirmed_txns(cancel_ts, None));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
      fut.as_mut().poll(&mut cx).is_pending(),
      "expected range_read pause inside confirm drain"
    );
    drop(fut);
    obj.release();
    assert_eq!(
      store.pending_confirm_cnt(),
      queued_before_cancel,
      "cancelled drain must not lose queued confirmation entries"
    );
  }
  let post_cancel = store.cleanup_confirmed_txns(cancel_ts, None).await?;
  assert!(post_cancel.cleaned_cnt >= 1);
  assert_eq!(store.pending_confirm_cnt(), 0);
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[hio::test]
async fn gv6_70_poll_cdc_halts_when_refill_lowers_resolved_ts() -> TestResult {
  run_gv6_70_case("gv6-70", 63, 777, false).await?;
  run_gv6_70_case("gv6-70-empty-out", 64, 778, true).await?;
  Ok(())
}

async fn run_gv6_70_case(
  tag: &str,
  skip_seq: u32,
  blk_txn_id: u64,
  abort_and_verify: bool,
) -> TestResult {
  let dir = next_dir(tag);
  let obj = HookObjStore::default();
  let clock = HlcClock::new(MockWallClock::new(10_000), 500)?;
  let driver = hio::try_current_driver().ok_or("missing hio driver")?;
  let mut shards = Vec::new();
  for sid in 0..2_u64 {
    let cache_dir = dir.join(format!("c{sid}"));
    let disk = open_region_cache_test(driver.clone(), &cache_dir).await?;
    let mut cfg = LsmCfg::mvcc(sid, Epoch(1));
    cfg.wal_seg_cache = Some(SharedWalSegCache::new(1));
    shards.push(LsmEngine::open(cfg, obj.clone(), disk).await?);
  }
  let store = LsmKvStore::new(clock, shards, 1)?;
  let fences = collect_fences(&store, 2);
  let s0_id = ShardId(0);
  let s1_id = ShardId(1);
  // Seed 65 keys at `t0` in `wal/1` so initial `chunk=64` stops inside `wal/1` without caching `wal/2`.
  let mut keys_s0 = Vec::with_capacity(65);
  for i in 0..4096_u32 {
    let key = format!("cdc0:{i:04}").into_bytes();
    if store.shard_fence(&key)?.shard == s0_id {
      keys_s0.push(key);
      if keys_s0.len() == 65 {
        break;
      }
    }
  }
  assert_eq!(keys_s0.len(), 65);
  let k0 = keys_s0[0].clone();
  let k1 = find_key_on_shard(&store, s1_id, "cdc1")?;

  // Commit 65 keys at commit_ts = T0 in wal/1, then 6 single-key commits in wal/2..wal/7 on shard 0.
  let batch_t0: Vec<WriteItem> = keys_s0
    .iter()
    .map(|key| WriteItem {
      key: key.clone(),
      op: WriteOp::Put(vec![b'a']),
      cond: WriteCond::None,
    })
    .collect();
  let t0 = store.write_batch(&fences, &batch_t0, None).await?;
  let s0 = store.shard(0).ok_or("missing shard 0")?;
  let _ = s0.flush_wal().await?;
  let mut expected_post_t0 = vec![t0];
  for idx in 0..6_u32 {
    let mut tx_more = store.begin(None).await?;
    tx_more.put(k0.clone(), format!("more{idx}").into_bytes())?;
    let t_more = tx_more.commit(&fences, None).await?.commit_ts;
    assert!(t_more > t0);
    expected_post_t0.push(t_more);
    let _ = s0.flush_wal().await?;
  }

  let mut tx1 = store.begin(None).await?;
  tx1.put(k1.clone(), b"s1".to_vec())?;
  let t_s1 = tx1.commit(&fences, None).await?.commit_ts;
  expected_post_t0.push(t_s1);
  let s1 = store.shard(1).ok_or("missing shard 1")?;
  let _ = s1.flush_wal().await?;

  // Refilling shard 0 after `wal/1` re-reads evicted `wal/2` while an earlier intent is prepared.
  obj.arm_pause_get("shard/0/wal/00000000000000000002", 1);
  let after = CdcCursor::new(t0, skip_seq);
  let store_poll = store.clone();
  let poll_task = spawn_local(async move { store_poll.poll_cdc(after, 4, None).await });
  obj.wait_paused().await;

  let old_start = HlcTs::new(t0.physical_ms.saturating_sub(50), 1);
  let p_clock = HlcClock::new(MockWallClock::new(t0.physical_ms.saturating_sub(40)), 500)?;
  let intent_key = find_key_on_shard(&store, s0_id, "blk")?;
  let _ = participant_prepare_with_gate(
    s0,
    &p_clock,
    PrepareReq {
      txn_id: blk_txn_id,
      start_ts: old_start,
      primary_key: intent_key.clone(),
      is_primary: true,
      lock_ttl_ms: 5_000,
      item_li: vec![PrepareItem {
        key: intent_key.clone(),
        op: WriteOp::Put(b"pending".to_vec()),
        cond: WriteCond::None,
        txn_source: 0,
        conflict_ts: old_start,
      }],
    },
    store.key_gates(),
  )
  .await?;
  obj.release();

  let page = poll_task.await??;
  assert!(
    page.event_li.is_empty(),
    "must not emit events above regressed min_resolved, got {:?}",
    page.event_li
  );
  assert_eq!(page.next_cursor, after);
  if abort_and_verify {
    assert!(!page.has_more);
    participant_abort_with_gate(s0, blk_txn_id, old_start, &intent_key, store.key_gates()).await?;
    let _ = s0.flush_wal().await?;
    let mut emitted_ts = Vec::new();
    let mut cursor = after;
    loop {
      let p = store.poll_cdc(cursor, 64, None).await?;
      for ev in &p.event_li {
        emitted_ts.push(ev.commit_ts);
      }
      cursor = p.next_cursor;
      if !p.has_more {
        break;
      }
    }
    expected_post_t0.sort();
    assert_eq!(emitted_ts, expected_post_t0);
  }
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

async fn open_region_cache_test(
  driver: Rc<PlatDriver>,
  dir: &Path,
) -> TestResult<HybridCache<PlatDriver>> {
  let _ = fs::create_dir_all(dir);
  let disk = open_region_cache(driver, RegionCfg::new(dir, 2, 4 * buf::io_align() as u64)).await?;
  Ok(HybridCache::new(512 * 1024, disk))
}

#[hio::test]
async fn gv6_55_and_gv7_12_store_meter_txn_source_and_delete_range() -> TestResult {
  let dir = next_dir("gv6-55-7-12");
  let obj = HookObjStore::default();
  let store = open_store(&dir, 2, 1, obj.clone(), 70_000).await;
  let fences = collect_fences(&store, 2);
  let meter = Rc::new(CommitUsageMeter::new());
  store.set_commit_meter(Rc::clone(&meter));

  // Force keys across two distinct shards with metered `b't'` and `b'm'` namespaces.
  assert_ne!(fences[0].shard, fences[1].shard);
  let k_a = find_key_on_shard(&store, fences[0].shard, "t")?;
  let k_b = find_key_on_shard(&store, fences[1].shard, "m")?;
  assert_eq!(KvNamespace::from_key(&k_a), Some(KvNamespace::TableData));
  assert_eq!(KvNamespace::from_key(&k_b), Some(KvNamespace::CatalogMeta));
  let _ = store
    .write_batch(
      &fences,
      &[
        WriteItem {
          key: k_a.clone(),
          op: WriteOp::Put(vec![1; 10]),
          cond: WriteCond::None,
        },
        WriteItem {
          key: k_b.clone(),
          op: WriteOp::Put(vec![2; 20]),
          cond: WriteCond::None,
        },
      ],
      None,
    )
    .await?;
  let delta = meter.snapshot();
  assert_eq!(delta.data_bytes, (k_a.len() + 10) as i64);
  assert_eq!(delta.catalog_meta_bytes, (k_b.len() + 20) as i64);
  assert_eq!(delta.obj_meta_bytes, 0);
  assert_eq!(delta.write_rows, 2);

  // GV7_12: out-of-range txn_source (> u8::MAX) must fail instead of truncating 256 -> 0.
  let mut bad_tx = store.begin(None).await?;
  bad_tx.set_txn_source(256);
  bad_tx.put(k_a.clone(), b"loop".to_vec())?;
  let err = bad_tx
    .commit(&fences, None)
    .await
    .err()
    .ok_or("txn_source=256 must be rejected")?;
  assert_eq!(err, KvErr::InvalidRange);

  // GV6_55: multi-page delete_range re-checks `start` shard epoch before every page commit.
  let start_fence = store.shard_fence(b"dz:")?;
  let start_sid = start_fence.shard;
  let other_sid = fences
    .iter()
    .find(|f| f.shard != start_sid)
    .ok_or("expected second shard")?
    .shard;
  let mut page1_keys = Vec::with_capacity(1024);
  for i in 0..8192_u32 {
    let key = format!("dz:a:{i:05}").into_bytes();
    if store.shard_fence(&key)?.shard == start_sid {
      page1_keys.push(key);
      if page1_keys.len() == 1024 {
        break;
      }
    }
  }
  assert_eq!(page1_keys.len(), 1024);
  let mut page2_keys = Vec::with_capacity(32);
  for i in 0..1024_u32 {
    let key = format!("dz:b:{i:05}").into_bytes();
    if store.shard_fence(&key)?.shard == other_sid {
      page2_keys.push(key);
      if page2_keys.len() == 32 {
        break;
      }
    }
  }
  assert_eq!(page2_keys.len(), 32);

  let mut bulk = Vec::with_capacity(page1_keys.len() + page2_keys.len());
  for key in page1_keys.iter().chain(page2_keys.iter()) {
    bulk.push(WriteItem {
      key: key.clone(),
      op: WriteOp::Put(b"x".to_vec()),
      cond: WriteCond::None,
    });
  }
  let _ = store.write_batch(&fences, &bulk, None).await?;

  let wal_pfx: &'static str = if start_sid.0 == 0 {
    "shard/0/wal/"
  } else {
    "shard/1/wal/"
  };
  obj.arm_pause_put(wal_pfx, 0);
  let store_dr = store.clone();
  let dr_task = spawn_local(async move {
    store_dr
      .delete_range(&[start_fence], b"dz:", b"dz;", None)
      .await
  });
  obj.wait_paused().await;
  let bumped_epoch = Epoch::new(start_fence.epoch.0.saturating_add(1));
  store.set_shard_epoch(start_sid, bumped_epoch)?;
  obj.release();

  let dr_err = dr_task
    .await?
    .err()
    .ok_or("page 2 must fail with StaleEpoch after start shard epoch bump")?;
  assert_eq!(
    dr_err,
    KvErr::StaleEpoch {
      expected: bumped_epoch,
      actual: start_fence.epoch,
    }
  );
  // Page 1 deleted its 1024 keys, while page 2 keys on the other shard remain untouched.
  assert!(store.get(&page1_keys[0], None, None).await?.is_none());
  assert!(store.get(&page2_keys[0], None, None).await?.is_some());
  assert!(store.get(&page2_keys[31], None, None).await?.is_some());

  let new_start_fence = store.shard_fence(b"dz:")?;
  let remaining_deleted = store
    .delete_range(&[new_start_fence], b"dz:", b"dz;", None)
    .await?;
  assert_eq!(remaining_deleted, 32);
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[test]
fn gv7_12_gv7_40_cg1_14_codec_and_mvcc_key_buf_invariants() -> TestResult {
  // GV7_12: sourced MVCC value tags with src == 0 are non-canonical and must be rejected.
  assert_eq!(decode_mvcc_val_with_source(&[0x00, 0x02]), None);
  assert_eq!(decode_mvcc_val_with_source(&[b'x', 0x00, 0x03]), None);
  assert_eq!(
    decode_mvcc_val_with_source(&[b'x', 0x01]),
    Some((Some(b"x".as_slice()), 0))
  );

  // GV7_40: TxnRecord decision/timestamp/key order invariants.
  let base_rec = TxnRecord {
    txn_id: 11,
    start_ts: HlcTs::new(100, 2),
    primary_key: b"a".to_vec(),
    is_primary: true,
    decision: TxnDecision::Committed {
      commit_ts: HlcTs::new(101, 0),
    },
    key_li: vec![b"a".to_vec(), b"b".to_vec()],
  };
  let mut raw_txn = encode_txn_record(&base_rec)?;
  assert_eq!(decode_txn_record(&raw_txn)?, base_rec);

  // Corrupt DEC_COMMITTED to commit_ts == start_ts (offsets: commit_log 8..12, commit_ms 36..44).
  raw_txn[8..12].copy_from_slice(&2_u32.to_le_bytes());
  raw_txn[36..44].copy_from_slice(&100_u64.to_le_bytes());
  assert!(decode_txn_record(&raw_txn).is_err());

  // Corrupt DEC_PENDING with non-zero commit_ms.
  let pending_rec = TxnRecord {
    decision: TxnDecision::Pending,
    ..base_rec.clone()
  };
  let mut raw_pending = encode_txn_record(&pending_rec)?;
  raw_pending[36..44].copy_from_slice(&1_u64.to_le_bytes());
  assert!(decode_txn_record(&raw_pending).is_err());

  // Unsorted key_li rejected on encode and decode.
  let unsorted_rec = TxnRecord {
    key_li: vec![b"b".to_vec(), b"a".to_vec()],
    ..base_rec
  };
  assert!(encode_txn_record(&unsorted_rec).is_err());

  // Unsorted pending_shard_li rejected on encode and decode.
  let track_ok = TxnTrackRecord {
    txn_id: 1,
    start_ts: HlcTs::new(10, 0),
    min_wal_seq: 1,
    pending_shard_li: vec![1, 2],
  };
  let mut track_raw = encode_txn_track(&track_ok)?;
  track_raw[34..42].copy_from_slice(&2_u64.to_le_bytes());
  track_raw[42..50].copy_from_slice(&1_u64.to_le_bytes());
  assert!(decode_txn_track(&track_raw).is_err());

  // Non-inline short Put with FLAG_PK_IN_TXN must be rejected.
  let mut intent_raw = encode_intent_record(&IntentRecord {
    txn_id: 1,
    start_ts: HlcTs::new(10, 0),
    primary_key: Vec::new(),
    op: IntentOp::Put(b"ab".to_vec()),
    txn_source: 0,
    expire_ms: 99,
  })?;
  intent_raw[2] |= 1 << 2; // FLAG_PK_IN_TXN without FLAG_INLINE_VAL
  assert!(decode_intent_record(&intent_raw).is_err());

  // CG1_14: MvccKeyBuf stack/heap boundary parity.
  let ts = HlcTs::new(500, 3);
  for key in [vec![b'k'; 51], vec![b'k'; 52]] {
    assert_eq!(
      MvccKeyBuf::user_prefix(&key).as_slice(),
      encode_user_prefix(&key)
    );
    assert_eq!(MvccKeyBuf::user_end(&key).as_slice(), encode_user_end(&key));
    assert_eq!(
      MvccKeyBuf::mvcc_key(&key, ts).as_slice(),
      encode_mvcc_key(&key, ts)
    );
  }
  Ok(())
}
