//! Regression tests for `poll_shard_cdc_cached` when `sealed_seg_li.len() > MAX_WAL_SEG_SUMMARIES`.

use core::{
  cell::{Cell, RefCell},
  fmt::Debug,
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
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
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, SharedWalSegCache};
use anydb_kv_txn::{
  KeyGateMgr, PrepareItem, PrepareReq, ShardWalCdcCache, encode_mvcc_key, encode_mvcc_val,
  participant_abort_with_gate, participant_prepare_with_gate, poll_shard_cdc_cached,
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
use hio_exec::{Either, select};
use hlc_clock::{HlcClock, HlcTs};

const MAX_WAL_SEG_SUMMARIES_BOUND: u64 = 16_384;
const EVICTED_SEG_CNT: u64 = 32;
const INITIAL_SEG_CNT: u64 = MAX_WAL_SEG_SUMMARIES_BOUND + EVICTED_SEG_CNT;
const TS_BASE_MS: u64 = 10_000;

struct TempDir(PathBuf);

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn next_dir(tag: &str) -> TempDir {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-txn-cdc-evicted-{tag}-{}-{nonce}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  TempDir(dir)
}

#[derive(Default)]
struct WalGetGate {
  pause_at: Option<usize>,
  triggered: bool,
  waker: Option<Waker>,
}

struct PendingForever;

impl Future for PendingForever {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
    Poll::Pending
  }
}

struct GateTriggeredFut(Rc<RefCell<WalGetGate>>);

impl Future for GateTriggeredFut {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let mut g = self.0.borrow_mut();
    if g.triggered {
      Poll::Ready(())
    } else {
      g.waker = Some(cx.waker().clone());
      Poll::Pending
    }
  }
}

#[derive(Clone, Default)]
struct MeteredObjStore {
  inner: MemObjStore,
  wal_get_cnt: Rc<Cell<usize>>,
  wal_get_gate: Rc<RefCell<WalGetGate>>,
}

impl MeteredObjStore {
  fn arm_wal_get_cancel_at(&self, threshold: usize) {
    let mut g = self.wal_get_gate.borrow_mut();
    g.pause_at = Some(threshold);
    g.triggered = false;
    g.waker = None;
  }

  fn disarm_wal_get_gate(&self) {
    let mut g = self.wal_get_gate.borrow_mut();
    g.pause_at = None;
    g.triggered = false;
    g.waker = None;
  }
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
      let should_pend = {
        let mut g = self.wal_get_gate.borrow_mut();
        if g.triggered {
          true
        } else if g
          .pause_at
          .is_some_and(|limit| self.wal_get_cnt.get() + 1 >= limit)
        {
          self.wal_get_cnt.set(self.wal_get_cnt.get() + 1);
          g.triggered = true;
          if let Some(wk) = g.waker.take() {
            wk.wake();
          }
          true
        } else {
          self.wal_get_cnt.set(self.wal_get_cnt.get() + 1);
          false
        }
      };
      if should_pend {
        PendingForever.await;
      }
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

fn check_true(cond: bool, msg: &str) -> Result<(), String> {
  if cond { Ok(()) } else { Err(msg.to_owned()) }
}

fn check_eq<T: PartialEq + Debug>(got: &T, expected: &T, ctx: &str) -> Result<(), String> {
  if got == expected {
    Ok(())
  } else {
    Err(format!("{ctx}: got {got:?}, expected {expected:?}"))
  }
}

fn ts_for(seq: u64) -> HlcTs {
  HlcTs::new(TS_BASE_MS + seq, 0)
}

fn key_for(seq: u64) -> Vec<u8> {
  format!("k:{seq:05}").into_bytes()
}

fn val_for(seq: u64) -> Vec<u8> {
  seq.to_le_bytes().to_vec()
}

async fn open_metered_lsm(
  dir: &Path,
  shard_id: u64,
  obj: MeteredObjStore,
) -> Result<LsmEngine<MeteredObjStore, PlatDriver>, String> {
  let driver = try_current_driver().ok_or_else(|| "missing active hio driver".to_owned())?;
  let disk = open_region_cache(driver, RegionCfg::new(dir, 2, 4 * io_align() as u64))
    .await
    .map_err(|e| format!("open_region_cache: {e:?}"))?;
  let cache = HybridCache::new(512 * 1024, disk);
  let mut cfg = LsmCfg::mvcc(shard_id, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  // Disable LsmEngine's S3-FIFO WAL cache so every `read_wal_segment` call hits `MeteredObjStore::get`.
  cfg.wal_seg_cache = Some(SharedWalSegCache::new(1));
  LsmEngine::open(cfg, obj, cache)
    .await
    .map_err(|e| format!("open lsm engine: {e:?}"))
}

async fn seal_mvcc_puts(
  eng: &LsmEngine<MeteredObjStore, PlatDriver>,
  start_seq: u64,
  count: u64,
) -> Result<(), String> {
  for offset in 0..count {
    let seq = start_seq + offset;
    let op = WalOp::put(
      encode_mvcc_key(&key_for(seq), ts_for(seq)),
      encode_mvcc_val(&WriteOp::Put(val_for(seq))),
    );
    let wrote_seq = eng
      .write_batch(vec![op], None)
      .await
      .map_err(|e| format!("write_batch seq={seq}: {e:?}"))?;
    check_eq(&wrote_seq, &seq, "write_batch seq")?;
    let flushed = eng
      .flush_wal()
      .await
      .map_err(|e| format!("flush_wal seq={seq}: {e:?}"))?;
    check_eq(&flushed, &Some(seq), "flush_wal seq")?;
  }
  Ok(())
}

fn verify_events(events: &[CdcEvent], start_seq: u64, ctx: &str) -> Result<(), String> {
  for (idx, ev) in events.iter().enumerate() {
    let seq = start_seq + idx as u64;
    check_eq(&ev.op, &CdcOp::Put, ctx)?;
    check_eq(&ev.commit_ts, &ts_for(seq), ctx)?;
    check_eq(&ev.key, &key_for(seq), ctx)?;
    let expected_val = Some(val_for(seq));
    check_eq(&ev.val, &expected_val, ctx)?;
  }
  Ok(())
}

#[hio::test]
async fn cdc_evicted_prefix_cold_incremental_and_lagging_polls() -> Result<(), String> {
  let dir = next_dir("main");
  let obj = MeteredObjStore::default();
  let eng = open_metered_lsm(&dir.0, 0, obj.clone()).await?;
  let idle_ts = HlcTs::new(u64::MAX, u32::MAX);

  seal_mvcc_puts(&eng, 1, INITIAL_SEG_CNT).await?;
  let meta = eng
    .list_wal_window_meta()
    .await
    .map_err(|e| format!("list_wal_window_meta: {e:?}"))?;
  check_eq(
    &meta.sealed_seg_li.len(),
    &(INITIAL_SEG_CNT as usize),
    "initial sealed segment count",
  )?;
  check_true(meta.pending_li.is_empty(), "pending_li must be empty")?;
  check_true(!meta.has_prefix_gap, "unexpected prefix gap")?;

  // 1. Cold poll from `CdcCursor::ZERO`: drain across evicted prefix into retained tail without gaps or dups.
  let cache = RefCell::new(ShardWalCdcCache::new());
  let mut cur = CdcCursor::ZERO;
  let mut drained = Vec::with_capacity(INITIAL_SEG_CNT as usize);

  for page_idx in 0..3_u64 {
    let p = poll_shard_cdc_cached(&eng, &cache, cur, 12, false)
      .await
      .map_err(|e| format!("cold prefix page {page_idx}: {e:?}"))?;
    check_eq(&p.resolved_ts, &idle_ts, "cold prefix resolved_ts")?;
    check_true(p.page.has_more, "cold prefix page must have more")?;
    check_eq(&p.page.event_li.len(), &12_usize, "cold prefix page len")?;
    cur = p.page.next_cursor;
    drained.extend(p.page.event_li);
  }

  loop {
    let p = poll_shard_cdc_cached(&eng, &cache, cur, 4_096, false)
      .await
      .map_err(|e| format!("cold tail drain: {e:?}"))?;
    check_eq(&p.resolved_ts, &idle_ts, "cold tail resolved_ts")?;
    cur = p.page.next_cursor;
    drained.extend(p.page.event_li);
    if !p.page.has_more {
      break;
    }
  }

  check_eq(
    &drained.len(),
    &(INITIAL_SEG_CNT as usize),
    "total cold drained events",
  )?;
  verify_events(&drained, 1, "cold incremental drain")?;
  check_eq(
    &cur,
    &CdcCursor::new(ts_for(INITIAL_SEG_CNT), 1),
    "tail cursor after cold drain",
  )?;
  check_true(
    cache.borrow().seg_summary(1).is_none(),
    "seg 1 must be evicted from summary window",
  )?;
  check_true(
    cache.borrow().seg_summary(EVICTED_SEG_CNT).is_none(),
    "seg 32 must be evicted from summary window",
  )?;
  check_true(
    cache.borrow().seg_summary(EVICTED_SEG_CNT + 1).is_some(),
    "seg 33 must remain in summary window",
  )?;
  check_true(
    cache.borrow().seg_summary(INITIAL_SEG_CNT).is_some(),
    "tail seg must remain in summary window",
  )?;

  let fresh_cache = RefCell::new(ShardWalCdcCache::new());
  let full = poll_shard_cdc_cached(&eng, &fresh_cache, CdcCursor::ZERO, 20_000, false)
    .await
    .map_err(|e| format!("cold single-shot drain: {e:?}"))?;
  check_true(!full.page.has_more, "single-shot drain must reach tail")?;
  check_eq(&full.resolved_ts, &idle_ts, "single-shot resolved_ts")?;
  check_eq(
    &full.page.event_li.len(),
    &(INITIAL_SEG_CNT as usize),
    "single-shot event count",
  )?;
  verify_events(&full.page.event_li, 1, "cold single-shot drain")?;

  // 2. Steady-state incremental polls: 0 gets when caught up, <= 1 get per new sealed segment.
  let gets_caught_up = obj.wal_get_cnt.get();
  for idx in 0..5_usize {
    let empty_page = poll_shard_cdc_cached(&eng, &cache, cur, 64, false)
      .await
      .map_err(|e| format!("caught-up poll {idx}: {e:?}"))?;
    check_true(
      empty_page.page.event_li.is_empty(),
      "caught-up poll must return 0 events",
    )?;
    check_true(
      !empty_page.page.has_more,
      "caught-up poll must set has_more=false",
    )?;
    check_eq(&empty_page.page.next_cursor, &cur, "caught-up cursor")?;
    check_eq(&empty_page.resolved_ts, &idle_ts, "caught-up resolved_ts")?;
  }
  check_eq(
    &obj.wal_get_cnt.get(),
    &gets_caught_up,
    "caught-up polls must perform 0 WAL object gets",
  )?;

  for step in 1..=2_u64 {
    let new_seq = INITIAL_SEG_CNT + step;
    seal_mvcc_puts(&eng, new_seq, 1).await?;

    let gets_before = obj.wal_get_cnt.get();
    let p_new = poll_shard_cdc_cached(&eng, &cache, cur, 64, false)
      .await
      .map_err(|e| format!("incremental poll seq={new_seq}: {e:?}"))?;
    let gets_delta = obj.wal_get_cnt.get().saturating_sub(gets_before);
    check_true(
      gets_delta <= 1,
      &format!("expected <= 1 WAL object get for 1 new segment, got {gets_delta}"),
    )?;
    check_eq(
      &p_new.page.event_li.len(),
      &1_usize,
      "incremental single-seg event len",
    )?;
    check_true(
      !p_new.page.has_more,
      "incremental single-seg must set has_more=false",
    )?;
    check_eq(&p_new.resolved_ts, &idle_ts, "incremental resolved_ts")?;
    verify_events(&p_new.page.event_li, new_seq, "incremental single-seg")?;
    check_true(
      cache.borrow().seg_summary(EVICTED_SEG_CNT + step).is_none(),
      "oldest tail summary must evict when new segment arrives",
    )?;
    check_true(
      cache.borrow().seg_summary(new_seq).is_some(),
      "new segment summary must enter cache",
    )?;

    cur = p_new.page.next_cursor;
    let gets_after_tail = obj.wal_get_cnt.get();
    for idx in 0..3_usize {
      let empty_page = poll_shard_cdc_cached(&eng, &cache, cur, 64, false)
        .await
        .map_err(|e| format!("post-step caught-up poll {idx}: {e:?}"))?;
      check_true(
        empty_page.page.event_li.is_empty(),
        "post-step caught-up must be empty",
      )?;
      check_eq(
        &empty_page.page.next_cursor,
        &cur,
        "post-step caught-up cursor",
      )?;
    }
    check_eq(
      &obj.wal_get_cnt.get(),
      &gets_after_tail,
      "post-step caught-up polls must perform 0 WAL object gets",
    )?;
  }

  // 3. Lagging/historical polls (`after.commit_ts <= evicted.max_ts`) return evicted events and exact `resolved_ts`.
  let p_hist = poll_shard_cdc_cached(&eng, &cache, CdcCursor::new(ts_for(10), 1), 16, false)
    .await
    .map_err(|e| format!("historical poll < evicted.max_ts: {e:?}"))?;
  check_eq(&p_hist.resolved_ts, &idle_ts, "historical resolved_ts")?;
  check_true(p_hist.page.has_more, "historical poll must have more")?;
  check_eq(
    &p_hist.page.event_li.len(),
    &16_usize,
    "historical page len",
  )?;
  verify_events(
    &p_hist.page.event_li,
    11,
    "historical poll < evicted.max_ts",
  )?;

  let evicted_max_seq = EVICTED_SEG_CNT + 2;
  let eq_cursor = CdcCursor::new(ts_for(evicted_max_seq), 1);
  let p_eq_inc = poll_shard_cdc_cached(&eng, &cache, eq_cursor, 4, true)
    .await
    .map_err(|e| format!("historical boundary include_same_ts=true: {e:?}"))?;
  check_eq(&p_eq_inc.resolved_ts, &idle_ts, "boundary inc resolved_ts")?;
  check_true(p_eq_inc.page.has_more, "boundary inc must have more")?;
  check_eq(&p_eq_inc.page.event_li.len(), &4_usize, "boundary inc len")?;
  verify_events(
    &p_eq_inc.page.event_li,
    evicted_max_seq,
    "historical boundary include_same_ts=true",
  )?;

  let p_eq_exc = poll_shard_cdc_cached(&eng, &cache, eq_cursor, 4, false)
    .await
    .map_err(|e| format!("historical boundary include_same_ts=false: {e:?}"))?;
  check_eq(&p_eq_exc.resolved_ts, &idle_ts, "boundary exc resolved_ts")?;
  check_true(p_eq_exc.page.has_more, "boundary exc must have more")?;
  check_eq(&p_eq_exc.page.event_li.len(), &4_usize, "boundary exc len")?;
  verify_events(
    &p_eq_exc.page.event_li,
    evicted_max_seq + 1,
    "historical boundary include_same_ts=false",
  )?;

  // Verify active 2PC intent clamps `resolved_ts` accurately while polling an evicted cursor.
  let intent_ts = ts_for(20);
  let clock = HlcClock::new(MockWallClock::new(intent_ts.physical_ms), 500)
    .map_err(|e| format!("clock init: {e:?}"))?;
  let gates = KeyGateMgr::new();
  participant_prepare_with_gate(
    &eng,
    &clock,
    PrepareReq {
      txn_id: 99,
      start_ts: intent_ts,
      primary_key: b"intent_evicted_guard".to_vec(),
      is_primary: true,
      lock_ttl_ms: 60_000,
      item_li: vec![PrepareItem {
        key: b"intent_evicted_guard".to_vec(),
        op: WriteOp::Put(b"guard".to_vec()),
        cond: WriteCond::None,
        txn_source: 0,
        conflict_ts: intent_ts,
      }],
    },
    &gates,
  )
  .await
  .map_err(|e| format!("prepare intent: {e:?}"))?;

  let p_clamped = poll_shard_cdc_cached(&eng, &cache, CdcCursor::new(ts_for(10), 1), 32, false)
    .await
    .map_err(|e| format!("historical poll clamped by intent: {e:?}"))?;
  check_eq(
    &p_clamped.resolved_ts,
    &intent_ts,
    "clamped historical resolved_ts",
  )?;
  check_true(
    !p_clamped.page.has_more,
    "clamped historical poll must stop at resolved_ts",
  )?;
  check_eq(
    &p_clamped.page.event_li.len(),
    &10_usize,
    "clamped historical event len",
  )?;
  verify_events(&p_clamped.page.event_li, 11, "historical clamped by intent")?;

  participant_abort_with_gate(&eng, 99, intent_ts, b"intent_evicted_guard", &gates)
    .await
    .map_err(|e| format!("abort intent: {e:?}"))?;

  let p_unclamped = poll_shard_cdc_cached(&eng, &cache, CdcCursor::new(ts_for(10), 1), 32, false)
    .await
    .map_err(|e| format!("historical poll after abort: {e:?}"))?;
  check_eq(
    &p_unclamped.resolved_ts,
    &idle_ts,
    "unclamped historical resolved_ts",
  )?;
  check_true(
    p_unclamped.page.has_more,
    "unclamped historical poll must have more",
  )?;
  check_eq(
    &p_unclamped.page.event_li.len(),
    &32_usize,
    "unclamped historical event len",
  )?;
  verify_events(
    &p_unclamped.page.event_li,
    11,
    "historical after intent abort",
  )?;

  eng
    .close()
    .await
    .map_err(|e| format!("close lsm engine: {e:?}"))?;
  Ok(())
}

#[hio::test]
async fn cdc_staged_summaries_resume_after_wave_cancel() -> Result<(), String> {
  const RESUME_SEG_CNT: u64 = 96;

  let dir = next_dir("staged-resume");
  let obj = MeteredObjStore::default();
  let eng = open_metered_lsm(&dir.0, 1, obj.clone()).await?;
  let idle_ts = HlcTs::new(u64::MAX, u32::MAX);

  seal_mvcc_puts(&eng, 1, RESUME_SEG_CNT).await?;
  let meta = eng
    .list_wal_window_meta()
    .await
    .map_err(|e| format!("list_wal_window_meta: {e:?}"))?;
  check_eq(
    &meta.sealed_seg_li.len(),
    &(RESUME_SEG_CNT as usize),
    "resume test sealed segment count",
  )?;

  // Cursor positioned strictly between batch 1 (`seq=32`) and batch 2 (`seq=33`).
  let after_batch1 = CdcCursor::new(HlcTs::new(TS_BASE_MS + 32, 1), 0);
  let cache = RefCell::new(ShardWalCdcCache::new());

  // Cancel initial poll on the 40th WAL get (batch 1 of 32 is staged; batch 2 is mid-flight).
  obj.arm_wal_get_cancel_at(40);
  let cancel_fut = GateTriggeredFut(Rc::clone(&obj.wal_get_gate));
  let poll_fut = poll_shard_cdc_cached(&eng, &cache, after_batch1, 200, false);
  let cancelled = matches!(select(cancel_fut, poll_fut).await, Either::Left(()));
  check_true(cancelled, "initial poll must cancel via select gate")?;
  check_eq(
    &obj.wal_get_cnt.get(),
    &40_usize,
    "wal get count at wave cancellation",
  )?;
  obj.disarm_wal_get_gate();

  // Re-run with the same cache: staged batch 1 (32 segs) is reused without re-reading ObjStore.
  let gets_before_retry = obj.wal_get_cnt.get();
  let p_retry = poll_shard_cdc_cached(&eng, &cache, after_batch1, 200, false)
    .await
    .map_err(|e| format!("resumed poll after wave cancel: {e:?}"))?;
  let retry_gets = obj.wal_get_cnt.get().saturating_sub(gets_before_retry);
  check_eq(
    &retry_gets,
    &64_usize,
    "retry must skip batch 1 (32 staged segs) and read only remaining 64 segs",
  )?;
  check_eq(&p_retry.resolved_ts, &idle_ts, "resumed resolved_ts")?;
  check_true(!p_retry.page.has_more, "resumed poll must reach tail")?;
  check_eq(
    &p_retry.page.event_li.len(),
    &64_usize,
    "resumed poll event count",
  )?;
  verify_events(&p_retry.page.event_li, 33, "resumed poll after cancel")?;

  let tail_cur = p_retry.page.next_cursor;
  check_eq(
    &tail_cur,
    &CdcCursor::new(ts_for(RESUME_SEG_CNT), 1),
    "resumed poll tail cursor",
  )?;
  check_true(
    cache.borrow().seg_summary(1).is_some()
      && cache.borrow().seg_summary(32).is_some()
      && cache.borrow().seg_summary(RESUME_SEG_CNT).is_some(),
    "staged summaries must promote into seg_li after resumed poll",
  )?;

  // Steady-state polls at tail must perform 0 WAL gets once promoted and staged_summaries cleared.
  let gets_caught_up = obj.wal_get_cnt.get();
  for idx in 0..4_usize {
    let empty_page = poll_shard_cdc_cached(&eng, &cache, tail_cur, 64, false)
      .await
      .map_err(|e| format!("resumed caught-up poll {idx}: {e:?}"))?;
    check_true(
      empty_page.page.event_li.is_empty(),
      "resumed caught-up poll must be empty",
    )?;
    check_true(
      !empty_page.page.has_more,
      "resumed caught-up poll has_more must be false",
    )?;
    check_eq(
      &empty_page.page.next_cursor,
      &tail_cur,
      "resumed caught-up cursor",
    )?;
    check_eq(
      &empty_page.resolved_ts,
      &idle_ts,
      "resumed caught-up resolved_ts",
    )?;
  }
  check_eq(
    &obj.wal_get_cnt.get(),
    &gets_caught_up,
    "resumed caught-up polls must perform 0 WAL gets",
  )?;

  // Appending 1 more sealed segment uses the promoted verified prefix with <= 1 WAL get.
  let next_seq = RESUME_SEG_CNT + 1;
  seal_mvcc_puts(&eng, next_seq, 1).await?;
  let gets_before_tail = obj.wal_get_cnt.get();
  let p_tail = poll_shard_cdc_cached(&eng, &cache, tail_cur, 64, false)
    .await
    .map_err(|e| format!("post-resume incremental poll: {e:?}"))?;
  let tail_gets = obj.wal_get_cnt.get().saturating_sub(gets_before_tail);
  check_true(
    tail_gets <= 1,
    &format!("expected <= 1 WAL get for post-resume new segment, got {tail_gets}"),
  )?;
  check_eq(
    &p_tail.page.event_li.len(),
    &1_usize,
    "post-resume tail len",
  )?;
  check_true(!p_tail.page.has_more, "post-resume tail has_more")?;
  check_eq(
    &p_tail.resolved_ts,
    &idle_ts,
    "post-resume tail resolved_ts",
  )?;
  verify_events(&p_tail.page.event_li, next_seq, "post-resume tail event")?;

  eng
    .close()
    .await
    .map_err(|e| format!("close resume test engine: {e:?}"))?;
  Ok(())
}
