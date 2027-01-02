//! Regression tests for incremental wave persistence in `ShardWalCdcCache`.

use core::{
  cell::{Cell, RefCell},
  fmt::Debug,
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  env, fs, io,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, SharedWalSegCache};
use anydb_kv_txn::{
  CdcPollErr, IntentOp, IntentRecord, ShardWalCdcCache, encode_intent_key, encode_intent_record,
  encode_mvcc_key, encode_mvcc_val, poll_shard_cdc_cached,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcOp, WriteOp};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, buf::io_align, try_current_driver};
use hio_cache::RegionCfg;
use hio_exec::{Either, select};
use hlc_clock::HlcTs;

const SEG_CNT: u64 = 96;
const TS_BASE_MS: u64 = 20_000;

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
    "anydb-txn-cdc-wave-{tag}-{}-{nonce}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  TempDir(dir)
}

#[derive(Default)]
struct WalGetGate {
  pause_at: Option<usize>,
  fail_from: Option<usize>,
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
struct FaultWalObjStore {
  inner: MemObjStore,
  wal_get_cnt: Rc<Cell<usize>>,
  wal_get_gate: Rc<RefCell<WalGetGate>>,
}

impl FaultWalObjStore {
  fn arm_wal_get_cancel_at(&self, threshold: usize) {
    let mut g = self.wal_get_gate.borrow_mut();
    g.pause_at = Some(threshold);
    g.fail_from = None;
    g.triggered = false;
    g.waker = None;
  }

  fn arm_wal_get_fail_from(&self, threshold: usize) {
    let mut g = self.wal_get_gate.borrow_mut();
    g.pause_at = None;
    g.fail_from = Some(threshold);
    g.triggered = false;
    g.waker = None;
  }

  fn disarm_wal_get_controls(&self) {
    let mut g = self.wal_get_gate.borrow_mut();
    g.pause_at = None;
    g.fail_from = None;
    g.triggered = false;
    g.waker = None;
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
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().contains("/wal/") {
      let cur_cnt = self.wal_get_cnt.get() + 1;
      self.wal_get_cnt.set(cur_cnt);
      let (should_pend, should_fail) = {
        let mut g = self.wal_get_gate.borrow_mut();
        if g.fail_from.is_some_and(|limit| cur_cnt >= limit) {
          (false, true)
        } else if g.triggered {
          (true, false)
        } else if g.pause_at.is_some_and(|limit| cur_cnt >= limit) {
          g.triggered = true;
          if let Some(wk) = g.waker.take() {
            wk.wake();
          }
          (true, false)
        } else {
          (false, false)
        }
      };
      if should_fail {
        return Err(ObjErr::Io(Box::new(io::Error::other(
          "injected wal get error",
        ))));
      }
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
  format!("kw:{seq:05}").into_bytes()
}

fn val_for(seq: u64) -> Vec<u8> {
  seq.to_le_bytes().to_vec()
}

async fn open_lsm_unbuffered(
  dir: &Path,
  shard_id: u64,
  obj: FaultWalObjStore,
) -> Result<LsmEngine<FaultWalObjStore, PlatDriver>, String> {
  let driver = try_current_driver().ok_or_else(|| "missing active hio driver".to_owned())?;
  let disk = open_region_cache(driver, RegionCfg::new(dir, 2, 4 * io_align() as u64))
    .await
    .map_err(|e| format!("open_region_cache: {e:?}"))?;
  let cache = HybridCache::new(512 * 1024, disk);
  let mut cfg = LsmCfg::mvcc(shard_id, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.wal_seg_cache = Some(SharedWalSegCache::new(1));
  LsmEngine::open(cfg, obj, cache)
    .await
    .map_err(|e| format!("open lsm engine: {e:?}"))
}

async fn seal_mvcc_puts(
  eng: &LsmEngine<FaultWalObjStore, PlatDriver>,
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
async fn cdc_wave_error_retains_completed_wave_in_cache() -> Result<(), String> {
  let dir = next_dir("err-retain");
  let obj = FaultWalObjStore::default();
  let eng = open_lsm_unbuffered(&dir.0, 0, obj.clone()).await?;
  let idle_ts = HlcTs::new(u64::MAX, u32::MAX);

  seal_mvcc_puts(&eng, 1, SEG_CNT).await?;
  let cache = RefCell::new(ShardWalCdcCache::new());

  let after_wave1 = CdcCursor::new(HlcTs::new(TS_BASE_MS + 32, 1), 0);

  // Wave 1 (32 segs) succeeds; wave 2 errors starting at the 33rd WAL get.
  obj.arm_wal_get_fail_from(33);
  let err = poll_shard_cdc_cached(&eng, &cache, after_wave1, 200, false).await;
  check_true(
    matches!(err, Err(CdcPollErr::Kv(_))),
    "wave 2 error must propagate as CdcPollErr::Kv",
  )?;
  obj.disarm_wal_get_controls();

  // Retry with the same cache: wave 1 (32 segs) is retained and skipped on retry.
  let gets_before_retry = obj.wal_get_cnt.get();
  let page = poll_shard_cdc_cached(&eng, &cache, after_wave1, 200, false)
    .await
    .map_err(|e| format!("retry poll after wave 2 error: {e:?}"))?;
  let retry_gets = obj.wal_get_cnt.get().saturating_sub(gets_before_retry);
  check_eq(
    &retry_gets,
    &64_usize,
    "retry must skip staged wave 1 (32 segs) and read only remaining 64 segs",
  )?;
  check_eq(&page.resolved_ts, &idle_ts, "retry resolved_ts")?;
  check_true(!page.page.has_more, "retry must drain all 64 tail events")?;
  check_eq(&page.page.event_li.len(), &64_usize, "retry event count")?;
  verify_events(&page.page.event_li, 33, "retry after wave error")?;

  let tail_cur = page.page.next_cursor;
  let gets_at_tail = obj.wal_get_cnt.get();
  let empty = poll_shard_cdc_cached(&eng, &cache, tail_cur, 64, false)
    .await
    .map_err(|e| format!("caught-up poll: {e:?}"))?;
  check_true(empty.page.event_li.is_empty(), "caught-up must be empty")?;
  check_eq(
    &obj.wal_get_cnt.get(),
    &gets_at_tail,
    "caught-up poll must perform 0 WAL gets",
  )?;

  eng
    .close()
    .await
    .map_err(|e| format!("close engine: {e:?}"))?;
  Ok(())
}

#[hio::test]
async fn cdc_multi_interrupt_resumes_incrementally_with_seeded_intents() -> Result<(), String> {
  let dir = next_dir("multi-int");
  let obj = FaultWalObjStore::default();
  let eng = open_lsm_unbuffered(&dir.0, 1, obj.clone()).await?;
  let idle_ts = HlcTs::new(u64::MAX, u32::MAX);

  // Seal wave 1+2 (segs 1..=64) first, then seed `intent_seq = 64` via limit=0.
  seal_mvcc_puts(&eng, 1, 64).await?;
  let cache = RefCell::new(ShardWalCdcCache::new());

  let bound = poll_shard_cdc_cached(&eng, &cache, CdcCursor::ZERO, 0, false)
    .await
    .map_err(|e| format!("seed intent bound: {e:?}"))?;
  check_eq(&bound.resolved_ts, &idle_ts, "seeded idle resolved_ts")?;
  check_true(
    bound.page.event_li.is_empty(),
    "limit=0 must return empty page",
  )?;

  // Seal wave 3 (segs 65..=96) and add an unsealed pending 2PC intent at ts between 80 and 81.
  seal_mvcc_puts(&eng, 65, 32).await?;
  let intent_ts = HlcTs::new(TS_BASE_MS + 80, 1);
  let intent_key = b"pending_intent_k";
  let intent_val = encode_intent_record(&IntentRecord {
    txn_id: 777,
    start_ts: intent_ts,
    primary_key: intent_key.to_vec(),
    op: IntentOp::Put(b"locked_v".to_vec()),
    txn_source: 0,
    expire_ms: intent_ts.physical_ms + 60_000,
    async_commit: None,
  })
  .map_err(|e| format!("encode_intent_record: {e:?}"))?;
  let pending_put_seq = eng
    .write_batch(
      vec![WalOp::put(encode_intent_key(intent_key), intent_val)],
      None,
    )
    .await
    .map_err(|e| format!("write pending intent: {e:?}"))?;
  check_eq(&pending_put_seq, &97_u64, "pending intent wal seq")?;

  let after_wave2 = CdcCursor::new(HlcTs::new(TS_BASE_MS + 64, 1), 0);

  // Interrupt #1: cancel at get 40 (wave 1 = segs 1..=32 staged).
  obj.arm_wal_get_cancel_at(40);
  let cancel1 = GateTriggeredFut(Rc::clone(&obj.wal_get_gate));
  let poll1 = poll_shard_cdc_cached(&eng, &cache, after_wave2, 200, false);
  check_true(
    matches!(select(cancel1, poll1).await, Either::Left(())),
    "first poll must cancel via gate",
  )?;
  obj.disarm_wal_get_controls();

  // Interrupt #2: resumes at seg 33, completes wave 2 (segs 33..=64), cancels in wave 3.
  let gets_before_p2 = obj.wal_get_cnt.get();
  obj.arm_wal_get_cancel_at(gets_before_p2 + 40);
  let cancel2 = GateTriggeredFut(Rc::clone(&obj.wal_get_gate));
  let poll2 = poll_shard_cdc_cached(&eng, &cache, after_wave2, 200, false);
  check_true(
    matches!(select(cancel2, poll2).await, Either::Left(())),
    "second poll must cancel via gate",
  )?;
  obj.disarm_wal_get_controls();

  // Poll #3: wave 3 (segs 65..=96 = 32 segs) is read; `sync_shard_intents` starts at seg 64
  // (staged in `staged_summaries` and absent from `newly_read_segs`) and skips it with 0 gets,
  // while the unsealed pending intent clamps `resolved_ts` at `intent_ts` (emitting segs 65..=80).
  let gets_before_p3 = obj.wal_get_cnt.get();
  let p3 = poll_shard_cdc_cached(&eng, &cache, after_wave2, 200, false)
    .await
    .map_err(|e| format!("third poll resume: {e:?}"))?;
  let p3_gets = obj.wal_get_cnt.get().saturating_sub(gets_before_p3);
  check_eq(
    &p3_gets,
    &32_usize,
    "third poll must read only wave 3 (32 segs) and skip staged seg 64 during intent sync",
  )?;
  check_eq(
    &p3.resolved_ts,
    &intent_ts,
    "clamped third poll resolved_ts",
  )?;
  check_true(
    !p3.page.has_more,
    "clamped third poll must stop at resolved_ts",
  )?;
  check_eq(&p3.page.event_li.len(), &16_usize, "clamped event count")?;
  verify_events(
    &p3.page.event_li,
    65,
    "third poll clamped by pending intent",
  )?;

  check_true(
    cache.borrow().seg_summary(1).is_some()
      && cache.borrow().seg_summary(32).is_some()
      && cache.borrow().seg_summary(64).is_some()
      && cache.borrow().seg_summary(96).is_some(),
    "all wave summaries must promote into ShardWalCdcCache",
  )?;

  // Clear the unsealed pending intent and confirm remaining events 81..=96 drain cleanly.
  let pending_del_seq = eng
    .write_batch(vec![WalOp::delete(encode_intent_key(intent_key))], None)
    .await
    .map_err(|e| format!("delete pending intent: {e:?}"))?;
  check_eq(&pending_del_seq, &98_u64, "pending intent delete seq")?;

  let gets_before_p4 = obj.wal_get_cnt.get();
  let p4 = poll_shard_cdc_cached(&eng, &cache, p3.page.next_cursor, 200, false)
    .await
    .map_err(|e| format!("fourth poll after intent clear: {e:?}"))?;
  let p4_gets = obj.wal_get_cnt.get().saturating_sub(gets_before_p4);
  check_eq(
    &p4_gets,
    &16_usize,
    "fourth poll must decode only remaining gated segs 81..=96",
  )?;
  check_eq(
    &p4.resolved_ts,
    &idle_ts,
    "unclamped fourth poll resolved_ts",
  )?;
  check_true(!p4.page.has_more, "fourth poll must reach tail")?;
  check_eq(&p4.page.event_li.len(), &16_usize, "unclamped event count")?;
  verify_events(&p4.page.event_li, 81, "fourth poll after intent clear")?;

  let gets_at_tail = obj.wal_get_cnt.get();
  let p5 = poll_shard_cdc_cached(&eng, &cache, p4.page.next_cursor, 64, false)
    .await
    .map_err(|e| format!("caught-up poll after intent clear: {e:?}"))?;
  check_true(p5.page.event_li.is_empty(), "caught-up tail must be empty")?;
  check_eq(&p5.resolved_ts, &idle_ts, "caught-up resolved_ts")?;
  check_eq(
    &obj.wal_get_cnt.get(),
    &gets_at_tail,
    "caught-up tail poll must perform 0 WAL gets",
  )?;

  eng
    .close()
    .await
    .map_err(|e| format!("close engine: {e:?}"))?;
  Ok(())
}
