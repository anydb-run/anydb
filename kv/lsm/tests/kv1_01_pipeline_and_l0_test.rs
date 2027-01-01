//! Deterministic regression tests for `KV1_01`: idle fastpath, dual-slot group-commit
//! pipeline, failure/cancellation sequence monotonicity, and concurrent overlapping L0 lookup.

use core::{
  cell::RefCell,
  error::Error,
  future::{Future, pending},
  pin::pin,
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr, wal_key_str};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, spawn_local};
use hio_exec::{Either, select, sleep, timeout, yield_now};
use hio_sync::Notify;

type TestResult = Result<(), Box<dyn Error>>;
type Engine = LsmEngine<ProbeObjStore, PlatDriver, MockHybridCache>;

#[derive(Default)]
struct ProbeState {
  wal_delay_ms: u64,
  l0_range_delay_ms: u64,
  gate_wal_key: Option<String>,
  fail_wal_key: Option<String>,
  stall_sst_key: Option<String>,
  wal_gate_entered: bool,
  wal_gate_notify: Option<Rc<Notify>>,
  in_flight_wal_puts: usize,
  max_in_flight_wal_puts: usize,
  wal_put_keys: Vec<String>,
  in_flight_sst_ranges: usize,
  max_in_flight_sst_ranges: usize,
  sst_range_keys: Vec<String>,
}

struct WalInFlightGuard(Rc<RefCell<ProbeState>>);

impl Drop for WalInFlightGuard {
  fn drop(&mut self) {
    let mut st = self.0.borrow_mut();
    st.in_flight_wal_puts = st.in_flight_wal_puts.saturating_sub(1);
  }
}

struct RangeInFlightGuard(Rc<RefCell<ProbeState>>);

impl Drop for RangeInFlightGuard {
  fn drop(&mut self) {
    let mut st = self.0.borrow_mut();
    st.in_flight_sst_ranges = st.in_flight_sst_ranges.saturating_sub(1);
  }
}

#[derive(Clone)]
struct ProbeObjStore {
  inner: MemObjStore,
  state: Rc<RefCell<ProbeState>>,
}

impl ProbeObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      state: Rc::new(RefCell::new(ProbeState::default())),
    }
  }

  fn arm_wal_gate(&self, key: String) -> Rc<Notify> {
    let notify = Rc::new(Notify::new());
    let mut st = self.state.borrow_mut();
    st.gate_wal_key = Some(key);
    st.wal_gate_entered = false;
    st.wal_gate_notify = Some(Rc::clone(&notify));
    notify
  }

  fn release_wal_gate(&self) {
    let notify = {
      let mut st = self.state.borrow_mut();
      st.gate_wal_key = None;
      st.wal_gate_notify.take()
    };
    if let Some(n) = notify {
      n.notify_waiter_li();
    }
  }

  fn reset_range_obs(&self) {
    let mut st = self.state.borrow_mut();
    st.in_flight_sst_ranges = 0;
    st.max_in_flight_sst_ranges = 0;
    st.sst_range_keys.clear();
  }
}

impl ObjStore for ProbeObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let key_str = key.as_str().to_owned();
    let is_wal = key_str.contains("/wal/");
    let (gated, notify, delay_ms) = {
      let mut st = self.state.borrow_mut();
      if is_wal {
        st.wal_put_keys.push(key_str.clone());
        st.in_flight_wal_puts += 1;
        st.max_in_flight_wal_puts = st.max_in_flight_wal_puts.max(st.in_flight_wal_puts);
      }
      let gated = is_wal && st.gate_wal_key.as_deref() == Some(key_str.as_str());
      if gated {
        st.wal_gate_entered = true;
      }
      (
        gated,
        gated
          .then(|| st.wal_gate_notify.as_ref().map(Rc::clone))
          .flatten(),
        if is_wal { st.wal_delay_ms } else { 0 },
      )
    };
    let _guard = is_wal.then(|| WalInFlightGuard(Rc::clone(&self.state)));

    if gated && let Some(n) = notify {
      loop {
        let mut notified = pin!(n.notified());
        notified.as_mut().enable();
        if self.state.borrow().gate_wal_key.as_deref() != Some(key_str.as_str()) {
          break;
        }
        notified.await;
      }
    }
    let fail = {
      let st = self.state.borrow();
      is_wal && st.fail_wal_key.as_deref() == Some(key_str.as_str())
    };
    if fail {
      return Err(ObjErr::Backend(Box::from("injected wal put failure")));
    }
    if delay_ms > 0 {
      sleep(Duration::from_millis(delay_ms)).await;
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let key_str = key.as_str().to_owned();
    let is_sst = key_str.contains("/sst/");
    let (stall, delay_ms) = {
      let mut st = self.state.borrow_mut();
      if is_sst {
        st.sst_range_keys.push(key_str.clone());
        st.in_flight_sst_ranges += 1;
        st.max_in_flight_sst_ranges = st.max_in_flight_sst_ranges.max(st.in_flight_sst_ranges);
      }
      (
        is_sst && st.stall_sst_key.as_deref() == Some(key_str.as_str()),
        if is_sst { st.l0_range_delay_ms } else { 0 },
      )
    };
    let _guard = is_sst.then(|| RangeInFlightGuard(Rc::clone(&self.state)));

    if stall {
      pending::<()>().await;
      return Err(ObjErr::Cancelled);
    }
    if delay_ms > 0 {
      sleep(Duration::from_millis(delay_ms)).await;
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
}

impl ObjStreamStore for ProbeObjStore {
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

async fn open_engine(cfg: LsmCfg, obj: ProbeObjStore) -> Result<Engine, Box<dyn Error>> {
  let cache = MockHybridCache::new(MockCacheCfg::default());
  Ok(LsmEngine::open_with_cache(cfg, obj, cache).await?)
}

#[hio::test]
async fn kv1_01_idle_single_writer_bypasses_flush_interval() -> TestResult {
  let obj = ProbeObjStore::new();
  let mut cfg = LsmCfg::new(101, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  cfg.wal_group_flush_interval_ms = 500;
  let engine = open_engine(cfg, obj.clone()).await?;

  let start = Instant::now();
  for i in 1_u64..=3 {
    let seq = engine
      .put(
        format!("idle:{i}").into_bytes(),
        format!("val:{i}").into_bytes(),
      )
      .await?;
    assert_eq!(seq, i);
  }
  assert!(
    start.elapsed() < Duration::from_millis(200),
    "idle single writers waited on 500ms coalesce timer: {:?}",
    start.elapsed()
  );
  assert_eq!(engine.durable_wal_seq(), 3);
  assert_eq!(engine.next_seq(), 4);
  for i in 1_u64..=3 {
    assert_eq!(
      engine.get(format!("idle:{i}").as_bytes()).await?,
      Some(format!("val:{i}").into_bytes())
    );
  }
  engine.close().await?;
  Ok(())
}

#[hio::test]
async fn kv1_01_dual_slot_pipeline_stages_during_inflight_and_preserves_order() -> TestResult {
  let obj = ProbeObjStore::new();
  let mut cfg = LsmCfg::new(102, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  cfg.wal_group_flush_interval_ms = 500;
  cfg.wal_group_max_records = 4;
  cfg.wal_group_max_bytes = 64 * 1024;
  let engine = open_engine(cfg, obj.clone()).await?;

  // Gate Slot A (`wal/1`) in flight so arriving writers coalesce and stage Slot B.
  let _gate = obj.arm_wal_gate(wal_key_str(102, 1));
  let h1 = {
    let eng = engine.clone();
    spawn_local(async move { eng.put(b"k:1".to_vec(), b"v:1".to_vec()).await })
  };
  while !obj.state.borrow().wal_gate_entered {
    yield_now().await;
  }

  let mut followers = Vec::new();
  for i in 2_u32..=6 {
    let eng = engine.clone();
    followers.push(spawn_local(async move {
      eng
        .put(format!("k:{i}").into_bytes(), format!("v:{i}").into_bytes())
        .await
    }));
  }
  for _ in 0..4 {
    yield_now().await;
  }

  {
    let st = obj.state.borrow();
    assert_eq!(st.max_in_flight_wal_puts, 1);
    assert_eq!(st.wal_put_keys, vec![wal_key_str(102, 1)]);
  }

  let start = Instant::now();
  obj.release_wal_gate();

  assert_eq!(h1.await??, 1);
  let mut seqs = vec![1_u64];
  for h in followers {
    seqs.push(h.await??);
  }
  assert!(
    start.elapsed() < Duration::from_millis(250),
    "pipelined followers stalled on 500ms timer after Slot A finished: {:?}",
    start.elapsed()
  );
  seqs.sort_unstable();
  assert_eq!(seqs, vec![1, 2, 3, 4, 5, 6]);
  assert_eq!(obj.state.borrow().max_in_flight_wal_puts, 1);
  assert_eq!(engine.durable_wal_seq(), 6);
  assert_eq!(engine.next_seq(), 7);
  engine.close().await?;

  let reopened = open_engine(LsmCfg::new(102, Epoch(2)), obj).await?;
  assert_eq!(reopened.next_seq(), 7);
  for i in 1_u32..=6 {
    assert_eq!(
      reopened.get(format!("k:{i}").as_bytes()).await?,
      Some(format!("v:{i}").into_bytes())
    );
  }
  Ok(())
}

#[hio::test]
async fn kv1_01_pipeline_failure_and_cancel_preserve_wal_spans_and_next_seq() -> TestResult {
  // Part A: Slot A upload error while Slot B is staged never uploads Slot B and leaves zero gaps.
  let obj_err = ProbeObjStore::new();
  let mut cfg_err = LsmCfg::new(103, Epoch(1));
  cfg_err.durability = DurabilityMode::SyncWal;
  cfg_err.wal_group_max_records = 2;
  let eng_err = open_engine(cfg_err, obj_err.clone()).await?;

  let _gate = obj_err.arm_wal_gate(wal_key_str(103, 1));
  let h1 = {
    let eng = eng_err.clone();
    spawn_local(async move { eng.put(b"f1".to_vec(), b"v1".to_vec()).await })
  };
  while !obj_err.state.borrow().wal_gate_entered {
    yield_now().await;
  }

  let h2 = {
    let eng = eng_err.clone();
    spawn_local(async move { eng.put(b"f2".to_vec(), b"v2".to_vec()).await })
  };
  let h3 = {
    let eng = eng_err.clone();
    spawn_local(async move { eng.put(b"f3".to_vec(), b"v3".to_vec()).await })
  };
  for _ in 0..4 {
    yield_now().await;
  }

  obj_err.state.borrow_mut().fail_wal_key = Some(wal_key_str(103, 1));
  obj_err.release_wal_gate();

  assert!(matches!(h1.await?, Err(LsmErr::Obj(_))));
  assert_eq!(h2.await?, Err(LsmErr::Uncertain));
  assert_eq!(h3.await?, Err(LsmErr::Uncertain));
  assert_eq!(
    obj_err.state.borrow().wal_put_keys,
    vec![wal_key_str(103, 1)]
  );
  assert_eq!(eng_err.durable_wal_seq(), 0);
  assert_eq!(eng_err.next_seq(), 1);
  assert!(eng_err.needs_fenced_reopen());

  let reopened_err = open_engine(LsmCfg::new(103, Epoch(2)), obj_err).await?;
  assert_eq!(reopened_err.next_seq(), 1);
  assert_eq!(reopened_err.get(b"f1").await?, None);

  // Part B: Leader cancellation while Slot A is in flight and Slot B is staged preserves
  // contiguous `wal_spans` and `next_seq` without launching Slot B.
  let obj_cancel = ProbeObjStore::new();
  let mut cfg_cancel = LsmCfg::new(104, Epoch(1));
  cfg_cancel.durability = DurabilityMode::SyncWal;
  cfg_cancel.wal_group_max_records = 2;
  let eng_cancel = open_engine(cfg_cancel, obj_cancel.clone()).await?;
  assert_eq!(eng_cancel.put(b"seed".to_vec(), b"ok".to_vec()).await?, 1);

  let _gate_c = obj_cancel.arm_wal_gate(wal_key_str(104, 2));
  let cancel_notify = Rc::new(Notify::new());
  let leader_task = {
    let eng = eng_cancel.clone();
    let n = Rc::clone(&cancel_notify);
    spawn_local(async move {
      let mut notified = pin!(n.notified());
      notified.as_mut().enable();
      match select(eng.put(b"c2".to_vec(), b"v2".to_vec()), notified).await {
        Either::Left(res) => Some(res),
        Either::Right(()) => None,
      }
    })
  };
  while !obj_cancel.state.borrow().wal_gate_entered {
    yield_now().await;
  }

  let s1 = {
    let eng = eng_cancel.clone();
    spawn_local(async move { eng.put(b"c3".to_vec(), b"v3".to_vec()).await })
  };
  let s2 = {
    let eng = eng_cancel.clone();
    spawn_local(async move { eng.put(b"c4".to_vec(), b"v4".to_vec()).await })
  };
  for _ in 0..4 {
    yield_now().await;
  }

  cancel_notify.notify_waiter_li();
  assert!(leader_task.await?.is_none());
  assert_eq!(s1.await?, Err(LsmErr::Uncertain));
  assert_eq!(s2.await?, Err(LsmErr::Uncertain));
  obj_cancel.release_wal_gate();

  assert_eq!(
    obj_cancel.state.borrow().wal_put_keys,
    vec![wal_key_str(104, 1), wal_key_str(104, 2)]
  );
  assert_eq!(eng_cancel.durable_wal_seq(), 1);
  assert_eq!(eng_cancel.next_seq(), 2);
  assert!(eng_cancel.needs_fenced_reopen());

  let reopened_cancel = open_engine(LsmCfg::new(104, Epoch(2)), obj_cancel).await?;
  assert_eq!(reopened_cancel.next_seq(), 2);
  assert_eq!(reopened_cancel.get(b"seed").await?, Some(b"ok".to_vec()));
  assert_eq!(reopened_cancel.get(b"c3").await?, None);
  Ok(())
}

async fn seed_ten_overlapping_l0_ssts(
  shard_id: u64,
  obj: &ProbeObjStore,
) -> Result<Vec<u64>, Box<dyn Error>> {
  let mut cfg = LsmCfg::new(shard_id, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  let engine = open_engine(cfg, obj.clone()).await?;
  let mut sst_ids = Vec::with_capacity(10);

  for round in 1_u32..=10 {
    engine.put(b"k_000".to_vec(), b"lo".to_vec()).await?;
    engine.put(b"k_999".to_vec(), b"hi".to_vec()).await?;
    engine
      .put(format!("pad_{round:02}").into_bytes(), vec![b'p'; 64])
      .await?;
    match round {
      1 => {
        engine.put(b"k_deep".to_vec(), b"deep_v".to_vec()).await?;
      }
      2 => {
        engine.put(b"k_shadow".to_vec(), b"old_v".to_vec()).await?;
        engine.put(b"k_tomb".to_vec(), b"stale_v".to_vec()).await?;
      }
      4 => {
        engine.delete(b"k_resurrect".to_vec()).await?;
      }
      8 => {
        engine.delete(b"k_tomb".to_vec()).await?;
      }
      9 => {
        engine.put(b"k_shadow".to_vec(), b"new_v".to_vec()).await?;
        engine
          .put(b"k_resurrect".to_vec(), b"resurrected".to_vec())
          .await?;
      }
      _ => {}
    }
    let meta = engine.flush().await?.ok_or("expected L0 SST flush")?;
    assert_eq!(meta.level, 0);
    sst_ids.push(meta.sst_id);
  }
  engine.close().await?;
  assert_eq!(sst_ids.len(), 10);
  Ok(sst_ids)
}

#[hio::test]
async fn kv1_01_multi_l0_concurrent_probe_tombstone_missing_and_deep_hit() -> TestResult {
  let shard_id = 105;
  let obj = ProbeObjStore::new();
  let sst_ids = seed_ten_overlapping_l0_ssts(shard_id, &obj).await?;

  // 1. Missing key & deep oldest-L0 hit both probe >= 8 overlapping L0 SSTs concurrently.
  obj.state.borrow_mut().l0_range_delay_ms = 5;
  obj.reset_range_obs();
  let reader_missing = open_engine(LsmCfg::new(shard_id, Epoch(2)), obj.clone()).await?;
  assert_eq!(reader_missing.manifest_snapshot().sst_li.len(), 10);
  assert_eq!(reader_missing.get(b"k_missing").await?, None);
  assert!(
    obj.state.borrow().max_in_flight_sst_ranges >= 8,
    "expected >= 8 concurrent L0 probes on missing key, got {}",
    obj.state.borrow().max_in_flight_sst_ranges
  );

  obj.reset_range_obs();
  let reader_deep = open_engine(LsmCfg::new(shard_id, Epoch(3)), obj.clone()).await?;
  assert_eq!(reader_deep.get(b"k_deep").await?, Some(b"deep_v".to_vec()));
  assert!(
    obj.state.borrow().max_in_flight_sst_ranges >= 8,
    "expected >= 8 concurrent L0 probes on deep L0 hit, got {}",
    obj.state.borrow().max_in_flight_sst_ranges
  );

  // 2. Newest-to-oldest priority: tombstone masking, newer overwrite, and resurrection.
  obj.state.borrow_mut().l0_range_delay_ms = 0;
  let reader_mvcc = open_engine(LsmCfg::new(shard_id, Epoch(4)), obj.clone()).await?;
  assert_eq!(reader_mvcc.get(b"k_tomb").await?, None);
  assert_eq!(reader_mvcc.get(b"k_shadow").await?, Some(b"new_v".to_vec()));
  assert_eq!(
    reader_mvcc.get(b"k_resurrect").await?,
    Some(b"resurrected".to_vec())
  );

  // 3. Immediate short-circuit: stalling older L0 (`sst_ids[1]`, round 2) must not block
  // newer L0 hits (`k_shadow` in round 9) or newer tombstones (`k_tomb` in round 8).
  let stalled_sst_key = format!("shard/{shard_id}/sst/{:020}", sst_ids[1]);
  obj.state.borrow_mut().stall_sst_key = Some(stalled_sst_key);

  let reader_sc1 = open_engine(LsmCfg::new(shard_id, Epoch(5)), obj.clone()).await?;
  let got_shadow = timeout(Duration::from_millis(200), reader_sc1.get(b"k_shadow")).await??;
  assert_eq!(got_shadow, Some(b"new_v".to_vec()));

  let reader_sc2 = open_engine(LsmCfg::new(shard_id, Epoch(6)), obj.clone()).await?;
  let got_tomb = timeout(Duration::from_millis(200), reader_sc2.get(b"k_tomb")).await??;
  assert_eq!(got_tomb, None);

  obj.state.borrow_mut().stall_sst_key = None;
  Ok(())
}

#[hio::test]
async fn kv1_01_staged_slot_b_partial_cancel_filters_cancelled_waiter() -> TestResult {
  let obj = ProbeObjStore::new();
  let mut cfg = LsmCfg::new(106, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  cfg.wal_group_max_records = 4;
  let engine = open_engine(cfg, obj.clone()).await?;

  let _gate = obj.arm_wal_gate(wal_key_str(106, 1));
  let h1 = {
    let eng = engine.clone();
    spawn_local(async move { eng.put(b"k:1".to_vec(), b"v:1".to_vec()).await })
  };
  while !obj.state.borrow().wal_gate_entered {
    yield_now().await;
  }

  let cancel_b1 = Rc::new(Notify::new());
  let b1 = {
    let eng = engine.clone();
    let n = Rc::clone(&cancel_b1);
    spawn_local(async move {
      let mut notified = pin!(n.notified());
      notified.as_mut().enable();
      match select(eng.put(b"b:1".to_vec(), b"bv:1".to_vec()), notified).await {
        Either::Left(res) => Some(res),
        Either::Right(()) => None,
      }
    })
  };
  let b2 = {
    let eng = engine.clone();
    spawn_local(async move { eng.put(b"b:2".to_vec(), b"bv:2".to_vec()).await })
  };
  for _ in 0..4 {
    yield_now().await;
  }

  // Cancel one staged Slot B waiter before Slot A finishes; only `b:2` should commit at seq 2.
  cancel_b1.notify_waiter_li();
  assert!(b1.await?.is_none());
  obj.release_wal_gate();

  assert_eq!(h1.await??, 1);
  assert_eq!(b2.await??, 2);
  assert_eq!(engine.durable_wal_seq(), 2);
  assert_eq!(engine.next_seq(), 3);
  assert_eq!(engine.get(b"b:1").await?, None);
  assert_eq!(engine.get(b"b:2").await?, Some(b"bv:2".to_vec()));
  engine.close().await?;

  let reopened = open_engine(LsmCfg::new(106, Epoch(2)), obj).await?;
  assert_eq!(reopened.next_seq(), 3);
  assert_eq!(reopened.get(b"k:1").await?, Some(b"v:1".to_vec()));
  assert_eq!(reopened.get(b"b:1").await?, None);
  assert_eq!(reopened.get(b"b:2").await?, Some(b"bv:2".to_vec()));
  Ok(())
}

#[hio::test]
async fn kv1_01_slot_a_mid_batch_failure_with_staged_slot_b_leaves_no_seq_gap() -> TestResult {
  let obj = ProbeObjStore::new();
  let mut cfg = LsmCfg::new(107, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  cfg.wal_group_max_bytes = 40;
  cfg.wal_group_max_records = 4;
  let engine = open_engine(cfg, obj.clone()).await?;

  // Seed one AsyncBatch record (seq 1, ~38B) so Slot A emits `wal/1` then `wal/2` (seq 2).
  assert_eq!(
    engine
      .write_batch(
        vec![anydb_kv_format::WalOp::put(b"a1".to_vec(), vec![b'x'; 20])],
        Some(DurabilityMode::AsyncBatch),
      )
      .await?,
    1
  );

  let _gate = obj.arm_wal_gate(wal_key_str(107, 2));
  let a2 = {
    let eng = engine.clone();
    spawn_local(async move { eng.put(b"a2".to_vec(), vec![b'y'; 20]).await })
  };
  while !obj.state.borrow().wal_gate_entered {
    yield_now().await;
  }

  let b1 = {
    let eng = engine.clone();
    spawn_local(async move { eng.put(b"b1".to_vec(), b"bv".to_vec()).await })
  };
  for _ in 0..4 {
    yield_now().await;
  }

  obj.state.borrow_mut().fail_wal_key = Some(wal_key_str(107, 2));
  obj.release_wal_gate();

  assert!(matches!(a2.await?, Err(LsmErr::Obj(_))));
  assert_eq!(b1.await?, Err(LsmErr::Uncertain));
  assert_eq!(
    obj.state.borrow().wal_put_keys,
    vec![wal_key_str(107, 1), wal_key_str(107, 2)]
  );
  assert_eq!(engine.durable_wal_seq(), 1);
  assert_eq!(engine.next_seq(), 2);
  assert!(engine.needs_fenced_reopen());

  let reopened = open_engine(LsmCfg::new(107, Epoch(2)), obj).await?;
  assert_eq!(reopened.next_seq(), 2);
  assert_eq!(reopened.get(b"a1").await?, Some(vec![b'x'; 20]));
  assert_eq!(reopened.get(b"a2").await?, None);
  assert_eq!(reopened.get(b"b1").await?, None);
  Ok(())
}
