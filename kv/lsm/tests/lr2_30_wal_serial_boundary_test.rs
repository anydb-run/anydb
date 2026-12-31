//! Regression tests for LR2_30 strict serial WAL uploads and frozen segment boundaries.

use core::{
  cell::RefCell,
  error::Error,
  future::{Future, pending},
  pin::pin,
  task::{Context, Waker},
};
use std::rc::Rc;

use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, wal_key_str};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;

type TestResult = Result<(), Box<dyn Error>>;
type Engine = LsmEngine<SerialFaultObjStore, PlatDriver, MockHybridCache>;

#[derive(Default)]
struct FaultState {
  fail_wal_key: Option<String>,
  commit_then_fail_key: Option<String>,
  pause_next_sst: bool,
  pause_next_edit: bool,
  in_flight_wal: usize,
  max_in_flight_wal: usize,
  wal_put_keys: Vec<String>,
}

struct InFlightGuard(Rc<RefCell<FaultState>>);

impl Drop for InFlightGuard {
  fn drop(&mut self) {
    let mut st = self.0.borrow_mut();
    st.in_flight_wal = st.in_flight_wal.saturating_sub(1);
  }
}

#[derive(Clone)]
struct SerialFaultObjStore {
  inner: MemObjStore,
  state: Rc<RefCell<FaultState>>,
}

impl SerialFaultObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      state: Rc::new(RefCell::new(FaultState::default())),
    }
  }
}

impl ObjStore for SerialFaultObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let key_str = key.as_str().to_owned();
    let is_wal = key_str.contains("/wal/");
    let is_edit = key_str.contains("/manifest.edit/");

    let (fail, commit_then_fail, pause_edit) = {
      let mut st = self.state.borrow_mut();
      if is_wal {
        st.wal_put_keys.push(key_str.clone());
        st.in_flight_wal += 1;
        st.max_in_flight_wal = st.max_in_flight_wal.max(st.in_flight_wal);
      }
      let fail = is_wal && st.fail_wal_key.as_deref() == Some(key_str.as_str());
      let commit_then_fail = is_wal && st.commit_then_fail_key.as_deref() == Some(key_str.as_str());
      if commit_then_fail {
        st.commit_then_fail_key = None;
      }
      let pause_edit = is_edit && st.pause_next_edit;
      if pause_edit {
        st.pause_next_edit = false;
      }
      (fail, commit_then_fail, pause_edit)
    };
    let _guard = is_wal.then(|| InFlightGuard(Rc::clone(&self.state)));

    if pause_edit {
      pending::<()>().await;
      return Err(ObjErr::Cancelled);
    }
    if fail {
      return Err(ObjErr::Backend(Box::from("injected wal segment failure")));
    }
    let meta = self.inner.put(key, data, cond).await?;
    if commit_then_fail {
      return Err(ObjErr::Backend(Box::from(
        "injected error after remote wal commit",
      )));
    }
    Ok(meta)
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

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  async fn prefix_empty(&self, prefix: &str, start_after: Option<&ListCursor>) -> ObjResult<bool> {
    self.inner.prefix_empty(prefix, start_after).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
}

impl ObjStreamStore for SerialFaultObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let pause_sst = {
      let mut st = self.state.borrow_mut();
      let is_sst = init.key.as_str().contains("/sst/");
      let pause = is_sst && st.pause_next_sst;
      if pause {
        st.pause_next_sst = false;
      }
      pause
    };
    if pause_sst {
      pending::<()>().await;
      return Err(ObjErr::Cancelled);
    }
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

fn poll_twice_and_cancel<F: Future>(fut: F) {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  assert!(pinned.as_mut().poll(&mut cx).is_pending());
  assert!(pinned.as_mut().poll(&mut cx).is_pending());
}

async fn open_engine(cfg: LsmCfg, obj: SerialFaultObjStore) -> Result<Engine, Box<dyn Error>> {
  let cache = MockHybridCache::new(MockCacheCfg::default());
  Ok(LsmEngine::open_with_cache(cfg, obj, cache).await?)
}

#[hio::test]
async fn serial_upload_failure_never_lands_later_segment_and_restarts_cleanly() -> TestResult {
  let obj = SerialFaultObjStore::new();
  let mut cfg = LsmCfg::new(90, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.wal_group_max_bytes = 64;
  let engine = open_engine(cfg, obj.clone()).await?;

  for i in 1_u64..=4 {
    assert_eq!(
      engine
        .put(format!("k_{i}").into_bytes(), vec![b'v'; 72])
        .await?,
      i
    );
  }

  obj.state.borrow_mut().fail_wal_key = Some(wal_key_str(90, 2));
  assert!(engine.flush_wal().await.is_err());

  {
    let st = obj.state.borrow();
    assert_eq!(st.max_in_flight_wal, 1);
    assert_eq!(
      st.wal_put_keys,
      vec![wal_key_str(90, 1), wal_key_str(90, 2)]
    );
  }
  assert!(matches!(
    obj.head(&ObjKey::parse(&wal_key_str(90, 3))?).await,
    Err(ObjErr::NotFound)
  ));
  assert!(matches!(
    obj.head(&ObjKey::parse(&wal_key_str(90, 4))?).await,
    Err(ObjErr::NotFound)
  ));

  // Reopen directly after the mid-batch failure: zero WalSequence gap because wal/3..4 never landed.
  let reopened = open_engine(LsmCfg::new(90, Epoch(2)), obj.clone()).await?;
  assert_eq!(reopened.next_seq(), 2);
  assert_eq!(reopened.get(b"k_1").await?, Some(vec![b'v'; 72]));
  assert_eq!(reopened.get(b"k_2").await?, None);
  assert_eq!(reopened.get(b"k_4").await?, None);
  Ok(())
}

#[hio::test]
async fn retry_reuses_frozen_wal_boundary_after_flush_starts() -> TestResult {
  let obj = SerialFaultObjStore::new();
  let mut cfg = LsmCfg::new(91, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.wal_group_max_bytes = 64 * 1024;
  cfg.memtable_max_byte = 8;
  let engine = open_engine(cfg, obj.clone()).await?;

  // Seq 1 exceeds memtable_max_byte (8) and auto-freezes into imm_li[0]; seq 2 stays in active.
  assert_eq!(engine.put(b"a".to_vec(), vec![b'1'; 8]).await?, 1);
  assert_eq!(engine.put(b"b".to_vec(), vec![b'2'; 2]).await?, 2);

  // First flush_wal uploads wal/1 containing [1, 2], commits remotely, then returns an error.
  obj.state.borrow_mut().commit_then_fail_key = Some(wal_key_str(91, 1));
  assert!(engine.flush_wal().await.is_err());
  assert_eq!(engine.durable_wal_seq(), 0);

  // Start flush and pause at SST write. Because imm_li is non-empty, flush keeps flushed_seq == 1
  // without freezing active, so split_at shifts from None to Some(1).
  obj.state.borrow_mut().pause_next_sst = true;
  poll_twice_and_cancel(engine.flush());

  // Retry must reuse frozen boundary (1, 2) instead of re-splitting wal/1 into [1] (ManifestConflict).
  assert_eq!(engine.flush_wal().await?, Some(2));
  assert_eq!(engine.durable_wal_seq(), 2);

  assert!(engine.flush().await?.is_some());
  assert_eq!(engine.manifest_snapshot().wal_flushed_seq, 1);

  let reopened = open_engine(LsmCfg::new(91, Epoch(2)), obj).await?;
  assert_eq!(reopened.get(b"a").await?, Some(vec![b'1'; 8]));
  assert_eq!(reopened.get(b"b").await?, Some(vec![b'2'; 2]));
  assert_eq!(reopened.next_seq(), 3);
  Ok(())
}

#[hio::test]
async fn flush_pins_pending_flush_seq_before_reserve_sst_batch() -> TestResult {
  let obj = SerialFaultObjStore::new();
  let mut cfg = LsmCfg::new(92, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.wal_group_max_bytes = 64 * 1024;
  cfg.memtable_max_byte = 8;
  let engine = open_engine(cfg, obj.clone()).await?;

  // Exhaust the initial SST_ID_RESERVE_BATCH (16) reserved IDs so the next flush pauses inside
  // reserve_flush_sst_batch().
  const INITIAL_SST_RESERVE_BATCH: u64 = 16;
  for i in 1_u64..=INITIAL_SST_RESERVE_BATCH {
    assert_eq!(
      engine
        .put(format!("warm_{i}").into_bytes(), vec![b'w'; 8])
        .await?,
      i
    );
    assert!(engine.flush().await?.is_some());
  }
  obj.state.borrow_mut().wal_put_keys.clear();

  let base = INITIAL_SST_RESERVE_BATCH;
  // Seq base + 1 auto-freezes imm_li[0] (max_seq = base + 1); seq base + 2 stays in active.
  assert_eq!(engine.put(b"k1".to_vec(), vec![b'1'; 8]).await?, base + 1);
  assert_eq!(engine.put(b"k2".to_vec(), vec![b'2'; 2]).await?, base + 2);

  // Pause flush inside reserve_flush_sst_batch() before InFlightFlush is created.
  obj.state.borrow_mut().pause_next_edit = true;
  poll_twice_and_cancel(engine.flush());
  assert!(!obj.state.borrow().pause_next_edit);

  // Freeze a second layer (seq base + 3) after pending_flush_seq == base + 1 was already pinned.
  assert_eq!(engine.put(b"k3".to_vec(), vec![b'3'; 8]).await?, base + 3);

  // Concurrent flush_wal must still split at pinned seq base + 1.
  assert_eq!(engine.flush_wal().await?, Some(base + 3));
  assert_eq!(
    obj.state.borrow().wal_put_keys,
    vec![wal_key_str(92, base + 1), wal_key_str(92, base + 2)]
  );

  // Completing flush commits only the pinned layer (wal_flushed_seq == base + 1).
  assert!(engine.flush().await?.is_some());
  assert_eq!(engine.manifest_snapshot().wal_flushed_seq, base + 1);

  let reopened = open_engine(LsmCfg::new(92, Epoch(2)), obj).await?;
  assert_eq!(reopened.get(b"k1").await?, Some(vec![b'1'; 8]));
  assert_eq!(reopened.get(b"k2").await?, Some(vec![b'2'; 2]));
  assert_eq!(reopened.get(b"k3").await?, Some(vec![b'3'; 8]));
  assert_eq!(reopened.next_seq(), base + 4);
  Ok(())
}
