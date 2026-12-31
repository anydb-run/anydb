//! Regression tests for IF281 bounded retry grace period before a fenced reopen.

use core::{
  cell::RefCell,
  error::Error,
  future::{Future, pending},
  pin::pin,
  task::{Context, Waker},
};
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr, wal_key_str};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;

type TestResult = Result<(), Box<dyn Error>>;
type Engine = LsmEngine<FaultObjStore, PlatDriver, MockHybridCache>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FaultMode {
  Pending,
}

#[derive(Clone)]
struct FaultObjStore {
  inner: MemObjStore,
  faults: Rc<RefCell<Vec<(String, FaultMode)>>>,
}

impl FaultObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      faults: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn inject(&self, key: String, mode: FaultMode) {
    self.faults.borrow_mut().push((key, mode));
  }

  fn take_fault(&self, key: &ObjKey) -> Option<FaultMode> {
    let mut faults = self.faults.borrow_mut();
    let idx = faults
      .iter()
      .position(|(prefix, _)| key.as_str() == prefix.as_str())?;
    Some(faults.remove(idx).1)
  }
}

impl ObjStore for FaultObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if let Some(FaultMode::Pending) = self.take_fault(key) {
      pending::<()>().await;
      return Err(ObjErr::Cancelled);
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

impl ObjStreamStore for FaultObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let key = init.key.clone();
    if let Some(FaultMode::Pending) = self.take_fault(&key) {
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

fn poll_until_suspended_and_cancel<F: Future>(fut: F, max_polls: usize) {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  for _ in 0..max_polls {
    let poll = pinned.as_mut().poll(&mut cx);
    assert!(poll.is_pending(), "expected future to suspend for cancel");
  }
}

async fn open_engine(shard_id: u64, obj: FaultObjStore) -> Result<Engine, Box<dyn Error>> {
  let mut cfg = LsmCfg::new(shard_id, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  let cache = MockHybridCache::new(MockCacheCfg::default());
  Ok(LsmEngine::open_with_cache(cfg, obj, cache).await?)
}

fn write(engine: &Engine, ts: (u64, u32), op: WalOp) -> impl Future<Output = Result<u64, LsmErr>> {
  engine.write_registered_sync(
    vec![op],
    Some(engine.begin_commit_ts(ts.0, ts.1)),
    Vec::new(),
  )
}

#[hio::test]
async fn retry_grace_allows_same_batch_then_escalates_to_fenced_reopen() -> TestResult {
  let obj = FaultObjStore::new();
  let engine = open_engine(70, obj.clone()).await?;
  let before = Instant::now();
  obj.inject(wal_key_str(70, 1), FaultMode::Pending);
  poll_until_suspended_and_cancel(
    write(&engine, (20, 1), WalOp::put(b"k".to_vec(), b"v".to_vec())),
    2,
  );
  assert!(!engine.needs_fenced_reopen());
  assert!(!engine.needs_fenced_reopen_at(before));
  assert!(!engine.needs_fenced_reopen_at(before + Duration::from_secs(4)));
  assert!(engine.needs_fenced_reopen_at(before + Duration::from_secs(60)));
  Ok(())
}

#[hio::test]
async fn successful_retry_clears_uncertain_retry_and_capture_time() -> TestResult {
  let obj = FaultObjStore::new();
  let engine = open_engine(71, obj.clone()).await?;
  let op = WalOp::put(b"k".to_vec(), b"v".to_vec());
  obj.inject(wal_key_str(71, 1), FaultMode::Pending);
  poll_until_suspended_and_cancel(write(&engine, (21, 1), op.clone()), 2);
  let beyond = Instant::now() + Duration::from_secs(10);
  assert!(engine.needs_fenced_reopen_at(beyond));
  assert_eq!(engine.durable_wal_seq(), 0);
  assert_eq!(
    engine
      .write_registered_sync(vec![op], Some(engine.begin_commit_ts(21, 1)), Vec::new())
      .await?,
    1
  );
  assert_eq!(engine.min_in_flight_commit_ts(), None);
  assert!(!engine.needs_fenced_reopen());
  assert!(!engine.needs_fenced_reopen_at(beyond));
  Ok(())
}

#[hio::test]
async fn mismatched_retry_clears_capture_time_and_requires_reopen() -> TestResult {
  let obj = FaultObjStore::new();
  let engine = open_engine(72, obj.clone()).await?;
  let now = Instant::now();
  obj.inject(wal_key_str(72, 1), FaultMode::Pending);
  poll_until_suspended_and_cancel(
    write(&engine, (22, 1), WalOp::put(b"k".to_vec(), b"old".to_vec())),
    2,
  );
  assert!(!engine.needs_fenced_reopen_at(now));
  let seq = engine
    .write_registered_sync(
      vec![WalOp::put(b"k".to_vec(), b"new".to_vec())],
      Some(engine.begin_commit_ts(22, 2)),
      Vec::new(),
    )
    .await?;
  assert_eq!(seq, 1);
  assert!(engine.needs_fenced_reopen());
  assert!(engine.needs_fenced_reopen_at(now));
  assert_eq!(engine.min_in_flight_commit_ts(), Some((22, 1)));
  Ok(())
}
