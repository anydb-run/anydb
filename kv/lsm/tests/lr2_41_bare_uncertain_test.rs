//! Regression tests for LR2_41 Option A: bare sync write uncertain state requires fenced reopen.

use core::{
  cell::RefCell,
  error::Error,
  future::{Future, pending},
  pin::pin,
  task::{Context, Waker},
};
use std::rc::Rc;

use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr, wal_key_str};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, ObjStreamStore, PutCond, PutMatch, RangeSpec, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;

type TestResult = Result<(), Box<dyn Error>>;
type Engine = LsmEngine<BareFaultObjStore, PlatDriver, MockHybridCache>;

#[derive(Default)]
struct FaultState {
  commit_then_pending_key: Option<String>,
  put_calls: usize,
}

#[derive(Clone)]
struct BareFaultObjStore {
  inner: MemObjStore,
  state: Rc<RefCell<FaultState>>,
}

impl BareFaultObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      state: Rc::new(RefCell::new(FaultState::default())),
    }
  }
}

impl ObjStore for BareFaultObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let key_str = key.as_str().to_owned();
    let commit_then_pending = {
      let mut st = self.state.borrow_mut();
      st.put_calls += 1;
      let hit = st.commit_then_pending_key.as_deref() == Some(key_str.as_str());
      if hit {
        st.commit_then_pending_key = None;
      }
      hit
    };
    let meta = self.inner.put(key, data, cond).await?;
    if commit_then_pending {
      pending::<()>().await;
      return Err(ObjErr::Cancelled);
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

impl ObjStreamStore for BareFaultObjStore {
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

fn poll_until_suspended_and_cancel<F: Future>(fut: F) {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  assert!(pinned.as_mut().poll(&mut cx).is_pending());
  assert!(pinned.as_mut().poll(&mut cx).is_pending());
}

async fn open_engine(
  shard_id: u64,
  epoch: Epoch,
  obj: BareFaultObjStore,
) -> Result<Engine, Box<dyn Error>> {
  let mut cfg = LsmCfg::new(shard_id, epoch);
  cfg.durability = DurabilityMode::SyncWal;
  let cache = MockHybridCache::new(MockCacheCfg::default());
  Ok(LsmEngine::open_with_cache(cfg, obj, cache).await?)
}

#[hio::test]
async fn bare_sync_write_conflict_marks_uncertain_and_rejects_subsequent_writes() -> TestResult {
  let obj = BareFaultObjStore::new();
  let engine = open_engine(80, Epoch(1), obj.clone()).await?;
  assert!(!engine.needs_fenced_reopen());

  // Seed conflicting wal/1 bytes at the same epoch to trigger ManifestConflict.
  let wal1 = ObjKey::parse(&wal_key_str(80, 1))?;
  let cond = PutCond::fence("shard:80", Epoch(1))
    .with_match(PutMatch::IfAbsent)
    .with_codec(CodecKind::Raw);
  let _ = obj.inner.put(&wal1, b"conflicting-wal-bytes", cond).await?;

  let err = engine
    .write_batch(
      vec![WalOp::put(b"k1".to_vec(), b"v1".to_vec())],
      Some(DurabilityMode::SyncWal),
    )
    .await
    .expect_err("conflicting wal/1 must fail");
  assert!(matches!(err, LsmErr::ManifestConflict { version: 1 }));
  assert!(engine.needs_fenced_reopen());

  let puts_before = obj.state.borrow().put_calls;
  let sync_err = engine
    .write_batch(
      vec![WalOp::put(b"k2".to_vec(), b"v2".to_vec())],
      Some(DurabilityMode::SyncWal),
    )
    .await
    .expect_err("subsequent bare SyncWal write must fail fast with Uncertain");
  assert_eq!(sync_err, LsmErr::Uncertain);

  let async_err = engine
    .write_batch(
      vec![WalOp::put(b"k3".to_vec(), b"v3".to_vec())],
      Some(DurabilityMode::AsyncBatch),
    )
    .await
    .expect_err("subsequent bare AsyncBatch write must fail fast with Uncertain");
  assert_eq!(async_err, LsmErr::Uncertain);

  let gated_err = engine
    .write_registered_sync(
      vec![WalOp::put(b"k4".to_vec(), b"v4".to_vec())],
      Some(engine.begin_commit_ts(10, 1)),
      Vec::new(),
    )
    .await
    .expect_err("subsequent write_registered_sync must fail fast with Uncertain");
  assert_eq!(gated_err, LsmErr::Uncertain);
  assert_eq!(obj.state.borrow().put_calls, puts_before);
  Ok(())
}

#[hio::test]
async fn bare_sync_write_cancel_marks_uncertain_until_fenced_reopen() -> TestResult {
  let obj = BareFaultObjStore::new();
  let engine = open_engine(81, Epoch(1), obj.clone()).await?;
  assert!(!engine.needs_fenced_reopen());

  obj.state.borrow_mut().commit_then_pending_key = Some(wal_key_str(81, 1));
  poll_until_suspended_and_cancel(engine.write_batch(
    vec![WalOp::put(b"k1".to_vec(), b"v1".to_vec())],
    Some(DurabilityMode::SyncWal),
  ));
  assert!(engine.needs_fenced_reopen());

  let next_err = engine
    .write_batch(
      vec![WalOp::put(b"k2".to_vec(), b"v2".to_vec())],
      Some(DurabilityMode::SyncWal),
    )
    .await
    .expect_err("bare write after cancelled unconfirmed sync write must return Uncertain");
  assert_eq!(next_err, LsmErr::Uncertain);

  let reopened = open_engine(81, Epoch(2), obj).await?;
  assert!(!reopened.needs_fenced_reopen());
  assert_eq!(reopened.get(b"k1").await?, Some(b"v1".to_vec()));
  assert_eq!(reopened.next_seq(), 2);
  let seq2 = reopened
    .write_batch(
      vec![WalOp::put(b"k2".to_vec(), b"v2".to_vec())],
      Some(DurabilityMode::SyncWal),
    )
    .await?;
  assert_eq!(seq2, 2);
  Ok(())
}
