//! Regression tests for CL1_01 uncertain commit lifecycle and partial retry recovery.

use core::{
  cell::RefCell,
  error::Error,
  future::{Future, pending},
  pin::pin,
  task::{Context, Waker},
};
use std::rc::Rc;

use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr, ReadSpan, wal_key_str};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjData, ObjErr, ObjKey,
  ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;
use hio_exec::join;

type TestResult = Result<(), Box<dyn Error>>;
type Engine = LsmEngine<FaultObjStore, PlatDriver, MockHybridCache>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FaultMode {
  Fail,
  Pending,
  CommitThenPending,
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
    if let Some(fault) = self.take_fault(key) {
      match fault {
        FaultMode::Fail => return Err(ObjErr::Backend(Box::from("injected put failure"))),
        FaultMode::Pending => {
          pending::<()>().await;
          return Err(ObjErr::Cancelled);
        }
        FaultMode::CommitThenPending => {
          let _ = self.inner.put(key, data, cond).await?;
          pending::<()>().await;
          return Err(ObjErr::Cancelled);
        }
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
    if let Some(fault) = self.take_fault(&key) {
      match fault {
        FaultMode::Fail => return Err(ObjErr::Backend(Box::from("injected put failure"))),
        FaultMode::Pending => {
          pending::<()>().await;
          return Err(ObjErr::Cancelled);
        }
        FaultMode::CommitThenPending => {
          let _ = self.inner.put_stream(init, next_chunk).await?;
          pending::<()>().await;
          return Err(ObjErr::Cancelled);
        }
      }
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
  open_engine_at(shard_id, Epoch(1), obj).await
}

async fn open_engine_at(
  shard_id: u64,
  epoch: Epoch,
  obj: FaultObjStore,
) -> Result<Engine, Box<dyn Error>> {
  let mut cfg = LsmCfg::new(shard_id, epoch);
  cfg.durability = DurabilityMode::SyncWal;
  let cache = MockHybridCache::new(MockCacheCfg::default());
  Ok(LsmEngine::open_with_cache(cfg, obj, cache).await?)
}

fn registered_write(
  engine: &Engine,
  ts: (u64, u32),
  op: WalOp,
) -> impl Future<Output = Result<u64, LsmErr>> {
  engine.write_registered_sync(
    vec![op],
    Some(engine.begin_commit_ts(ts.0, ts.1)),
    Vec::new(),
  )
}

#[hio::test]
async fn partial_retry_subset_clears_uncertain_after_all_rows_commit() -> TestResult {
  let obj = FaultObjStore::new();
  let engine = open_engine(60, obj.clone()).await?;
  assert!(!engine.needs_fenced_reopen());

  // AsyncBatch records stay in `pending_wal`; the next sync group commit would pack
  // them into the same contiguous segment, keying it by the async seq 1 instead of
  // seq 2. Flush first so the async record seals its own segment and the sync batch
  // deterministically starts a new segment keyed by seq 2.
  let pending_seq = engine
    .write_batch(
      vec![WalOp::put(b"pending".to_vec(), b"v".to_vec())],
      Some(DurabilityMode::AsyncBatch),
    )
    .await?;
  assert_eq!(pending_seq, 1);
  assert_eq!(engine.flush_wal().await?, Some(1));
  assert_eq!(engine.durable_wal_seq(), 1);

  let first_op = WalOp::put(b"k1".to_vec(), b"v1".to_vec());
  let second_op = WalOp::put(b"k2".to_vec(), b"v2".to_vec());
  // Fail only the sync batch segment (seq 2); the pending segment (seq 1) commits.
  obj.inject(wal_key_str(60, 2), FaultMode::Fail);
  let (first_res, second_res) = join(
    registered_write(&engine, (9, 1), first_op.clone()),
    registered_write(&engine, (9, 2), second_op.clone()),
  )
  .await;
  assert!(first_res.is_err());
  assert!(second_res.is_err());
  assert_eq!(engine.durable_wal_seq(), 1);
  // The complete bounded segment is still retryable, so no fenced reopen is required yet.
  assert!(!engine.needs_fenced_reopen());
  assert!(engine.blocks_snapshot((9, 1), ReadSpan::Point(b"k1")));
  assert!(engine.min_in_flight_commit_ts().is_some());

  // Retrying only the first row resolves its exact saved sequence without clearing the second.
  let seq2 = engine
    .write_registered_sync(
      vec![first_op.clone()],
      Some(engine.begin_commit_ts(9, 1)),
      Vec::new(),
    )
    .await?;
  assert_eq!(seq2, 2);
  assert!(engine.blocks_snapshot((9, 2), ReadSpan::Point(b"k2")));

  // Retrying the remaining row retires the uncertain floor and allows snapshots again.
  let seq3 = engine
    .write_registered_sync(
      vec![second_op],
      Some(engine.begin_commit_ts(9, 2)),
      Vec::new(),
    )
    .await?;
  assert_eq!(seq3, 3);
  assert!(!engine.blocks_snapshot((9, 2), ReadSpan::Point(b"k2")));
  assert_eq!(engine.min_in_flight_commit_ts(), None);
  assert!(!engine.needs_fenced_reopen());
  assert_eq!(engine.get(b"k1").await?, Some(b"v1".to_vec()));
  assert_eq!(engine.get(b"k2").await?, Some(b"v2".to_vec()));
  Ok(())
}

#[hio::test]
async fn empty_write_retry_does_not_leave_uncertain_forever() -> TestResult {
  let obj = FaultObjStore::new();
  let engine = open_engine(61, obj.clone()).await?;
  obj.inject(wal_key_str(61, 1), FaultMode::CommitThenPending);
  poll_until_suspended_and_cancel(
    engine.write_registered_sync(Vec::new(), Some(engine.begin_commit_ts(11, 0)), Vec::new()),
    2,
  );
  assert!(engine.blocks_snapshot((11, 0), ReadSpan::Point(b"any")));
  let seq = engine
    .write_registered_sync(Vec::new(), Some(engine.begin_commit_ts(11, 0)), Vec::new())
    .await?;
  assert_eq!(seq, 1);
  assert!(!engine.blocks_snapshot((11, 0), ReadSpan::Point(b"any")));
  assert_eq!(engine.min_in_flight_commit_ts(), None);
  assert!(!engine.needs_fenced_reopen());
  Ok(())
}

#[hio::test]
async fn mismatched_retry_keeps_fail_closed_uncertain_floor() -> TestResult {
  let obj = FaultObjStore::new();
  let engine = open_engine(62, obj.clone()).await?;
  obj.inject(wal_key_str(62, 1), FaultMode::Pending);
  poll_until_suspended_and_cancel(
    engine.write_registered_sync(
      vec![WalOp::put(b"k".to_vec(), b"old".to_vec())],
      Some(engine.begin_commit_ts(12, 3)),
      Vec::new(),
    ),
    2,
  );
  assert!(engine.blocks_snapshot((12, 3), ReadSpan::Point(b"k")));
  // A mismatched replay clears the retry segment, leaving only a fenced reopen.
  assert!(!engine.needs_fenced_reopen());
  let seq = engine
    .write_registered_sync(
      vec![WalOp::put(b"k".to_vec(), b"new".to_vec())],
      Some(engine.begin_commit_ts(12, 4)),
      Vec::new(),
    )
    .await?;
  assert_eq!(seq, 1);
  assert!(engine.blocks_snapshot((12, 4), ReadSpan::Point(b"k")));
  assert_eq!(engine.min_in_flight_commit_ts(), Some((12, 3)));
  assert!(engine.needs_fenced_reopen());
  let reopened = open_engine_at(62, Epoch(2), obj.clone()).await?;
  assert!(!reopened.needs_fenced_reopen());
  assert!(!reopened.blocks_snapshot((12, 4), ReadSpan::Point(b"k")));
  Ok(())
}

#[hio::test]
async fn oversized_commit_loses_retry_segment_until_fenced_reopen() -> TestResult {
  let obj = FaultObjStore::new();
  let engine = open_engine(63, obj.clone()).await?;
  assert!(!engine.needs_fenced_reopen());
  obj.inject(wal_key_str(63, 1), FaultMode::Pending);
  let oversized_val = vec![7_u8; MAX_SMALL_OBJ_BYTE.saturating_add(4096)];
  poll_until_suspended_and_cancel(
    engine.write_registered_sync(
      vec![WalOp::put(b"big".to_vec(), oversized_val)],
      Some(engine.begin_commit_ts(13, 1)),
      Vec::new(),
    ),
    32,
  );
  assert!(engine.blocks_snapshot((13, 1), ReadSpan::Point(b"big")));
  assert_eq!(engine.min_in_flight_commit_ts(), Some((13, 1)));
  // An oversized batch cannot be replayed by an exact retry, so a fenced reopen is the only exit.
  assert!(engine.needs_fenced_reopen());
  let reopened = open_engine_at(63, Epoch(2), obj.clone()).await?;
  assert!(!reopened.needs_fenced_reopen());
  assert!(!reopened.blocks_snapshot((13, 1), ReadSpan::Point(b"big")));
  Ok(())
}
