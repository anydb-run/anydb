//! Regression tests for LR2_41 (K9): `memtable_max_byte` bounds and group-commit failure paths.

use core::{cell::RefCell, error::Error, future::Future};
use std::rc::Rc;

use anydb_kv_format::WalOp;
use anydb_kv_lsm::{
  DEFAULT_MEMTABLE_MAX_BYTE, DurabilityMode, LsmCfg, LsmEngine, LsmErr, wal_key_str,
};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;
use hio_exec::join;

type TestResult = Result<(), Box<dyn Error>>;
type Engine = LsmEngine<FailOnceObjStore, PlatDriver, MockHybridCache>;

const MAX_MEMTABLE_MAX_BYTE: usize = 512 * 1024 * 1024;

#[derive(Clone)]
struct FailOnceObjStore {
  inner: MemObjStore,
  fail_keys: Rc<RefCell<Vec<String>>>,
  fence_calls: Rc<RefCell<usize>>,
}

impl FailOnceObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      fail_keys: Rc::new(RefCell::new(Vec::new())),
      fence_calls: Rc::new(RefCell::new(0)),
    }
  }

  fn fail_put(&self, key: String) {
    self.fail_keys.borrow_mut().push(key);
  }

  fn take_fail(&self, key: &ObjKey) -> bool {
    let mut keys = self.fail_keys.borrow_mut();
    if let Some(idx) = keys.iter().position(|k| k.as_str() == key.as_str()) {
      keys.remove(idx);
      true
    } else {
      false
    }
  }

  fn fence_calls(&self) -> usize {
    *self.fence_calls.borrow()
  }
}

impl ObjStore for FailOnceObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if self.take_fail(key) {
      return Err(ObjErr::Backend(Box::from("injected wal put failure")));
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
    *self.fence_calls.borrow_mut() += 1;
    self.inner.fence_epoch(scope, epoch).await
  }

  async fn prefix_empty(&self, prefix: &str, start_after: Option<&ListCursor>) -> ObjResult<bool> {
    self.inner.prefix_empty(prefix, start_after).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
}

impl ObjStreamStore for FailOnceObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    if self.take_fail(&init.key) {
      return Err(ObjErr::Backend(Box::from("injected wal put failure")));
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

#[test]
fn memtable_max_byte_validation_enforces_upper_bound() -> TestResult {
  for valid in [
    1,
    DEFAULT_MEMTABLE_MAX_BYTE,
    128 * 1024 * 1024,
    MAX_MEMTABLE_MAX_BYTE,
  ] {
    let mut cfg = LsmCfg::new(41, Epoch(1));
    cfg.memtable_max_byte = valid;
    cfg.validate()?;
  }

  for invalid in [0, MAX_MEMTABLE_MAX_BYTE + 1, u32::MAX as usize, usize::MAX] {
    let mut cfg = LsmCfg::new(41, Epoch(1));
    cfg.memtable_max_byte = invalid;
    let err = cfg
      .validate()
      .expect_err("out-of-range memtable_max_byte must fail");
    assert!(
      matches!(err, LsmErr::InvalidCfg(_)),
      "expected InvalidCfg for {invalid}, got {err:?}"
    );
  }
  Ok(())
}

#[hio::test]
async fn open_rejects_oversized_memtable_before_fencing() -> TestResult {
  let obj = FailOnceObjStore::new();
  let mut cfg = LsmCfg::new(42, Epoch(1));
  cfg.memtable_max_byte = MAX_MEMTABLE_MAX_BYTE + 1;
  let cache = MockHybridCache::new(MockCacheCfg::default());
  let err = match Engine::open_with_cache(cfg, obj.clone(), cache).await {
    Ok(_) => {
      return Err(Box::from(
        "expected open_with_cache to reject oversized memtable",
      ));
    }
    Err(err) => err,
  };
  assert!(matches!(err, LsmErr::InvalidCfg(_)));
  assert_eq!(obj.fence_calls(), 0);
  Ok(())
}

#[hio::test]
async fn sync_group_commit_failure_preserves_error_and_advances_durable_seq() -> TestResult {
  let obj = FailOnceObjStore::new();
  let mut cfg = LsmCfg::new(43, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  cfg.wal_group_max_records = 4;
  let cache = MockHybridCache::new(MockCacheCfg::default());
  let engine: Engine = LsmEngine::open_with_cache(cfg, obj.clone(), cache).await?;

  let seq1 = engine
    .write_batch(
      vec![WalOp::put(b"k1".to_vec(), b"v1".to_vec())],
      Some(DurabilityMode::SyncWal),
    )
    .await?;
  assert_eq!(seq1, 1);
  assert_eq!(engine.durable_wal_seq(), 1);
  assert_eq!(engine.next_seq(), 2);

  // Coalesce two concurrent sync waiters into segment 2 and fail that segment upload.
  obj.fail_put(wal_key_str(43, 2));
  let (r2, r3) = join(
    engine.write_batch(
      vec![WalOp::put(b"k2".to_vec(), b"v2".to_vec())],
      Some(DurabilityMode::SyncWal),
    ),
    engine.write_batch(
      vec![WalOp::put(b"k3".to_vec(), b"v3".to_vec())],
      Some(DurabilityMode::SyncWal),
    ),
  )
  .await;

  assert_eq!(engine.durable_wal_seq(), 1);
  assert_eq!(engine.next_seq(), 2);
  let err2 = r2.expect_err("segment 2 failure must fail waiter 2");
  let err3 = r3.expect_err("segment 2 failure must fail waiter 3");
  assert!(
    matches!(err2, LsmErr::Obj(_)),
    "expected Obj error, got {err2:?}"
  );
  assert!(
    matches!(err3, LsmErr::Obj(_)),
    "expected Obj error, got {err3:?}"
  );
  assert_ne!(err2, LsmErr::Closed);
  assert_ne!(err3, LsmErr::Closed);
  assert!(engine.needs_fenced_reopen());

  let blocked = engine
    .write_batch(
      vec![WalOp::put(b"k4".to_vec(), b"v4".to_vec())],
      Some(DurabilityMode::SyncWal),
    )
    .await;
  assert_eq!(blocked, Err(LsmErr::Uncertain));

  let mut cfg2 = LsmCfg::new(43, Epoch(2));
  cfg2.durability = DurabilityMode::SyncWal;
  cfg2.wal_group_max_records = 4;
  let cache2 = MockHybridCache::new(MockCacheCfg::default());
  let reopened: Engine = LsmEngine::open_with_cache(cfg2, obj, cache2).await?;
  assert!(!reopened.needs_fenced_reopen());

  let next = reopened
    .write_batch(
      vec![WalOp::put(b"k4".to_vec(), b"v4".to_vec())],
      Some(DurabilityMode::SyncWal),
    )
    .await?;
  assert_eq!(next, 2);
  assert_eq!(reopened.next_seq(), 3);
  reopened.close().await?;
  Ok(())
}
