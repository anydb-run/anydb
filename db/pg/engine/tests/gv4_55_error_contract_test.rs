//! Error-contract regression tests for GV4_55: structured tenant
//! `Undetermined` pass-through and partition timeout classification.

use core::cell::Cell;
use std::{error::Error as StdError, rc::Rc};

use anydb_base::{Error as BaseError, TimeoutKind};
use anydb_mock_kv::MemKvStore;
use anydb_partition::Error as PartitionError;
use anydb_pg_engine::{
  Error,
  instance::is_tenant_spi_conflict,
  partition_host::{part_err, scan_budget_err},
};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_tenant::{TenantErr, TenantPlaneSpi};
use anydb_spi_type::{DeadlineMs, EngineMask, Epoch, TenantId};
use anydb_store::Error as StoreError;
use anydb_tenant::TenantPlane;
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn StdError>>;

#[derive(Clone)]
struct FaultStore {
  inner: MemKvStore,
  fail_get: Rc<Cell<bool>>,
}

struct FaultTxn {
  inner: <MemKvStore as KvStore>::Txn,
  fail_get: Rc<Cell<bool>>,
}

impl KvTxn for FaultTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn set_txn_source(&mut self, source: u64) {
    self.inner.set_txn_source(source);
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if self.fail_get.get() {
      return Err(KvErr::Undetermined);
    }
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for FaultStore {
  type Txn = FaultTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    if self.fail_get.get() {
      return Err(KvErr::Undetermined);
    }
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(FaultTxn {
      inner: self.inner.begin(deadline).await?,
      fail_get: Rc::clone(&self.fail_get),
    })
  }
}

#[test]
fn tenant_spi_conflict_is_classified_structurally() {
  assert!(is_tenant_spi_conflict(&TenantErr::Undetermined));
  assert!(!is_tenant_spi_conflict(&TenantErr::Backend(Box::from(
    "transaction outcome undetermined"
  ))));
}

#[test]
fn undetermined_kv_error_passes_through_tenant_plane() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let fail_get = Rc::new(Cell::new(false));
    let store = FaultStore {
      inner: MemKvStore::new(),
      fail_get: Rc::clone(&fail_get),
    };
    let plane = TenantPlane::new(store).map_err(|err| err.to_string())?;
    plane
      .bootstrap_root(EngineMask::ALL)
      .await
      .map_err(|err| err.to_string())?;

    fail_get.set(true);
    let err = TenantPlaneSpi::load_tenant(&plane, TenantId::ROOT)
      .await
      .expect_err("an undetermined tenant read must fail");
    assert_eq!(err, TenantErr::Undetermined);
    assert!(is_tenant_spi_conflict(&err));
    Ok(())
  }))
}

#[test]
fn partition_errors_preserve_structured_timeouts() {
  let timeout = scan_budget_err(BaseError::Timeout(TimeoutKind::Statement));
  assert!(matches!(timeout, Error::Timeout(TimeoutKind::Statement)));

  let preserved = scan_budget_err(BaseError::Conflict);
  assert!(matches!(
    preserved,
    Error::Store(store) if matches!(store.as_ref(), StoreError::Base(BaseError::Conflict))
  ));

  let timeout = part_err(Error::Timeout(TimeoutKind::Statement));
  assert!(matches!(
    timeout,
    PartitionError::Timeout(TimeoutKind::Statement)
  ));

  let store_timeout = part_err(Error::Store(Box::new(StoreError::Timeout(
    TimeoutKind::Lock,
  ))));
  assert!(matches!(
    store_timeout,
    PartitionError::Timeout(TimeoutKind::Lock)
  ));

  let session = part_err(Error::Session(Box::new(String::from(
    "statement timeout expired",
  ))));
  assert!(matches!(session, PartitionError::Host(_)));
}
