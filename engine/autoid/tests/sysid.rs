//! Stateless global identifier allocation across independent compute nodes.
use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_autoid::{AutoIdCfg, AutoIdErr, AutoIdKind, KvAutoIdStore, SysIdAllocator};
use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_catalog::{FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, autoid_key, is_user_oid};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestError = Box<dyn error::Error>;
type TestResult = Result<(), TestError>;
type TestAllocator = SysIdAllocator<KvAutoIdStore<FaultKvStore>>;

#[derive(Default)]
struct FaultCtrl {
  commit_cnt: Cell<usize>,
  injected_commit_err: RefCell<Option<KvErr>>,
}

#[derive(Clone)]
struct FaultKvStore {
  inner: ScopedMemKvStore,
  ctrl: Rc<FaultCtrl>,
}

impl FaultKvStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      ctrl: Rc::new(FaultCtrl::default()),
    }
  }

  fn commit_cnt(&self) -> usize {
    self.ctrl.commit_cnt.get()
  }

  fn inject_commit_conflict(&self) {
    *self.ctrl.injected_commit_err.borrow_mut() = Some(KvErr::Conflict);
  }
}

struct FaultKvTxn {
  inner: ScopedMemKvTxn,
  ctrl: Rc<FaultCtrl>,
}

impl KvTxn for FaultKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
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

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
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
    fence_li: &[anydb_spi_kv::ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.ctrl.commit_cnt.set(self.ctrl.commit_cnt.get() + 1);
    let injected = self.ctrl.injected_commit_err.borrow_mut().take();
    if let Some(err) = injected {
      let _ = self.inner.rollback().await;
      return Err(err);
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for FaultKvStore {
  type Txn = FaultKvTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<anydb_spi_kv::ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<anydb_spi_kv::VersionedVal>> {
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
    fence_li: &[anydb_spi_kv::ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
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
    Ok(FaultKvTxn {
      inner: self.inner.begin(deadline).await?,
      ctrl: Rc::clone(&self.ctrl),
    })
  }
}

fn allocator(store: FaultKvStore) -> Result<TestAllocator, TestError> {
  Ok(SysIdAllocator::new(
    KvAutoIdStore::new(store),
    AutoIdCfg::default(),
  )?)
}

#[test]
fn two_node_share_one_disjoint_physical_table_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let backend = cluster.scoped_by_name("anydb")?;
    let node_a = allocator(FaultKvStore::new(backend.clone()))?;
    let node_b = allocator(FaultKvStore::new(backend))?;
    let budget = TimeoutBudget::empty();
    let mut seen = Vec::new();
    for _ in 0..32 {
      let id = node_a.next_phys_table_id(0, budget).await?;
      assert!(id >= FIRST_USER_PHYS_TABLE_ID);
      assert!(!seen.contains(&id));
      seen.push(id);
    }
    for _ in 0..32 {
      let id = node_b.next_phys_table_id(0, budget).await?;
      assert!(id >= FIRST_USER_PHYS_TABLE_ID);
      assert!(!seen.contains(&id));
      seen.push(id);
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn oid_domain_start_above_the_bootstrap_reservation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let backend = cluster.scoped_by_name("anydb")?;
    let node_a = allocator(FaultKvStore::new(backend.clone()))?;
    let node_b = allocator(FaultKvStore::new(backend))?;
    let budget = TimeoutBudget::empty();
    let org = OrgId::new(7);
    let db = DatabaseId::new(9);
    let mut seen = Vec::new();
    for _ in 0..16 {
      let oid = node_a.next_oid(org, db, 0, budget).await?;
      assert!(is_user_oid(oid));
      assert!(!seen.contains(&oid));
      seen.push(oid);
    }
    for _ in 0..16 {
      let oid = node_b.next_oid(org, db, 0, budget).await?;
      assert!(is_user_oid(oid));
      assert!(!seen.contains(&oid));
      seen.push(oid);
    }
    // A different database owns an independent OID watermark.
    let other = node_a.next_oid(org, DatabaseId::new(10), 0, budget).await?;
    assert_eq!(other, FIRST_USER_OID);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_reservation_reuses_cache_without_second_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let fault = FaultKvStore::new(cluster.scoped_by_name("anydb")?);
    let node = allocator(fault.clone())?;
    let budget = TimeoutBudget::empty();
    let first = node
      .next_oid(OrgId::new(1), DatabaseId::new(2), 0, budget)
      .await?;
    let second = node
      .next_oid(OrgId::new(1), DatabaseId::new(2), 0, budget)
      .await?;
    assert!(second > first);
    assert_eq!(fault.commit_cnt(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn reservation_retries_a_bounded_cas_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let fault = FaultKvStore::new(cluster.scoped_by_name("anydb")?);
    let node = allocator(fault.clone())?;
    fault.inject_commit_conflict();
    let oid = node
      .next_oid(OrgId::new(1), DatabaseId::new(2), 0, TimeoutBudget::empty())
      .await?;
    assert!(is_user_oid(oid));
    assert_eq!(fault.commit_cnt(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn oid_headroom_fails_without_burning_the_last_value() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let backend = cluster.scoped_by_name("anydb")?;
    let node = allocator(FaultKvStore::new(backend.clone()))?;
    let budget = TimeoutBudget::empty();
    let org = OrgId::new(1);
    let db = DatabaseId::new(2);
    let max = i64::from(u32::MAX);
    let key = autoid_key(org.get(), db.get(), AutoIdKind::Oid.tag(), 0, 0);
    let fence = backend.shard_fence(&key)?;
    let mut txn = backend.begin(None).await?;
    txn.put(key, (max - 1).to_be_bytes().to_vec())?;
    txn.commit(&[fence], None).await?;
    assert_eq!(node.next_oid(org, db, 0, budget).await?, u32::MAX);
    assert!(matches!(
      node.next_oid(org, db, 0, budget).await,
      Err(AutoIdErr::Overflow { max: _ })
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
