//! Stateless global identifier allocation across independent compute nodes.
use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_autoid::{
  AutoIdCfg, AutoIdErr, AutoIdKey, AutoIdKind, GLOBAL_SHARD_CNT, KvAutoIdStore, SysIdAllocator,
  global_split,
};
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
use ihash::{HashSet, HashSetExt};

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
  rt.block_on(Box::pin(async {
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
  }))?;
  Ok(())
}

#[test]
fn oid_domain_start_above_the_bootstrap_reservation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
  }))?;
  Ok(())
}

#[test]
fn window_reservation_reuses_cache_without_second_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
  }))?;
  Ok(())
}

#[test]
fn reservation_retries_a_bounded_cas_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
  }))?;
  Ok(())
}

#[test]
fn oid_headroom_fails_without_burning_the_last_value() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
  }))?;
  Ok(())
}

#[test]
fn global_alloc_shards_across_nodes_and_batches_without_hot_row_contention() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let backend = cluster.scoped_by_name("anydb")?;
    let fault_a = FaultKvStore::new(backend.clone());
    let fault_b = FaultKvStore::new(backend.clone());
    let node_a = allocator(fault_a.clone())?;
    let node_b = allocator(fault_b.clone())?;
    let budget = TimeoutBudget::empty();

    let mut seen = HashSet::new();
    let mut shards = HashSet::new();
    for step in 0..256u64 {
      let id = node_a.next_global_id(4, step, budget).await?;
      assert!(id >= 64, "global_alloc id must be >= 64, got {id}");
      assert!(seen.insert(id), "duplicate global_alloc id {id}");
      let signed = i64::try_from(id)?;
      let (_seq, shard) = global_split(signed).ok_or("invalid global_alloc id")?;
      shards.insert(shard);
    }
    let min_shards = usize::try_from(GLOBAL_SHARD_CNT / 2)?;
    assert!(
      shards.len() >= min_shards,
      "expected >= {min_shards} shards, got {}",
      shards.len()
    );
    assert!(
      fault_a.commit_cnt() < 128,
      "expected window reuse across shards, got {} commits",
      fault_a.commit_cnt()
    );

    for step in 0..64u64 {
      let id = node_b.next_global_id(4, step, budget).await?;
      assert!(id >= 64);
      assert!(seen.insert(id), "cross-node collision on {id}");
    }

    let before_batch = fault_b.commit_cnt();
    let batch = node_b.next_global_id_batch(5, 16, 0, budget).await?;
    assert_eq!(batch.len(), 16);
    assert_eq!(fault_b.commit_cnt() - before_batch, 1);
    let mut seen_cat5 = HashSet::new();
    for id in batch {
      assert!(id >= 64);
      assert!(seen_cat5.insert(id), "batch collision on {id}");
    }

    let before_cat4_batch = fault_b.commit_cnt();
    let batch_cat4 = node_b.next_global_id_batch(4, 16, 0, budget).await?;
    assert_eq!(batch_cat4.len(), 16);
    assert!(fault_b.commit_cnt() - before_cat4_batch <= 1);
    for id in batch_cat4 {
      assert!(id >= 64);
      assert!(seen.insert(id), "cat4 batch collision on {id}");
    }
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn global_alloc_rejects_invalid_args_and_invalidates_per_category() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let backend = cluster.scoped_by_name("anydb")?;
    let fault = FaultKvStore::new(backend);
    let node = allocator(fault.clone())?;
    let budget = TimeoutBudget::empty();

    assert!(matches!(
      node.next_global_id(0, 0, budget).await,
      Err(AutoIdErr::Config { reason: _ })
    ));
    assert!(matches!(
      node.next_global_id_batch(0, 4, 0, budget).await,
      Err(AutoIdErr::Config { reason: _ })
    ));
    assert!(matches!(
      node.next_global_id_batch(4, 0, 0, budget).await,
      Err(AutoIdErr::EmptyBatch)
    ));

    let k4 = AutoIdKey::global_alloc(4, 0);
    let k5 = AutoIdKey::global_alloc(5, 0);
    assert_eq!(k4.kind(), AutoIdKind::GlobalAlloc.tag());
    assert_ne!(k4, k5);

    let _user_oid = node
      .next_oid(OrgId::new(1), DatabaseId::new(1), 0, budget)
      .await?;
    let id_cat4 = node.next_global_id(4, 0, budget).await?;
    let id_cat5 = node.next_global_id(5, 0, budget).await?;
    assert_ne!(id_cat4, id_cat5);

    assert_eq!(node.invalidate_org(1), 1);
    let _user_oid2 = node
      .next_oid(OrgId::new(1), DatabaseId::new(1), 0, budget)
      .await?;

    let dropped = node.invalidate_global(4);
    assert!(dropped > 0);
    assert_eq!(node.invalidate_global(0), 0);

    let before_refill = fault.commit_cnt();
    let after_inval = node.next_global_id(4, 0, budget).await?;
    assert_ne!(after_inval, id_cat4);
    assert!(fault.commit_cnt() > before_refill);
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn global_alloc_retries_cas_conflict_and_ignores_user_org_drop() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let backend = cluster.scoped_by_name("anydb")?;
    let fault = FaultKvStore::new(backend);
    let node = allocator(fault.clone())?;
    let budget = TimeoutBudget::empty();

    let mut seen = HashSet::new();
    fault.inject_commit_conflict();
    let first = node.next_global_id(4, 0, budget).await?;
    assert_eq!(fault.commit_cnt(), 2);
    assert!(seen.insert(first));

    let _oid = node
      .next_oid(OrgId::new(1), DatabaseId::new(1), 0, budget)
      .await?;
    node.remove_db(1, 1, budget).await?;
    node.remove_org(1, budget).await?;
    assert!(node.invalidate_global(4) > 0);

    for step in 0..8u64 {
      let id = node.next_global_id(4, step, budget).await?;
      assert!(
        seen.insert(id),
        "reused global_alloc id {id} after org drop"
      );
    }
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn global_seq_windows_amortize_writes_and_honor_explicit_floor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let backend = cluster.scoped_by_name("anydb")?;
    let fault_a = FaultKvStore::new(backend.clone());
    let fault_b = FaultKvStore::new(backend);
    let node_a = allocator(fault_a.clone())?;
    let node_b = allocator(fault_b.clone())?;
    let budget = TimeoutBudget::empty();

    let mut seen = Vec::new();
    for step in 0..64u64 {
      let id = node_a.next_global_seq(4, step, budget).await?;
      assert!(id >= 1);
      assert!(!seen.contains(&id));
      seen.push(id);
    }
    assert!(
      fault_a.commit_cnt() <= 8,
      "expected window reuse, got {} commits",
      fault_a.commit_cnt()
    );
    assert!(seen.iter().all(|id| (1..=64).contains(id)));

    for step in 0..32u64 {
      let id = node_b.next_global_seq(4, step, budget).await?;
      assert!(
        !seen.contains(&id),
        "cross-node duplicate global_seq id {id}"
      );
      seen.push(id);
    }

    assert_eq!(node_a.next_global_seq(5, 0, budget).await?, 1);
    assert!(matches!(
      node_a.next_global_seq(0, 0, budget).await,
      Err(AutoIdErr::Config { .. })
    ));

    let key = AutoIdKey::global_seq(6);
    assert_eq!(node_a.next_global_seq(6, 0, budget).await?, 1);
    node_a
      .force_rebase(key, AutoIdKind::GlobalSeq, 50, budget)
      .await?;
    assert_eq!(node_a.next_global_seq(6, 0, budget).await?, 51);
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}
