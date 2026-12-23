//! r11k3: unconfirmed table-lock applications are reconciled against the
//! durable rows and retried from an independent cleanup queue.

use std::{cell::Cell, error, rc::Rc};

use anydb_base::{LeaseOwnerId, TimeoutBudget, Tso};
use anydb_catalog::{
  Catalog, TableLockAcquire, TableLockHolderId, TableLockScope, parse_table_lock_holder_key,
  table_lock_guard_key, table_lock_holder_prefix,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use hio::MockRuntime;
use hlc_clock::HlcTs;
use ordkey::prefix_end;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Fault injected into one table-lock application.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
  /// No fault armed.
  None,
  /// Commit applies but its response is lost.
  CommitLost,
  /// The post-commit recheck timestamp fetch fails.
  RecheckTso,
  /// Commit response is lost and the first cancel cleanup fails.
  CommitLostCleanupFail,
}

fn owner(byte: u8) -> LeaseOwnerId {
  LeaseOwnerId::new([byte; 16])
}

fn holder(holder_id: u64, owner_byte: u8) -> TableLockHolderId {
  TableLockHolderId {
    holder_id,
    owner_id: owner(owner_byte),
  }
}

fn scope() -> TableLockScope {
  TableLockScope {
    org_id: 1,
    db_id: 2,
    table_id: 4,
  }
}

fn guard_key(scope: TableLockScope) -> Vec<u8> {
  table_lock_guard_key(scope.org_id, scope.db_id, scope.table_id)
}

/// Mock store with deterministic commit, recheck and cleanup faults.
#[derive(Clone)]
struct HookClient {
  inner: ScopedMemKvStore,
  fault: Rc<Cell<Fault>>,
  fail_release_get: Rc<Cell<bool>>,
  release_key: Rc<Vec<u8>>,
  fail_next_begin: Rc<Cell<bool>>,
}

impl HookClient {
  fn new(cluster: &MockKvCluster, release_key: Vec<u8>) -> Result<Self, Box<dyn error::Error>> {
    Ok(Self {
      inner: cluster.scoped_by_name("anydb")?,
      fault: Rc::new(Cell::new(Fault::None)),
      fail_release_get: Rc::new(Cell::new(false)),
      release_key: Rc::new(release_key),
      fail_next_begin: Rc::new(Cell::new(false)),
    })
  }

  fn arm(&self, fault: Fault) {
    self.fault.set(fault);
  }

  fn fault_handle(&self) -> Rc<Cell<Fault>> {
    Rc::clone(&self.fault)
  }

  fn on_committed(&self) -> KvResult<()> {
    match self.fault.replace(Fault::None) {
      Fault::None => Ok(()),
      Fault::CommitLost => Err(KvErr::Unavailable("injected commit response loss".into())),
      Fault::CommitLostCleanupFail => {
        self.fail_release_get.set(true);
        Err(KvErr::Unavailable("injected commit response loss".into()))
      }
      Fault::RecheckTso => {
        self.fail_next_begin.set(true);
        Ok(())
      }
    }
  }
}

struct HookTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  client: HookClient,
}

impl KvTxn for HookTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if self.client.fail_release_get.get() && key == self.client.release_key.as_slice() {
      self.client.fail_release_get.set(false);
      return Err(KvErr::Unavailable(
        "injected table-lock cleanup failure".into(),
      ));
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

  async fn commit(self, deadline: Option<DeadlineMs>) -> KvResult<CommitRes> {
    let res = self.inner.commit(deadline).await?;
    self.client.on_committed()?;
    Ok(res)
  }

  async fn commit_fenced(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    let res = self.inner.commit_fenced(fence_li, deadline).await?;
    self.client.on_committed()?;
    Ok(res)
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for HookClient {
  type Txn = HookTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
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
    if self.fail_release_get.get() && key == self.release_key.as_slice() {
      self.fail_release_get.set(false);
      return Err(KvErr::Unavailable(
        "injected table-lock cleanup failure".into(),
      ));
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
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(item_li, deadline).await
  }

  async fn write_batch_fenced(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self
      .inner
      .write_batch_fenced(fence_li, item_li, deadline)
      .await
  }

  async fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.inner.delete_range(start, end, deadline).await
  }

  async fn delete_range_fenced(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range_fenced(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    if self.fail_next_begin.replace(false) {
      return Err(KvErr::Unavailable("injected recheck begin failure".into()));
    }
    let inner = self.inner.begin(deadline).await?;
    Ok(HookTxn {
      inner,
      client: self.clone(),
    })
  }
}

fn expect_err<T>(result: Result<T, anydb_catalog::Error>, label: &str) -> TestResult {
  match result {
    Ok(_) => Err(format!("{label}: expected an error").into()),
    Err(_) => Ok(()),
  }
}

async fn holder_keys_for(
  catalog: &Catalog<HookClient>,
  scope: TableLockScope,
  holder: TableLockHolderId,
  mode: u8,
  budget: TimeoutBudget,
) -> Result<Vec<Vec<u8>>, Box<dyn error::Error>> {
  let begin = table_lock_holder_prefix(scope.org_id, scope.db_id, scope.table_id);
  let end = prefix_end(&begin).ok_or("missing holder prefix end")?;
  let t = catalog.backend().begin(None).await?.start_ts();
  let ts = Tso::compose(t.physical_ms, u64::from(t.logical))?.get();
  let (rows, _) = catalog.scan_page_at(begin, end, ts, 64, budget).await?;
  Ok(
    rows
      .into_iter()
      .filter_map(|(key, _)| {
        let (org_id, db_id, table_id, row_owner, row_holder, row_mode, _) =
          parse_table_lock_holder_key(&key)?;
        (org_id == scope.org_id
          && db_id == scope.db_id
          && table_id == scope.table_id
          && row_owner == holder.owner_id
          && row_holder == holder.holder_id
          && row_mode == mode)
          .then_some(key)
      })
      .collect(),
  )
}

async fn assert_no_lock_rows(
  catalog: &Catalog<HookClient>,
  scope: TableLockScope,
  holder: TableLockHolderId,
  mode: u8,
  budget: TimeoutBudget,
) -> TestResult {
  assert!(
    holder_keys_for(catalog, scope, holder, mode, budget)
      .await?
      .is_empty(),
    "holder row remains"
  );
  assert_eq!(
    catalog.get_raw(&guard_key(scope), budget).await?,
    None,
    "guard row remains"
  );
  Ok(())
}

async fn assert_exclusive_reacquirable(
  catalog: &Catalog<HookClient>,
  scope: TableLockScope,
  failed: TableLockHolderId,
  budget: TimeoutBudget,
) -> TestResult {
  let next = holder(91, 9);
  assert_eq!(
    catalog.acquire_table_lock(scope, next, 7, budget).await?,
    TableLockAcquire::Acquired
  );
  assert!(
    holder_keys_for(catalog, scope, failed, 7, budget)
      .await?
      .is_empty()
  );
  assert!(catalog.release_table_lock(scope, next, 7, budget).await?);
  assert_eq!(catalog.get_raw(&guard_key(scope), budget).await?, None);
  Ok(())
}

#[test]
fn r11k3_commit_response_lost_releases_holder() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let scope = scope();
    let failed = holder(11, 3);
    let client = HookClient::new(&cluster, guard_key(scope))?;
    client.arm(Fault::CommitLost);
    let catalog = Catalog::new(client)?;
    let budget = TimeoutBudget::empty();
    expect_err(
      catalog.acquire_table_lock(scope, failed, 7, budget).await,
      "commit response loss",
    )?;
    assert_no_lock_rows(&catalog, scope, failed, 7, budget).await?;
    assert_exclusive_reacquirable(&catalog, scope, failed, budget).await
  })
}

#[test]
fn r11k3_recheck_tso_failure_releases_holder() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let scope = scope();
    let failed = holder(21, 4);
    let client = HookClient::new(&cluster, guard_key(scope))?;
    client.arm(Fault::RecheckTso);
    let catalog = Catalog::new(client)?;
    let budget = TimeoutBudget::empty();
    expect_err(
      catalog.acquire_table_lock(scope, failed, 7, budget).await,
      "recheck tso failure",
    )?;
    assert_no_lock_rows(&catalog, scope, failed, 7, budget).await?;
    assert_exclusive_reacquirable(&catalog, scope, failed, budget).await
  })
}

#[test]
fn r11k3_cancel_cleanup_failure_stays_queued_until_retried() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let scope = scope();
    let failed = holder(41, 6);
    let client = HookClient::new(&cluster, guard_key(scope))?;
    client.arm(Fault::CommitLostCleanupFail);
    let catalog = Catalog::new(client)?;
    let budget = TimeoutBudget::empty();
    expect_err(
      catalog.acquire_table_lock(scope, failed, 7, budget).await,
      "cancel cleanup failure",
    )?;
    assert!(
      !holder_keys_for(&catalog, scope, failed, 7, budget)
        .await?
        .is_empty(),
      "the failed cleanup must leave the holder row queued"
    );
    assert!(
      catalog.get_raw(&guard_key(scope), budget).await?.is_some(),
      "the failed cleanup must leave the guard row queued"
    );
    assert!(catalog.flush_table_lock_pending(budget).await?);
    assert_no_lock_rows(&catalog, scope, failed, 7, budget).await?;
    assert_exclusive_reacquirable(&catalog, scope, failed, budget).await
  })
}

#[test]
fn r11k3_failed_mode_keeps_pre_existing_modes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let scope = scope();
    let held = holder(51, 7);
    let client = HookClient::new(&cluster, guard_key(scope))?;
    let fault_handle = client.fault_handle();
    let catalog = Catalog::new(client)?;
    let budget = TimeoutBudget::empty();
    assert_eq!(
      catalog.acquire_table_lock(scope, held, 0, budget).await?,
      TableLockAcquire::Acquired
    );
    // Arm the fault after the mode-0 row is durable.
    assert_eq!(fault_handle.get(), Fault::None);
    fault_handle.set(Fault::CommitLost);
    expect_err(
      catalog.acquire_table_lock(scope, held, 7, budget).await,
      "second mode commit loss",
    )?;
    assert!(
      !holder_keys_for(&catalog, scope, held, 0, budget)
        .await?
        .is_empty(),
      "the pre-existing mode row must survive cleanup"
    );
    assert!(
      holder_keys_for(&catalog, scope, held, 7, budget)
        .await?
        .is_empty()
    );
    let guard = catalog
      .get_raw(&guard_key(scope), budget)
      .await?
      .expect("guard row remains for mode 0");
    assert_eq!(u16::from_be_bytes([guard[8], guard[9]]), 1);
    assert_eq!(
      catalog
        .check_table_lock_conflict(scope, holder(52, 8), 7, budget)
        .await?,
      TableLockAcquire::Conflict
    );
    assert!(catalog.release_table_lock(scope, held, 0, budget).await?);
    assert_eq!(catalog.get_raw(&guard_key(scope), budget).await?, None);
    Ok(())
  })
}
