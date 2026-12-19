//! r11k3: unconfirmed table-lock applications are reconciled against the
//! durable rows and retried from an independent cleanup queue.

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, LeaseOwnerId, TimeoutBudget};
use anydb_catalog::{
  Catalog, TableLockAcquire, TableLockHolderId, TableLockScope, table_lock_guard_key,
  table_lock_holder_key,
};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  Route, ScanLockReq, ScanLockResp, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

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
  /// The post-commit active-lock scan fails.
  RecheckScan,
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

fn holder_key(scope: TableLockScope, holder: TableLockHolderId, mode: u8) -> Vec<u8> {
  table_lock_holder_key(
    scope.org_id,
    scope.db_id,
    scope.table_id,
    holder.owner_id,
    holder.holder_id,
    mode,
  )
}

fn guard_key(scope: TableLockScope) -> Vec<u8> {
  table_lock_guard_key(scope.org_id, scope.db_id, scope.table_id)
}

/// Mock client with deterministic commit, recheck and cleanup faults.
#[derive(Clone)]
struct HookClient {
  inner: MockTiKvClient,
  fault: Rc<Cell<Fault>>,
  fail_probe: Rc<Cell<bool>>,
  fail_release_get: Rc<Cell<bool>>,
  release_key: Rc<Vec<u8>>,
  fail_next_tso: Rc<Cell<bool>>,
  fail_next_scan_lock: Rc<Cell<bool>>,
}

impl HookClient {
  fn new(
    cluster: &MockCluster,
    release_key: Vec<u8>,
  ) -> Result<Self, Box<dyn error::Error>> {
    Ok(Self {
      inner: MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?),
      fault: Rc::new(Cell::new(Fault::None)),
      fail_probe: Rc::new(Cell::new(false)),
      fail_release_get: Rc::new(Cell::new(false)),
      release_key: Rc::new(release_key),
      fail_next_tso: Rc::new(Cell::new(false)),
      fail_next_scan_lock: Rc::new(Cell::new(false)),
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
      Fault::CommitLost => {
        self.fail_probe.set(true);
        Err(KvError::RegionError("injected commit response loss"))
      }
      Fault::CommitLostCleanupFail => {
        self.fail_probe.set(true);
        self.fail_release_get.set(true);
        Err(KvError::RegionError("injected commit response loss"))
      }
      Fault::RecheckTso => {
        self.fail_next_tso.set(true);
        Ok(())
      }
      Fault::RecheckScan => {
        self.fail_next_scan_lock.set(true);
        Ok(())
      }
    }
  }
}

impl KvIdentity for HookClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for HookClient {
  async fn tso(&self) -> KvResult<u64> {
    if self.fail_next_tso.replace(false) {
      return Err(KvError::RegionError("injected recheck tso failure"));
    }
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    if self.fail_release_get.get()
      && req
        .key_li
        .iter()
        .any(|key| key.as_slice() == self.release_key.as_slice())
    {
      self.fail_release_get.set(false);
      return Err(KvError::RegionError("injected table-lock cleanup failure"));
    }
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn scan_lock(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
    if self.fail_next_scan_lock.replace(false) {
      return Err(KvError::RegionError("injected recheck scan failure"));
    }
    self.inner.scan_lock(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region, budget).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

impl KvTxnRpc for HookClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let resp = self.inner.prewrite(req).await?;
    if resp.one_pc_commit_ts != 0 {
      self.on_committed()?;
    }
    Ok(resp)
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    let resp = self.inner.commit(req).await?;
    self.on_committed()?;
    Ok(resp)
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    if self.fail_probe.replace(false) {
      return Err(KvError::RegionError("injected commit probe failure"));
    }
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
  }
}

fn expect_err<T>(result: Result<T, anydb_catalog::Error>, label: &str) -> TestResult {
  match result {
    Ok(_) => Err(format!("{label}: expected an error").into()),
    Err(_) => Ok(()),
  }
}

async fn assert_no_lock_rows(
  catalog: &Catalog<HookClient>,
  scope: TableLockScope,
  holder: TableLockHolderId,
  mode: u8,
  budget: TimeoutBudget,
) -> TestResult {
  let key = holder_key(scope, holder, mode);
  assert_eq!(catalog.get_raw(&key, budget).await?, None, "holder row remains");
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
  assert_eq!(
    catalog.get_raw(&holder_key(scope, failed, 7), budget).await?,
    None
  );
  assert!(catalog.release_table_lock(scope, next, 7, budget).await?);
  assert_eq!(
    catalog.get_raw(&guard_key(scope), budget).await?,
    None
  );
  Ok(())
}

#[test]
fn r11k3_commit_response_lost_releases_holder() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let scope = scope();
    let failed = holder(11, 3);
    let client = HookClient::new(&cluster, holder_key(scope, failed, 7))?;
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
    let cluster = MockCluster::new();
    let scope = scope();
    let failed = holder(21, 4);
    let client = HookClient::new(&cluster, holder_key(scope, failed, 7))?;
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
fn r11k3_recheck_scan_failure_releases_holder() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let scope = scope();
    let failed = holder(31, 5);
    let client = HookClient::new(&cluster, holder_key(scope, failed, 7))?;
    client.arm(Fault::RecheckScan);
    let catalog = Catalog::new(client)?;
    let budget = TimeoutBudget::empty();
    expect_err(
      catalog.acquire_table_lock(scope, failed, 7, budget).await,
      "recheck scan failure",
    )?;
    assert_no_lock_rows(&catalog, scope, failed, 7, budget).await?;
    assert_exclusive_reacquirable(&catalog, scope, failed, budget).await
  })
}

#[test]
fn r11k3_cancel_cleanup_failure_stays_queued_until_retried() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let scope = scope();
    let failed = holder(41, 6);
    let client = HookClient::new(&cluster, holder_key(scope, failed, 7))?;
    client.arm(Fault::CommitLostCleanupFail);
    let catalog = Catalog::new(client)?;
    let budget = TimeoutBudget::empty();
    expect_err(
      catalog.acquire_table_lock(scope, failed, 7, budget).await,
      "cancel cleanup failure",
    )?;
    assert!(
      catalog
        .get_raw(&holder_key(scope, failed, 7), budget)
        .await?
        .is_some(),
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
    let cluster = MockCluster::new();
    let scope = scope();
    let held = holder(51, 7);
    let client = HookClient::new(&cluster, holder_key(scope, held, 7))?;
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
      catalog
        .get_raw(&holder_key(scope, held, 0), budget)
        .await?
        .is_some(),
      "the pre-existing mode row must survive cleanup"
    );
    assert_eq!(
      catalog
        .get_raw(&holder_key(scope, held, 7), budget)
        .await?,
      None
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
