//! Same-core advisory-lock races across the durable CAS awaits.

use std::{
  cell::Cell,
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{LeaseOwnerId, NodeId, TimeoutBudget};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLockId, AdvisoryLockManager, Catalog, LockMode, LockReq, advisory_lock_key,
};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult,
  MockCluster, MockTiKvClient, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use hio::{MockRuntime, sync::Notify, time::sleep};

type TestResult = Result<(), Box<dyn error::Error>>;

fn owner(byte: u8) -> LeaseOwnerId {
  LeaseOwnerId::new([byte; 16])
}

/// Mock client that suspends exactly one probe read until the test resumes it.
struct GateClient {
  inner: MockTiKvClient,
  armed: Rc<Cell<bool>>,
  entered: Rc<Notify>,
  resume: Rc<Notify>,
  probe: Vec<u8>,
}

impl Clone for GateClient {
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      armed: Rc::clone(&self.armed),
      entered: Rc::clone(&self.entered),
      resume: Rc::clone(&self.resume),
      probe: self.probe.clone(),
    }
  }
}

impl KvIdentity for GateClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for GateClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    let hit = self.armed.get()
      && req
        .key_li
        .iter()
        .any(|key| key.as_slice() == self.probe.as_slice());
    if hit {
      self.armed.set(false);
      self.entered.notify_one();
      self.resume.notified().await;
    }
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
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

  fn uses_encoded_plan(&self) -> bool {
    self.inner.uses_encoded_plan()
  }
}

impl KvTxnRpc for GateClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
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

/// Builds one manager whose catalog reads pass through the probe gate.
fn manager(
  cluster: &MockCluster,
  armed: &Rc<Cell<bool>>,
  entered: &Rc<Notify>,
  resume: &Rc<Notify>,
  probe: Vec<u8>,
) -> Result<AdvisoryLockManager<GateClient>, Box<dyn error::Error>> {
  let client = GateClient {
    inner: MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?),
    armed: Rc::clone(armed),
    entered: Rc::clone(entered),
    resume: Rc::clone(resume),
    probe,
  };
  Ok(AdvisoryLockManager::new(
    Catalog::new(client)?,
    NodeId::new(4).ok_or("non-zero node")?,
    owner(4),
    60_000,
  ))
}

#[test]
fn release_serializes_against_a_concurrent_exclusive_acquire() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let armed = Rc::new(Cell::new(false));
    let entered = Rc::new(Notify::new());
    let resume = Rc::new(Notify::new());
    let tenant_id = 1_u64;
    let db_id = 2_u64;
    let id = AdvisoryLockId::new(AdvisoryKind::Big, 91);
    let manager = Rc::new(manager(
      &cluster,
      &armed,
      &entered,
      &resume,
      advisory_lock_key(tenant_id, db_id, id),
    )?);
    let budget = TimeoutBudget::empty();
    let shared_a = LockReq::shared(tenant_id, db_id, id, LockMode::Session, 1);
    let shared_b = LockReq::shared(tenant_id, db_id, id, LockMode::Session, 2);
    let exclusive = LockReq::new(tenant_id, db_id, id, LockMode::Session, 3);
    assert!(manager.try_acquire(shared_a, budget).await?);
    assert!(manager.try_acquire(shared_b, budget).await?);

    // Release one shared holder; its count is not empty, so the commit renews
    // the durable lease and suspends inside the CAS.
    armed.set(true);
    let release_mgr = Rc::clone(&manager);
    let release_task = hio::spawn_local(async move { release_mgr.release(shared_a, budget).await });
    entered.notified().await;

    let acquire_mgr = Rc::clone(&manager);
    let acquire_task =
      hio::spawn_local(async move { acquire_mgr.try_acquire(exclusive, budget).await });
    sleep(Duration::from_millis(1)).await;
    resume.notify_one();

    let released = release_task.await.expect("join")?;
    let acquired = acquire_task.await.expect("join")?;
    assert!(
      !armed.get(),
      "the release must suspend inside its durable CAS"
    );
    assert!(released);
    assert!(
      !acquired,
      "the exclusive acquisition must observe the remaining shared holder"
    );
    assert!(manager.session_holds(tenant_id, db_id, 2));
    assert!(!manager.session_holds(tenant_id, db_id, 3));
    assert_eq!(manager.held_cnt(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn release_keeps_a_concurrent_acquisition_lease() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let armed = Rc::new(Cell::new(false));
    let entered = Rc::new(Notify::new());
    let resume = Rc::new(Notify::new());
    let tenant_id = 1_u64;
    let db_id = 2_u64;
    let id = AdvisoryLockId::new(AdvisoryKind::Pair, 37);
    let manager = Rc::new(manager(
      &cluster,
      &armed,
      &entered,
      &resume,
      advisory_lock_key(tenant_id, db_id, id),
    )?);
    let budget = TimeoutBudget::empty();
    let first = LockReq::new(tenant_id, db_id, id, LockMode::Session, 1);
    let second = LockReq::new(tenant_id, db_id, id, LockMode::Session, 2);
    assert!(manager.try_acquire(first, budget).await?);

    // The last holder releases, so the commit deletes the durable lease and
    // suspends before erasing the local entry.
    armed.set(true);
    let release_mgr = Rc::clone(&manager);
    let release_task = hio::spawn_local(async move { release_mgr.release(first, budget).await });
    entered.notified().await;

    let acquire_mgr = Rc::clone(&manager);
    let acquire_task =
      hio::spawn_local(async move { acquire_mgr.try_acquire(second, budget).await });
    sleep(Duration::from_millis(1)).await;
    resume.notify_one();

    let released = release_task.await.expect("join")?;
    let acquired = acquire_task.await.expect("join")?;
    assert!(
      !armed.get(),
      "the release must suspend before deleting the row"
    );
    assert!(released);
    assert!(acquired);
    assert!(manager.session_holds(tenant_id, db_id, 2));
    assert_eq!(manager.held_cnt(), 1);
    assert!(
      manager
        .catalog()
        .get_advisory_lock(tenant_id, db_id, id, budget)
        .await?
        .is_some(),
      "the release must not delete the lease of a later acquisition"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
