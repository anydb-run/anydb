//! Heartbeat driver startup must not be swallowed on the first registration.
//!
//! The driver task starts from the first registration, so a registration made
//! inside an executor arms real renewals while one made without an executor
//! reports the failure and leaves the lease for the next attempt to retry.

use std::{
  cell::RefCell,
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{AdaptiveWindow, KeyspaceId, TimeoutBudget, WindowCfg};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  Route, ScanReq, TiKvTxn, TxnCfg, TxnHeartbeatHub,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use hio::{MockRuntime, time::sleep};

type TestResult = Result<(), Box<dyn error::Error>>;
type SharedHub = Rc<RefCell<Option<Rc<TxnHeartbeatHub<HubBackend>>>>>;

/// Backend recording heartbeat requests and owning one shared hub.
#[derive(Clone)]
struct HubBackend {
  keyspace: KeyspaceCodec,
  window: Rc<AdaptiveWindow>,
  heartbeat_req_li: Rc<RefCell<Vec<HeartbeatReq>>>,
  hub: SharedHub,
}

impl HubBackend {
  fn new() -> Self {
    Self {
      keyspace: KeyspaceCodec::new(KeyspaceId::new(1).expect("keyspace id"), "r9k3a"),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      heartbeat_req_li: Rc::new(RefCell::new(Vec::new())),
      hub: Rc::new(RefCell::new(None)),
    }
  }

  fn hub(&self) -> Rc<TxnHeartbeatHub<Self>> {
    self.heartbeat_hub().expect("hub backend")
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

impl KvIdentity for HubBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    1
  }
}

impl KvTxnRpc for HubBackend {
  async fn prewrite(&self, _req: PrewriteReq) -> KvResult<PrewriteResp> {
    Ok(PrewriteResp::default())
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    Ok(CommitResp {
      commit_ts: req.commit_ts,
    })
  }

  async fn rollback(&self, _req: RollbackReq) -> KvResult<()> {
    Ok(())
  }

  async fn pessimistic_lock(&self, _req: PessimisticReq) -> KvResult<PessimisticResp> {
    Ok(PessimisticResp::default())
  }

  async fn pessimistic_rollback(&self, _req: RollbackReq) -> KvResult<()> {
    Ok(())
  }

  async fn check_secondary_lock(&self, _req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    unused()
  }

  async fn check_txn_status(&self, _req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    unused()
  }

  async fn resolve_lock(&self, _req: ResolveLockReq) -> KvResult<()> {
    unused()
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    let ttl = req.ttl;
    self.heartbeat_req_li.borrow_mut().push(req);
    Ok(ttl)
  }

  async fn flush(&self, _req: FlushReq) -> KvResult<()> {
    Ok(())
  }

  async fn buffer_get(&self, _req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unused()
  }
}

impl KvClient for HubBackend {
  async fn tso(&self) -> KvResult<u64> {
    Ok(100)
  }

  async fn get(&self, _req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unused()
  }

  async fn scan(&self, _req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    unused()
  }

  async fn scan_reverse(&self, _req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    unused()
  }

  async fn get_store_safe_ts(
    &self,
    _store_id: u64,
    _start: &[u8],
    _end: &[u8],
    _budget: TimeoutBudget,
    _now: Instant,
  ) -> KvResult<u64> {
    unused()
  }

  async fn coprocessor(&self, _req: CoprReq) -> KvResult<CoprBatch> {
    unused()
  }

  async fn destroy_range(&self, _req: DestroyReq) -> KvResult<()> {
    unused()
  }

  fn route(&self, _start: &[u8], _end: &[u8]) -> Vec<Route> {
    Vec::new()
  }

  fn window(&self, _store_id: u64) -> Rc<AdaptiveWindow> {
    Rc::clone(&self.window)
  }

  fn route_prefix(&self, _start: &[u8], _end: &[u8], _max_region: usize) -> Vec<Route> {
    Vec::new()
  }

  fn route_suffix(&self, _lower: &[u8], _upper: &[u8], _max_region: usize) -> Vec<Route> {
    Vec::new()
  }

  async fn warm_prefix(
    &self,
    _start: &[u8],
    _end: &[u8],
    _max_region: usize,
    __budget: TimeoutBudget,
  ) -> KvResult<()> {
    unused()
  }

  async fn warm_suffix(
    &self,
    _lower: &[u8],
    _upper: &[u8],
    _max_region: usize,
    __budget: TimeoutBudget,
  ) -> KvResult<()> {
    unused()
  }

  fn region_cnt(&self, _key_li: &[&[u8]]) -> Option<usize> {
    Some(1)
  }

  async fn warm_region_cnt(&self, _key_li: &[&[u8]]) -> KvResult<usize> {
    Ok(1)
  }

  fn heartbeat_hub(&self) -> Option<Rc<TxnHeartbeatHub<Self>>> {
    let existing = self.hub.borrow().as_ref().map(Rc::clone);
    if existing.is_some() {
      return existing;
    }
    let hub = TxnHeartbeatHub::spawn(self.clone());
    *self.hub.borrow_mut() = Some(Rc::clone(&hub));
    Some(hub)
  }
}

fn ttl_cfg(lock_ttl_ms: u64) -> TxnCfg {
  TxnCfg {
    lock_ttl_cap_ms: lock_ttl_ms,
    forbid_one_pc: true,
    forbid_async_commit: true,
    ..TxnCfg::new()
  }
}

/// Waits until at least `count` heartbeat requests were recorded.
async fn wait_heartbeats(backend: &HubBackend, count: usize) {
  let deadline = Instant::now() + Duration::from_secs(2);
  loop {
    let seen = backend.heartbeat_req_li.borrow().len();
    if seen >= count || Instant::now() >= deadline {
      break;
    }
    sleep(Duration::from_millis(1)).await;
  }
}

#[test]
fn r9k3a_first_register_in_executor_starts_driver_and_renews() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = HubBackend::new();
    let mut txn = TiKvTxn::begin(backend.clone(), ttl_cfg(30), TimeoutBudget::empty()).await?;
    txn.ensure_primary(b"p");
    assert!(
      backend.hub().is_empty(),
      "primary setup alone must not register a heartbeat before a lock lands"
    );
    txn.lock(&[b"p".to_vec()], true).await?;
    assert_eq!(
      backend.hub().len(),
      1,
      "the first registration records the lease"
    );
    // A lease removed by the hub after TxnNotFound must be re-registered by a
    // later lock instead of being hidden by a stale cached handle.
    backend.hub().unregister(txn.start_ts());
    assert!(backend.hub().is_empty());
    txn.lock(&[b"p".to_vec()], true).await?;
    assert_eq!(
      backend.hub().len(),
      1,
      "a later lock must re-register a removed lease"
    );
    // Two renewals prove the driver task was actually started by registration.
    wait_heartbeats(&backend, 2).await;
    {
      let req_li = backend.heartbeat_req_li.borrow();
      assert!(
        req_li.len() >= 2,
        "driver must renew repeatedly, saw {} heartbeats",
        req_li.len()
      );
      assert_eq!(req_li[0].primary, b"p");
      assert!(req_li[0].ttl >= 30, "renewal keeps the configured lease");
    }
    txn.rollback().await?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r9k3a_register_without_executor_reports_failure_and_retries() -> TestResult {
  let rt = MockRuntime::new()?;
  let backend = HubBackend::new();
  // Build the transaction inside the runtime, then register after it exited.
  let mut txn = rt.block_on(TiKvTxn::begin_at(
    backend.clone(),
    ttl_cfg(30),
    TimeoutBudget::empty(),
    100,
  ))?;
  txn.ensure_primary(b"p");
  let hub = backend.hub();
  assert!(
    hub.is_empty(),
    "a failed driver start must not record the lease as registered"
  );
  assert!(backend.heartbeat_req_li.borrow().is_empty());
  // The same hub and transaction retry successfully once an executor is entered.
  rt.block_on(async {
    txn.lock(&[b"p".to_vec()], true).await?;
    assert_eq!(hub.len(), 1, "retry registers the previously failed lease");
    wait_heartbeats(&backend, 1).await;
    assert!(
      !backend.heartbeat_req_li.borrow().is_empty(),
      "retry must start the driver and emit a heartbeat"
    );
    txn.rollback().await?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
