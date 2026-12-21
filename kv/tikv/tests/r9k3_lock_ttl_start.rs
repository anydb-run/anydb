//! Lock leases and heartbeat renewals must cover the transaction lifetime.
//!
//! TiKV expires a lock when `lock.ts.physical() + lock.ttl < current_ts`, where
//! a normal lock carries the transaction `start_ts`. Every lock lease and
//! heartbeat therefore starts at transaction begin, not at the first lock.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
  thread,
  time::{Duration, Instant},
};

use anydb_base::{AdaptiveWindow, KeyspaceId, TimeoutBudget, TimeoutKind, WindowCfg};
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
type SharedHub = Rc<RefCell<Option<Rc<TxnHeartbeatHub<LeaseBackend>>>>>;

/// Backend recording every lease-bearing request and running a real hub.
#[derive(Clone)]
struct LeaseBackend {
  keyspace: KeyspaceCodec,
  window: Rc<AdaptiveWindow>,
  pessimistic_req_li: Rc<RefCell<Vec<PessimisticReq>>>,
  prewrite_req_li: Rc<RefCell<Vec<PrewriteReq>>>,
  flush_req_li: Rc<RefCell<Vec<FlushReq>>>,
  heartbeat_req_li: Rc<RefCell<Vec<HeartbeatReq>>>,
  heartbeat_timeout_cnt: Rc<Cell<u32>>,
  hub: SharedHub,
}

impl LeaseBackend {
  fn new() -> Self {
    Self {
      keyspace: KeyspaceCodec::new(KeyspaceId::new(1).expect("keyspace id"), "r9k3"),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      pessimistic_req_li: Rc::new(RefCell::new(Vec::new())),
      prewrite_req_li: Rc::new(RefCell::new(Vec::new())),
      flush_req_li: Rc::new(RefCell::new(Vec::new())),
      heartbeat_req_li: Rc::new(RefCell::new(Vec::new())),
      heartbeat_timeout_cnt: Rc::new(Cell::new(0)),
      hub: Rc::new(RefCell::new(None)),
    }
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

impl KvIdentity for LeaseBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    1
  }
}

impl KvTxnRpc for LeaseBackend {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.prewrite_req_li.borrow_mut().push(req);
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

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.pessimistic_req_li.borrow_mut().push(req);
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
    if let Some(kind) = req.budget.expired_kind(req.now) {
      return Err(KvError::Timeout(kind));
    }
    let timeout_cnt = self.heartbeat_timeout_cnt.get();
    if timeout_cnt != 0 {
      self.heartbeat_timeout_cnt.set(timeout_cnt - 1);
      return Err(KvError::Timeout(TimeoutKind::Lock));
    }
    let ttl = req.ttl;
    self.heartbeat_req_li.borrow_mut().push(req);
    Ok(ttl)
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.flush_req_li.borrow_mut().push(req);
    Ok(())
  }

  async fn buffer_get(&self, _req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unused()
  }
}

impl KvClient for LeaseBackend {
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

async fn begin_ttl(backend: LeaseBackend, lock_ttl_ms: u64) -> KvResult<TiKvTxn<LeaseBackend>> {
  TiKvTxn::begin(backend, ttl_cfg(lock_ttl_ms), TimeoutBudget::empty()).await
}

/// Waits until at least one heartbeat request was recorded.
async fn wait_heartbeat(backend: &LeaseBackend) {
  let deadline = Instant::now() + Duration::from_secs(2);
  while backend.heartbeat_req_li.borrow().is_empty() && Instant::now() < deadline {
    sleep(Duration::from_millis(1)).await;
  }
}

#[test]
fn r9k3_short_read_lock_ttl_keeps_base_lease() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = LeaseBackend::new();
    let mut txn = begin_ttl(backend.clone(), 10_000).await?;
    txn.ensure_primary(b"p");
    txn.lock(&[b"p".to_vec()], true).await?;
    {
      let req_li = backend.pessimistic_req_li.borrow();
      let lock_ttl = req_li.first().expect("lock request").lock_ttl;
      assert!(
        (10_000..10_100).contains(&lock_ttl),
        "a short read-only transaction keeps the configured base lease, got {lock_ttl}"
      );
    }
    txn.rollback().await?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r9k3_lock_and_prewrite_ttl_cover_readonly_elapsed() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = LeaseBackend::new();
    const BASE_TTL_MS: u64 = 60;
    const READ_ONLY_MS: u64 = 75;
    let mut txn = begin_ttl(backend.clone(), BASE_TTL_MS).await?;
    // The read-only phase outlives the configured lease before any lock exists.
    thread::sleep(Duration::from_millis(READ_ONLY_MS));
    txn.put(b"p", b"v")?;
    txn.lock(&[b"p".to_vec()], true).await?;
    let lock_ttl = backend.pessimistic_req_li.borrow()[0].lock_ttl;
    assert!(
      lock_ttl >= BASE_TTL_MS + READ_ONLY_MS,
      "lock ttl {lock_ttl} must cover {READ_ONLY_MS}ms already spent before locking"
    );
    txn.commit_in_place().await?;
    let prewrite_ttl = backend.prewrite_req_li.borrow()[0].lock_ttl;
    assert!(
      prewrite_ttl >= BASE_TTL_MS + READ_ONLY_MS,
      "prewrite ttl {prewrite_ttl} must cover the whole transaction lifetime"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r9k3_flush_ttl_covers_readonly_elapsed() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = LeaseBackend::new();
    const BASE_TTL_MS: u64 = 60;
    const READ_ONLY_MS: u64 = 75;
    let mut txn = begin_ttl(backend.clone(), BASE_TTL_MS).await?;
    thread::sleep(Duration::from_millis(READ_ONLY_MS));
    txn.put(b"p", b"v")?;
    txn.flush_chunk().await?;
    let flush_ttl = backend.flush_req_li.borrow()[0].lock_ttl;
    assert!(
      flush_ttl >= BASE_TTL_MS + READ_ONLY_MS,
      "flush ttl {flush_ttl} must cover the whole transaction lifetime"
    );
    txn.rollback().await?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r9k3_heartbeat_ttl_anchored_to_transaction_start() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = LeaseBackend::new();
    const BASE_TTL_MS: u64 = 120;
    const READ_ONLY_MS: u64 = 140;
    let mut txn = begin_ttl(backend.clone(), BASE_TTL_MS).await?;
    // Even past the base lease the first renewal must describe the whole lifetime.
    thread::sleep(Duration::from_millis(READ_ONLY_MS));
    txn.put(b"p", b"v")?;
    txn.lock(&[b"p".to_vec()], false).await?;
    wait_heartbeat(&backend).await;
    {
      let req_li = backend.heartbeat_req_li.borrow();
      let req = req_li.first().expect("heartbeat request");
      assert!(
        req.ttl >= BASE_TTL_MS + READ_ONLY_MS,
        "heartbeat ttl {} must cover the elapsed lifetime from transaction start",
        req.ttl
      );
    }
    txn.rollback().await?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r10k3_heartbeat_ignores_statement_and_lock_deadlines() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = LeaseBackend::new();
    const TTL_MS: u64 = 3_000;
    let now = Instant::now();
    // A short statement/lock timeout is active while the first lock registers
    // the heartbeat, mirroring LockBudgetGuard::arm.
    let statement_budget = TimeoutBudget::new(
      Some(now + Duration::from_millis(1_000)),
      Some(now + Duration::from_secs(30)),
      Some(now + Duration::from_millis(1_000)),
    );
    let mut txn = TiKvTxn::begin(backend.clone(), ttl_cfg(TTL_MS), statement_budget).await?;
    txn.put(b"p", b"v")?;
    txn.lock(&[b"p".to_vec()], false).await?;
    // The statement finishes and restores the transaction-level budget, but
    // the renewed lease must outlive the old statement and lock deadlines.
    txn.set_budget(TimeoutBudget::new(
      None,
      Some(now + Duration::from_secs(30)),
      None,
    ));
    // MockRuntime advances its virtual timer clock through `hio::time::sleep`
    // while the timeout budget uses wall-clock `Instant`, so each round waits
    // real time and then advances the scheduler past one renewal period.
    for _ in 0..4 {
      thread::sleep(Duration::from_millis(1_050));
      sleep(Duration::from_millis(1_050)).await;
    }
    let heartbeat_cnt = backend.heartbeat_req_li.borrow().len();
    assert!(
      heartbeat_cnt >= 3,
      "heartbeat must keep renewing after statement and lock deadlines, saw {heartbeat_cnt}"
    );
    let hub = backend.heartbeat_hub().expect("hub backend");
    assert_eq!(hub.len(), 1, "the lease must stay registered");
    assert!(
      backend
        .heartbeat_req_li
        .borrow()
        .iter()
        .all(|req| req.ttl >= TTL_MS),
      "renewals must keep the configured lease"
    );
    txn.rollback().await?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r10k3_heartbeat_timeout_is_retried() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = LeaseBackend::new();
    backend.heartbeat_timeout_cnt.set(2);
    let mut txn = begin_ttl(backend.clone(), 120).await?;
    txn.ensure_primary(b"p");
    txn.lock(&[b"p".to_vec()], true).await?;
    let deadline = Instant::now() + Duration::from_secs(2);
    while backend.heartbeat_req_li.borrow().is_empty() && Instant::now() < deadline {
      sleep(Duration::from_millis(50)).await;
    }
    assert!(
      !backend.heartbeat_req_li.borrow().is_empty(),
      "a heartbeat timeout must be retried instead of unregistering the lease"
    );
    let hub = backend.heartbeat_hub().expect("hub backend");
    assert_eq!(
      hub.len(),
      1,
      "the lease must stay registered after a timeout"
    );
    txn.rollback().await?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
