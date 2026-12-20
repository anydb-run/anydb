//! Async-commit lock recovery after a secondary region fell back to 2PC.
//!
//! A secondary lock that fell back to synchronous 2PC must never be committed
//! at an async-commit timestamp: the resolver has to re-check the primary with
//! `force_sync_commit` and decide by the normal 2PC status.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  error,
  rc::Rc,
  time::Instant,
};

use anydb_base::{AdaptiveWindow, KeyspaceId, TSO_LOGICAL_BIT, TimeoutBudget, WindowCfg};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  LockResolver, LockedKey, ResolveOutcome, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_proto::kvrpcpb::Action;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const LOCK_TS: u64 = 1 << TSO_LOGICAL_BIT;
/// Read timestamp far past `LOCK_TS + ttl`, so the primary lock is expired.
const READ_TS: u64 = 10_000 << TSO_LOGICAL_BIT;
const TTL_MS: u64 = 1_000;
const PRIMARY_TS: u64 = LOCK_TS + 100;
const SECONDARY_TS: u64 = LOCK_TS + 200;

/// Backend scripting primary status and secondary lock responses.
#[derive(Clone)]
struct FallbackBackend {
  keyspace: KeyspaceCodec,
  window: Rc<AdaptiveWindow>,
  status_resp_li: Rc<RefCell<VecDeque<KvResult<CheckTxnStatusResp>>>>,
  status_req_li: Rc<RefCell<Vec<CheckTxnStatusReq>>>,
  secondary_resp: Rc<RefCell<CheckSecondaryResp>>,
  resolve_req_li: Rc<RefCell<Vec<ResolveLockReq>>>,
  secondary_cnt: Rc<Cell<u32>>,
}

impl FallbackBackend {
  fn new() -> Self {
    Self {
      keyspace: KeyspaceCodec::new(KeyspaceId::new(1).expect("keyspace id"), "r9k2"),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      status_resp_li: Rc::new(RefCell::new(VecDeque::new())),
      status_req_li: Rc::new(RefCell::new(Vec::new())),
      secondary_resp: Rc::new(RefCell::new(CheckSecondaryResp::default())),
      resolve_req_li: Rc::new(RefCell::new(Vec::new())),
      secondary_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn push_status(&self, resp: KvResult<CheckTxnStatusResp>) {
    self.status_resp_li.borrow_mut().push_back(resp);
  }

  fn set_secondary(&self, resp: CheckSecondaryResp) {
    *self.secondary_resp.borrow_mut() = resp;
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

impl KvIdentity for FallbackBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    1
  }
}

impl KvTxnRpc for FallbackBackend {
  async fn prewrite(&self, _req: PrewriteReq) -> KvResult<PrewriteResp> {
    unused()
  }

  async fn commit(&self, _req: CommitReq) -> KvResult<CommitResp> {
    unused()
  }

  async fn rollback(&self, _req: RollbackReq) -> KvResult<()> {
    unused()
  }

  async fn pessimistic_lock(&self, _req: PessimisticReq) -> KvResult<PessimisticResp> {
    unused()
  }

  async fn pessimistic_rollback(&self, _req: RollbackReq) -> KvResult<()> {
    unused()
  }

  async fn check_secondary_lock(&self, _req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self
      .secondary_cnt
      .set(self.secondary_cnt.get().saturating_add(1));
    Ok(self.secondary_resp.borrow().clone())
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.status_req_li.borrow_mut().push(req);
    match self.status_resp_li.borrow_mut().pop_front() {
      Some(resp) => resp,
      None => Ok(CheckTxnStatusResp::default()),
    }
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.resolve_req_li.borrow_mut().push(req);
    Ok(())
  }

  async fn heartbeat(&self, _req: HeartbeatReq) -> KvResult<u64> {
    unused()
  }

  async fn flush(&self, _req: FlushReq) -> KvResult<()> {
    unused()
  }

  async fn buffer_get(&self, _req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unused()
  }
}

impl KvClient for FallbackBackend {
  async fn tso(&self) -> KvResult<u64> {
    Ok(READ_TS)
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
}

fn lock_of(key: &[u8], ttl: u64, async_commit: bool) -> LockedKey {
  LockedKey {
    key: key.to_vec(),
    lock_ts: LOCK_TS,
    primary: b"p".to_vec(),
    ttl,
    lock_type: 0,
    min_commit_ts: 0,
    use_async_commit: async_commit,
    secondary_li: Vec::new(),
    txn_size: 2,
    for_update_ts: 0,
    shared_lock_li: Vec::new(),
  }
}

fn blocking_lock() -> LockedKey {
  let mut lock = lock_of(b"s", TTL_MS, true);
  lock.min_commit_ts = PRIMARY_TS;
  lock.secondary_li = vec![b"s".to_vec()];
  lock
}

fn primary_status() -> CheckTxnStatusResp {
  let mut primary = lock_of(b"p", TTL_MS, true);
  primary.min_commit_ts = PRIMARY_TS;
  CheckTxnStatusResp {
    lock_ttl: TTL_MS,
    commit_ts: 0,
    action: Action::MinCommitTsPushed as i32,
    lock: Some(primary),
  }
}

#[test]
fn r9k2_fallback_secondary_rechecks_primary_as_sync_2pc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = FallbackBackend::new();
    backend.push_status(Ok(primary_status()));
    // A secondary region fell back to 2PC: TiKV still reports the lock, but
    // its `use_async_commit` is false.
    let mut secondary = lock_of(b"s", TTL_MS, false);
    secondary.min_commit_ts = SECONDARY_TS;
    backend.set_secondary(CheckSecondaryResp {
      lock_li: vec![secondary],
      commit_ts: 0,
    });
    // The forced synchronous re-check expires the lock and rolls it back.
    backend.push_status(Ok(CheckTxnStatusResp {
      lock_ttl: 0,
      commit_ts: 0,
      action: Action::TtlExpireRollback as i32,
      lock: None,
    }));
    let resolver = LockResolver::new(backend.clone());
    let lock = blocking_lock();
    let outcome = resolver
      .resolve_at(&lock, READ_TS, TimeoutBudget::empty(), Instant::now(), None)
      .await?;
    assert_eq!(outcome, ResolveOutcome::RolledBack);
    let status_req_li = backend.status_req_li.borrow();
    assert_eq!(status_req_li.len(), 2, "fallback must re-check the primary");
    assert!(!status_req_li[0].force_sync_commit);
    assert!(
      status_req_li[1].force_sync_commit,
      "fallback must force a synchronous 2PC status check"
    );
    let resolve_req_li = backend.resolve_req_li.borrow();
    assert_eq!(resolve_req_li.len(), 1);
    assert_eq!(
      resolve_req_li[0].commit_ts, 0,
      "a fallback secondary must never be force-committed on the async path"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r9k2_fallback_secondary_commits_at_sync_commit_ts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = FallbackBackend::new();
    backend.push_status(Ok(primary_status()));
    let mut secondary = lock_of(b"s", TTL_MS, false);
    secondary.min_commit_ts = SECONDARY_TS;
    backend.set_secondary(CheckSecondaryResp {
      lock_li: vec![secondary],
      commit_ts: 0,
    });
    backend.push_status(Ok(CheckTxnStatusResp {
      lock_ttl: 0,
      commit_ts: 500,
      action: Action::NoAction as i32,
      lock: None,
    }));
    let resolver = LockResolver::new(backend.clone());
    let lock = blocking_lock();
    let outcome = resolver
      .resolve_at(&lock, READ_TS, TimeoutBudget::empty(), Instant::now(), None)
      .await?;
    assert_eq!(outcome, ResolveOutcome::Committed(500));
    let status_req_li = backend.status_req_li.borrow();
    assert_eq!(status_req_li.len(), 2);
    assert!(status_req_li[1].force_sync_commit);
    let resolve_req_li = backend.resolve_req_li.borrow();
    assert_eq!(resolve_req_li[0].commit_ts, 500);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r9k2_all_async_secondary_commits_at_max_ts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = FallbackBackend::new();
    backend.push_status(Ok(primary_status()));
    let mut secondary = lock_of(b"s", TTL_MS, true);
    secondary.min_commit_ts = SECONDARY_TS;
    backend.set_secondary(CheckSecondaryResp {
      lock_li: vec![secondary],
      commit_ts: 0,
    });
    let resolver = LockResolver::new(backend.clone());
    let lock = blocking_lock();
    let outcome = resolver
      .resolve_at(&lock, READ_TS, TimeoutBudget::empty(), Instant::now(), None)
      .await?;
    assert_eq!(outcome, ResolveOutcome::Committed(SECONDARY_TS));
    let status_req_li = backend.status_req_li.borrow();
    assert_eq!(
      status_req_li.len(),
      1,
      "async commit needs one primary probe"
    );
    assert!(!status_req_li[0].force_sync_commit);
    let resolve_req_li = backend.resolve_req_li.borrow();
    assert_eq!(resolve_req_li[0].commit_ts, SECONDARY_TS);
    assert_eq!(
      resolve_req_li[0].key_li.len(),
      2,
      "async commit resolves primary and secondary keys"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r9k2_missing_secondary_rolls_back() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = FallbackBackend::new();
    backend.push_status(Ok(primary_status()));
    backend.set_secondary(CheckSecondaryResp {
      lock_li: Vec::new(),
      commit_ts: 0,
    });
    let resolver = LockResolver::new(backend.clone());
    let lock = blocking_lock();
    let outcome = resolver
      .resolve_at(&lock, READ_TS, TimeoutBudget::empty(), Instant::now(), None)
      .await?;
    assert_eq!(outcome, ResolveOutcome::RolledBack);
    assert_eq!(backend.status_req_li.borrow().len(), 1);
    assert_eq!(backend.resolve_req_li.borrow()[0].commit_ts, 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
