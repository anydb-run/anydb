//! Lock resolution protocol for rolled-back primaries, pessimistic locks and
//! async-commit secondaries without a sibling list.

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
use anydb_kv_proto::kvrpcpb::{Action, Op};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const LOCK_TS: u64 = 1 << TSO_LOGICAL_BIT;
const READ_TS: u64 = 10_000 << TSO_LOGICAL_BIT;
const TTL_MS: u64 = 1_000;

#[derive(Clone)]
struct ProbeBackend {
  keyspace: KeyspaceCodec,
  window: Rc<AdaptiveWindow>,
  status_resp_li: Rc<RefCell<VecDeque<CheckTxnStatusResp>>>,
  status_req_li: Rc<RefCell<Vec<CheckTxnStatusReq>>>,
  secondary_resp: Rc<RefCell<CheckSecondaryResp>>,
  secondary_cnt: Rc<Cell<u32>>,
  resolve_req_li: Rc<RefCell<Vec<ResolveLockReq>>>,
  pessimistic_rollback_req_li: Rc<RefCell<Vec<RollbackReq>>>,
}

impl ProbeBackend {
  fn new() -> Self {
    Self {
      keyspace: KeyspaceCodec::new(KeyspaceId::new(1).expect("keyspace id"), "r10k1"),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      status_resp_li: Rc::new(RefCell::new(VecDeque::new())),
      status_req_li: Rc::new(RefCell::new(Vec::new())),
      secondary_resp: Rc::new(RefCell::new(CheckSecondaryResp::default())),
      secondary_cnt: Rc::new(Cell::new(0)),
      resolve_req_li: Rc::new(RefCell::new(Vec::new())),
      pessimistic_rollback_req_li: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn push_status(&self, resp: CheckTxnStatusResp) {
    self.status_resp_li.borrow_mut().push_back(resp);
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

impl KvIdentity for ProbeBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    1
  }
}

impl KvTxnRpc for ProbeBackend {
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

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.pessimistic_rollback_req_li.borrow_mut().push(req);
    Ok(())
  }

  async fn check_secondary_lock(&self, _req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self
      .secondary_cnt
      .set(self.secondary_cnt.get().saturating_add(1));
    Ok(self.secondary_resp.borrow().clone())
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.status_req_li.borrow_mut().push(req);
    Ok(
      self
        .status_resp_li
        .borrow_mut()
        .pop_front()
        .unwrap_or_default(),
    )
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

impl KvClient for ProbeBackend {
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

fn lock_of(key: &[u8], primary: &[u8], lock_type: Op) -> LockedKey {
  LockedKey {
    key: key.to_vec(),
    lock_ts: LOCK_TS,
    primary: primary.to_vec(),
    ttl: TTL_MS,
    lock_type: lock_type as i32,
    min_commit_ts: 0,
    use_async_commit: false,
    secondary_li: Vec::new(),
    txn_size: 2,
    for_update_ts: 0,
    shared_lock_li: Vec::new(),
  }
}

#[test]
fn r10k1_rolled_back_primary_rolls_back_secondaries_without_probe() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = ProbeBackend::new();
    backend.push_status(CheckTxnStatusResp {
      lock_ttl: 0,
      commit_ts: 0,
      action: Action::NoAction as i32,
      lock: None,
    });
    let resolver = LockResolver::new(backend.clone());
    let mut lock = lock_of(b"s1", b"p", Op::Put);
    lock.use_async_commit = true;
    lock.secondary_li = vec![b"s1".to_vec(), b"s2".to_vec()];
    let outcome = resolver
      .resolve_at(&lock, READ_TS, TimeoutBudget::empty(), Instant::now(), None)
      .await?;
    assert_eq!(outcome, ResolveOutcome::RolledBack);
    assert_eq!(
      backend.secondary_cnt.get(),
      0,
      "a rolled-back primary must never be probed for secondaries"
    );
    let resolve_req_li = backend.resolve_req_li.borrow();
    assert_eq!(resolve_req_li.len(), 1);
    assert_eq!(resolve_req_li[0].commit_ts, 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r10k1_prewrite_lock_of_pessimistic_txn_is_not_pessimistic() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = ProbeBackend::new();
    backend.push_status(CheckTxnStatusResp {
      lock_ttl: 0,
      commit_ts: 0,
      action: Action::TtlExpireRollback as i32,
      lock: None,
    });
    let resolver = LockResolver::new(backend.clone());
    let mut lock = lock_of(b"s", b"p", Op::Put);
    lock.for_update_ts = 500;
    resolver
      .resolve(&lock, TimeoutBudget::empty(), Instant::now(), None)
      .await?;
    let status_req_li = backend.status_req_li.borrow();
    assert_eq!(status_req_li.len(), 1);
    assert!(
      !status_req_li[0].resolving_pessimistic_lock,
      "a Put lock of a pessimistic txn must not be resolved as a pessimistic lock"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r10k1_pessimistic_rollback_action_only_clears_blocking_key() -> TestResult {
  for action in [
    Action::LockNotExistDoNothing,
    Action::TtlExpirePessimisticRollback,
  ] {
    let rt = MockRuntime::new()?;
    rt.block_on(async {
      let backend = ProbeBackend::new();
      backend.push_status(CheckTxnStatusResp {
        lock_ttl: 0,
        commit_ts: 0,
        action: action as i32,
        lock: None,
      });
      let resolver = LockResolver::new(backend.clone());
      let mut lock = lock_of(b"s", b"p", Op::PessimisticLock);
      lock.for_update_ts = 500;
      let outcome = resolver
        .resolve(&lock, TimeoutBudget::empty(), Instant::now(), None)
        .await?;
      assert_eq!(outcome, ResolveOutcome::RolledBack);
      let status_req_li = backend.status_req_li.borrow();
      assert!(
        status_req_li[0].resolving_pessimistic_lock,
        "a real pessimistic lock must be resolved as pessimistic"
      );
      let rollback_req_li = backend.pessimistic_rollback_req_li.borrow();
      assert_eq!(rollback_req_li.len(), 1);
      assert_eq!(rollback_req_li[0].key_li, vec![b"s".to_vec()]);
      assert_eq!(rollback_req_li[0].start_ts, LOCK_TS);
      assert_eq!(rollback_req_li[0].for_update_ts, 500);
      assert!(
        backend.resolve_req_li.borrow().is_empty(),
        "non-terminal pessimistic rollback must not call ResolveLock"
      );
      assert!(
        resolver.status_cache().borrow().is_empty(),
        "non-terminal pessimistic rollback must not poison TxnStatusCache"
      );
      Ok::<(), KvError>(())
    })?;
  }
  Ok(())
}

#[test]
fn r10k1_async_secondary_without_siblings_includes_blocking_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = ProbeBackend::new();
    backend.push_status(CheckTxnStatusResp {
      lock_ttl: 0,
      commit_ts: 500,
      action: Action::NoAction as i32,
      lock: None,
    });
    let resolver = LockResolver::new(backend.clone());
    let mut lock = lock_of(b"s", b"p", Op::Put);
    lock.use_async_commit = true;
    let outcome = resolver
      .resolve(&lock, TimeoutBudget::empty(), Instant::now(), None)
      .await?;
    assert_eq!(outcome, ResolveOutcome::Committed(500));
    let resolve_req_li = backend.resolve_req_li.borrow();
    assert_eq!(resolve_req_li.len(), 1);
    assert_eq!(
      resolve_req_li[0].key_li,
      vec![b"p".to_vec(), b"s".to_vec()],
      "empty secondary list must still resolve the blocking key"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r10k1_cached_terminal_async_secondary_includes_blocking_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = ProbeBackend::new();
    let resolver = LockResolver::new(backend.clone());
    resolver
      .status_cache()
      .borrow_mut()
      .insert(LOCK_TS, ResolveOutcome::Committed(500));
    let mut lock = lock_of(b"s", b"p", Op::Put);
    lock.use_async_commit = true;
    let outcome = resolver
      .resolve(&lock, TimeoutBudget::empty(), Instant::now(), None)
      .await?;
    assert_eq!(outcome, ResolveOutcome::Committed(500));
    assert!(backend.status_req_li.borrow().is_empty());
    let resolve_req_li = backend.resolve_req_li.borrow();
    assert_eq!(resolve_req_li.len(), 1);
    assert_eq!(resolve_req_li[0].key_li, vec![b"p".to_vec(), b"s".to_vec()]);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r10k1_expired_async_primary_still_probes_secondaries() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = ProbeBackend::new();
    let mut primary = lock_of(b"p", b"p", Op::Put);
    primary.use_async_commit = true;
    backend.push_status(CheckTxnStatusResp {
      lock_ttl: TTL_MS,
      commit_ts: 0,
      action: Action::NoAction as i32,
      lock: Some(primary),
    });
    let mut secondary = lock_of(b"s", b"p", Op::Put);
    secondary.use_async_commit = true;
    secondary.min_commit_ts = LOCK_TS + 200;
    *backend.secondary_resp.borrow_mut() = CheckSecondaryResp {
      lock_li: vec![secondary],
      commit_ts: 0,
    };
    let resolver = LockResolver::new(backend.clone());
    let mut lock = lock_of(b"s", b"p", Op::Put);
    lock.use_async_commit = true;
    lock.secondary_li = vec![b"s".to_vec()];
    let outcome = resolver
      .resolve_at(&lock, READ_TS, TimeoutBudget::empty(), Instant::now(), None)
      .await?;
    assert_eq!(outcome, ResolveOutcome::Committed(LOCK_TS + 200));
    assert_eq!(backend.secondary_cnt.get(), 1);
    assert_eq!(backend.resolve_req_li.borrow()[0].commit_ts, LOCK_TS + 200);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
