//! Read-path async-commit bypass must stay a hint, never a forced commit.
//!
//! A read that encounters an async-commit lock invisible at its snapshot records
//! only a resolved-lock hint. Meeting a second lock of the same transaction in
//! the same request must not reuse a fabricated commit timestamp to issue
//! `ResolveLock`; the primary lock status decides the transaction instead.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
  time::{Duration, Instant},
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

const LOCK_TS: u64 = 5_000 << TSO_LOGICAL_BIT;
const READ_TS: u64 = 5_001 << TSO_LOGICAL_BIT;
const MIN_COMMIT_TS: u64 = 5_002 << TSO_LOGICAL_BIT;
const REAL_COMMIT_TS: u64 = 5_004 << TSO_LOGICAL_BIT;
const TTL_MS: u64 = 1_000_000;

/// Backend recording primary status probes and resolve requests.
#[derive(Clone)]
struct ScriptedBackend {
  keyspace: KeyspaceCodec,
  window: Rc<AdaptiveWindow>,
  status_req_li: Rc<RefCell<Vec<CheckTxnStatusReq>>>,
  resolve_req_li: Rc<RefCell<Vec<ResolveLockReq>>>,
  /// Real commit timestamp reported by `CheckTxnStatus`; zero means active.
  status_commit_ts: Rc<Cell<u64>>,
}

impl ScriptedBackend {
  fn new() -> Self {
    Self {
      keyspace: KeyspaceCodec::new(KeyspaceId::new(1).expect("keyspace id"), "r9k2b"),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      status_req_li: Rc::new(RefCell::new(Vec::new())),
      resolve_req_li: Rc::new(RefCell::new(Vec::new())),
      status_commit_ts: Rc::new(Cell::new(0)),
    }
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

impl KvIdentity for ScriptedBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    1
  }
}

impl KvTxnRpc for ScriptedBackend {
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
    unused()
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.status_req_li.borrow_mut().push(req);
    let commit_ts = self.status_commit_ts.get();
    if commit_ts != 0 {
      return Ok(CheckTxnStatusResp {
        lock_ttl: 0,
        commit_ts,
        action: Action::MinCommitTsPushed as i32,
        lock: None,
      });
    }
    let primary = LockedKey {
      key: b"p".to_vec(),
      lock_ts: LOCK_TS,
      primary: b"p".to_vec(),
      ttl: TTL_MS,
      lock_type: 0,
      min_commit_ts: MIN_COMMIT_TS,
      use_async_commit: true,
      secondary_li: Vec::new(),
      txn_size: 2,
      for_update_ts: 0,
      shared_lock_li: Vec::new(),
    };
    Ok(CheckTxnStatusResp {
      lock_ttl: TTL_MS,
      commit_ts: 0,
      action: Action::NoAction as i32,
      lock: Some(primary),
    })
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

impl KvClient for ScriptedBackend {
  async fn tso(&self) -> KvResult<u64> {
    unused()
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

/// First lock: async commit with `min_commit_ts` past the read snapshot.
fn invisible_async_lock() -> LockedKey {
  LockedKey {
    key: b"p".to_vec(),
    lock_ts: LOCK_TS,
    primary: b"p".to_vec(),
    ttl: TTL_MS,
    lock_type: 0,
    min_commit_ts: MIN_COMMIT_TS,
    use_async_commit: true,
    secondary_li: vec![b"s".to_vec()],
    txn_size: 2,
    for_update_ts: 0,
    shared_lock_li: Vec::new(),
  }
}

/// Second lock of the same transaction without async-commit metadata.
fn second_lock() -> LockedKey {
  LockedKey {
    key: b"s".to_vec(),
    lock_ts: LOCK_TS,
    primary: b"p".to_vec(),
    ttl: TTL_MS,
    lock_type: 0,
    min_commit_ts: 0,
    use_async_commit: true,
    secondary_li: Vec::new(),
    txn_size: 2,
    for_update_ts: 0,
    shared_lock_li: Vec::new(),
  }
}

#[test]
fn r9k2b_read_bypass_keeps_pending_txn_unresolved() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = ScriptedBackend::new();
    let resolver = LockResolver::new(backend.clone());

    let outcome = resolver
      .resolve_at(
        &invisible_async_lock(),
        READ_TS,
        TimeoutBudget::empty(),
        Instant::now(),
        None,
      )
      .await?;
    assert_eq!(outcome, ResolveOutcome::Committed(MIN_COMMIT_TS));
    assert_eq!(backend.status_req_li.borrow().len(), 0);
    assert!(backend.resolve_req_li.borrow().is_empty());
    {
      let cache = resolver.cache().borrow();
      assert_eq!(
        cache.get(LOCK_TS),
        None,
        "read bypass must not store a fabricated terminal commit"
      );
      assert!(cache.bypass_start_li(READ_TS).contains(&LOCK_TS));
      assert!(!cache.access_start_li(READ_TS).contains(&LOCK_TS));
    }
    assert_eq!(resolver.status_cache().borrow().get(LOCK_TS), None);

    // The second lock of the same transaction must query the primary instead
    // of reusing a fabricated commit timestamp to force `ResolveLock`.
    let deadline = Instant::now() + Duration::from_millis(20);
    let outcome = resolver
      .resolve_at(
        &second_lock(),
        READ_TS,
        TimeoutBudget::new(None, None, Some(deadline)),
        Instant::now(),
        None,
      )
      .await;
    assert!(
      matches!(outcome, Err(KvError::Timeout(_))),
      "an active transaction must wait until the caller budget expires"
    );
    assert!(
      !backend.status_req_li.borrow().is_empty(),
      "the second lock must be decided by a primary status query"
    );
    assert!(
      backend.resolve_req_li.borrow().is_empty(),
      "read path must not issue ResolveLock from a fabricated bypass outcome"
    );
    assert_eq!(resolver.cache().borrow().get(LOCK_TS), None);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r9k2b_read_committed_txn_resolves_from_primary_status() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = ScriptedBackend::new();
    backend.status_commit_ts.set(REAL_COMMIT_TS);
    let resolver = LockResolver::new(backend.clone());

    let first = resolver
      .resolve_at(
        &invisible_async_lock(),
        READ_TS,
        TimeoutBudget::empty(),
        Instant::now(),
        None,
      )
      .await?;
    assert_eq!(first, ResolveOutcome::Committed(MIN_COMMIT_TS));
    assert!(backend.resolve_req_li.borrow().is_empty());

    let second = resolver
      .resolve_at(
        &second_lock(),
        READ_TS,
        TimeoutBudget::empty(),
        Instant::now(),
        None,
      )
      .await?;
    assert_eq!(second, ResolveOutcome::Committed(REAL_COMMIT_TS));
    assert_eq!(backend.status_req_li.borrow().len(), 1);
    let resolve_req_li = backend.resolve_req_li.borrow();
    assert_eq!(resolve_req_li.len(), 1);
    assert_eq!(
      resolve_req_li[0].commit_ts, REAL_COMMIT_TS,
      "a really committed transaction resolves at its primary commit timestamp"
    );
    assert_eq!(
      resolver.status_cache().borrow().get(LOCK_TS),
      Some(ResolveOutcome::Committed(REAL_COMMIT_TS))
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
