//! Single-key async-commit deadlock and recovery coverage.
//!
//! Forbidding one-phase commit on a single-key transaction must not select
//! async commit with an empty secondary list, and an expired primary-only
//! async-commit lock must be resolved with a protected rollback tombstone
//! instead of looping until the caller budget expires.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{AdaptiveWindow, KeyspaceId, TSO_LOGICAL_BIT, TimeoutBudget, WindowCfg};
use anydb_kv::{
  CommitKind, CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity,
  KvResult, LockResolver, LockedKey, ResolveOutcome, Route, ScanReq, TiKvTxn, TxnCfg,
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

/// Backend recording prewrite, commit, status and resolve requests.
#[derive(Clone)]
struct ScriptedBackend {
  keyspace: KeyspaceCodec,
  window: Rc<AdaptiveWindow>,
  prewrite_req_li: Rc<RefCell<Vec<PrewriteReq>>>,
  commit_req_li: Rc<RefCell<Vec<CommitReq>>>,
  status_req_li: Rc<RefCell<Vec<CheckTxnStatusReq>>>,
  resolve_req_li: Rc<RefCell<Vec<ResolveLockReq>>>,
  secondary_cnt: Rc<Cell<u32>>,
}

impl ScriptedBackend {
  fn new() -> Self {
    Self {
      keyspace: KeyspaceCodec::new(KeyspaceId::new(1).expect("keyspace id"), "r9k2a"),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      prewrite_req_li: Rc::new(RefCell::new(Vec::new())),
      commit_req_li: Rc::new(RefCell::new(Vec::new())),
      status_req_li: Rc::new(RefCell::new(Vec::new())),
      resolve_req_li: Rc::new(RefCell::new(Vec::new())),
      secondary_cnt: Rc::new(Cell::new(0)),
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
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.prewrite_req_li.borrow_mut().push(req.clone());
    Ok(PrewriteResp {
      min_commit_ts: req.min_commit_ts,
      one_pc_commit_ts: 0,
      already_committed_ts: 0,
      region_cnt: 1,
    })
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.commit_req_li.borrow_mut().push(req.clone());
    Ok(CommitResp {
      commit_ts: req.commit_ts,
    })
  }

  async fn rollback(&self, _req: RollbackReq) -> KvResult<()> {
    Ok(())
  }

  async fn pessimistic_lock(&self, _req: PessimisticReq) -> KvResult<PessimisticResp> {
    unused()
  }

  async fn pessimistic_rollback(&self, _req: RollbackReq) -> KvResult<()> {
    Ok(())
  }

  async fn check_secondary_lock(&self, _req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self
      .secondary_cnt
      .set(self.secondary_cnt.get().saturating_add(1));
    unused()
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.status_req_li.borrow_mut().push(req);
    let primary = LockedKey {
      key: b"p".to_vec(),
      lock_ts: LOCK_TS,
      primary: b"p".to_vec(),
      ttl: TTL_MS,
      lock_type: 0,
      min_commit_ts: LOCK_TS + 100,
      use_async_commit: true,
      secondary_li: Vec::new(),
      txn_size: 1,
      for_update_ts: 0,
      shared_lock_li: Vec::new(),
    };
    Ok(CheckTxnStatusResp {
      lock_ttl: TTL_MS,
      commit_ts: 0,
      action: Action::MinCommitTsPushed as i32,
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
    Ok(200)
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

#[test]
fn r9k2a_single_key_forbid_one_pc_uses_two_phase_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = ScriptedBackend::new();
    let cfg = TxnCfg {
      forbid_one_pc: true,
      ..TxnCfg::optimistic()
    };
    let mut txn = TiKvTxn::begin_at(backend.clone(), cfg, TimeoutBudget::empty(), 100).await?;
    txn.put(b"only", b"value")?;
    let outcome = txn.commit().await?;
    assert_eq!(outcome.kind, CommitKind::TwoPc);
    let prewrite_req_li = backend.prewrite_req_li.borrow();
    assert_eq!(prewrite_req_li.len(), 1);
    assert!(!prewrite_req_li[0].try_one_pc);
    assert!(
      !prewrite_req_li[0].use_async_commit,
      "a single-key transaction has no secondary keys for async commit"
    );
    assert!(prewrite_req_li[0].secondary_li.is_empty());
    assert_eq!(backend.commit_req_li.borrow().len(), 1);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r9k2a_multi_key_forbid_one_pc_keeps_async_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = ScriptedBackend::new();
    let cfg = TxnCfg {
      forbid_one_pc: true,
      ..TxnCfg::optimistic()
    };
    let mut txn = TiKvTxn::begin_at(backend.clone(), cfg, TimeoutBudget::empty(), 100).await?;
    txn.put(b"a", b"1")?;
    txn.put(b"z", b"2")?;
    let outcome = txn.commit().await?;
    assert_eq!(outcome.kind, CommitKind::AsyncCommit);
    {
      let prewrite_req_li = backend.prewrite_req_li.borrow();
      assert_eq!(prewrite_req_li.len(), 1);
      assert!(prewrite_req_li[0].use_async_commit);
      assert_eq!(prewrite_req_li[0].secondary_li, [b"z".to_vec()]);
    }
    hio::yield_now().await;
    assert_eq!(backend.commit_req_li.borrow().len(), 1);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r9k2a_expired_primary_only_async_lock_rolls_back_within_budget() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = ScriptedBackend::new();
    let resolver = LockResolver::new(backend.clone());
    let lock = LockedKey {
      key: b"p".to_vec(),
      lock_ts: LOCK_TS,
      primary: b"p".to_vec(),
      ttl: TTL_MS,
      lock_type: 0,
      min_commit_ts: LOCK_TS + 100,
      use_async_commit: true,
      secondary_li: Vec::new(),
      txn_size: 1,
      for_update_ts: 0,
      shared_lock_li: Vec::new(),
    };
    let deadline = Instant::now() + Duration::from_millis(50);
    let started = Instant::now();
    let outcome = resolver
      .resolve_at(
        &lock,
        READ_TS,
        TimeoutBudget::new(None, None, Some(deadline)),
        Instant::now(),
        None,
      )
      .await?;
    assert_eq!(outcome, ResolveOutcome::RolledBack);
    assert!(
      started.elapsed() < Duration::from_millis(500),
      "empty-secondary async lock must resolve in bounded time"
    );
    assert_eq!(
      backend.secondary_cnt.get(),
      0,
      "an empty secondary list must not issue a secondary probe"
    );
    assert_eq!(backend.status_req_li.borrow().len(), 1);
    let resolve_req_li = backend.resolve_req_li.borrow();
    assert_eq!(resolve_req_li.len(), 1);
    assert_eq!(
      resolve_req_li[0].commit_ts, 0,
      "must write a rollback tombstone"
    );
    assert_eq!(resolve_req_li[0].key_li, [b"p".to_vec()]);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
