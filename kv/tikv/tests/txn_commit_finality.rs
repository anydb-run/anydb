//! Commit finality, applied commit timestamps and reentrant lock cleanup.
//!
//! A secondary failure after the primary committed must preserve that decision,
//! a two-phase commit must report the timestamp TiKV actually applied, and a
//! reentrant pessimistic lock must never be released by a cancelled or failed
//! batch.

use core::future::pending;
use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  error, io,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{
  AdaptiveWindow, KeyspaceId, TSO_LOGICAL_BIT, TimeoutBudget, TimeoutKind, WindowCfg,
};
use anydb_kv::{
  ApproxNow, CommitCheckErr, CommitPlan, CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec,
  KvClient, KvError, KvIdentity, KvResult, LockedKey, ONE_PC_MAX_MUTATION_BYTE,
  ONE_PC_MAX_MUTATION_CNT, Route, ScanReq, TiKvTxn, TxnCfg, TxnPhase,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_proto::kvrpcpb::Action;
use hio::{Either, MockRuntime};

type TestResult = Result<(), Box<dyn error::Error>>;
/// One recorded batch of keys per rollback call.
type RollbackLog = Rc<RefCell<Vec<Vec<Vec<u8>>>>>;

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

/// Backend that scripts commit, status and pessimistic lock responses.
#[derive(Clone)]
struct FinalityBackend {
  keyspace: KeyspaceCodec,
  window: Rc<AdaptiveWindow>,
  stored_value: Option<Vec<u8>>,
  prewrite_result_li: Rc<RefCell<VecDeque<KvResult<PrewriteResp>>>>,
  commit_result_li: Rc<RefCell<VecDeque<KvResult<CommitResp>>>>,
  status_commit_ts: Rc<Cell<u64>>,
  status_resp_li: Rc<RefCell<VecDeque<KvResult<CheckTxnStatusResp>>>>,
  status_req_li: Rc<RefCell<Vec<CheckTxnStatusReq>>>,
  status_cnt: Rc<Cell<u32>>,
  rollback_li: RollbackLog,
  pessimistic_entered: Rc<Cell<bool>>,
  pessimistic_blocked: Rc<Cell<bool>>,
  pessimistic_rollback_li: RollbackLog,
  pessimistic_req_li: Rc<RefCell<Vec<PessimisticReq>>>,
  pessimistic_result_li: Rc<RefCell<VecDeque<KvResult<PessimisticResp>>>>,
}

impl FinalityBackend {
  fn new(stored_value: Option<Vec<u8>>) -> Self {
    Self {
      keyspace: KeyspaceCodec::new(KeyspaceId::new(1).expect("keyspace id"), "txn_finality"),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      stored_value,
      prewrite_result_li: Rc::new(RefCell::new(VecDeque::new())),
      commit_result_li: Rc::new(RefCell::new(VecDeque::new())),
      status_commit_ts: Rc::new(Cell::new(0)),
      status_resp_li: Rc::new(RefCell::new(VecDeque::new())),
      status_req_li: Rc::new(RefCell::new(Vec::new())),
      status_cnt: Rc::new(Cell::new(0)),
      rollback_li: Rc::new(RefCell::new(Vec::new())),
      pessimistic_entered: Rc::new(Cell::new(false)),
      pessimistic_blocked: Rc::new(Cell::new(false)),
      pessimistic_rollback_li: Rc::new(RefCell::new(Vec::new())),
      pessimistic_req_li: Rc::new(RefCell::new(Vec::new())),
      pessimistic_result_li: Rc::new(RefCell::new(VecDeque::new())),
    }
  }
}

impl KvIdentity for FinalityBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    1
  }
}

impl KvTxnRpc for FinalityBackend {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let _ = req;
    match self.prewrite_result_li.borrow_mut().pop_front() {
      Some(result) => result,
      None => Ok(PrewriteResp::default()),
    }
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    match self.commit_result_li.borrow_mut().pop_front() {
      Some(result) => result,
      // A successful commit echoes the timestamp the caller selected.
      None => Ok(CommitResp {
        commit_ts: req.commit_ts,
      }),
    }
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.rollback_li.borrow_mut().push(req.key_li);
    Ok(())
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.pessimistic_req_li.borrow_mut().push(req.clone());
    self.pessimistic_entered.set(true);
    if self.pessimistic_blocked.get() {
      pending::<()>().await;
    }
    match self.pessimistic_result_li.borrow_mut().pop_front() {
      Some(result) => result,
      None => Ok(PessimisticResp::default()),
    }
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.pessimistic_rollback_li.borrow_mut().push(req.key_li);
    Ok(())
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    let _ = req;
    unused()
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.status_req_li.borrow_mut().push(req);
    self.status_cnt.set(self.status_cnt.get().saturating_add(1));
    if let Some(result) = self.status_resp_li.borrow_mut().pop_front() {
      return result;
    }
    Ok(CheckTxnStatusResp {
      commit_ts: self.status_commit_ts.get(),
      ..CheckTxnStatusResp::default()
    })
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    let _ = req;
    Ok(())
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    let _ = req;
    unused()
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    let _ = req;
    Ok(())
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    let _ = req;
    unused()
  }
}

impl KvClient for FinalityBackend {
  async fn tso(&self) -> KvResult<u64> {
    Ok(100)
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    Ok(
      req
        .key_li
        .iter()
        .map(|_| self.stored_value.clone())
        .collect(),
    )
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let _ = req;
    unused()
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let _ = req;
    unused()
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    let _ = (store_id, start, end, budget, now);
    unused()
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    let _ = req;
    unused()
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    let _ = req;
    unused()
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    let _ = (start, end);
    Vec::new()
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    let _ = store_id;
    Rc::clone(&self.window)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    let _ = (start, end, max_region);
    Vec::new()
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    let _ = (lower, upper, max_region);
    Vec::new()
  }

  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    __budget: TimeoutBudget,
  ) -> KvResult<()> {
    let _ = (start, end, max_region);
    unused()
  }

  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    __budget: TimeoutBudget,
  ) -> KvResult<()> {
    let _ = (lower, upper, max_region);
    unused()
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    let _ = key_li;
    Some(1)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    let _ = key_li;
    Ok(1)
  }
}

async fn txn_with(backend: FinalityBackend) -> KvResult<TiKvTxn<FinalityBackend>> {
  TiKvTxn::begin(backend, TxnCfg::optimistic(), TimeoutBudget::empty()).await
}

/// Waits until `flag` is set, yielding to the executor between checks.
async fn wait_flag(flag: Rc<Cell<bool>>) {
  while !flag.get() {
    hio::yield_now().await;
  }
}

fn locked_view() -> LockedKey {
  LockedKey {
    key: b"a".to_vec(),
    lock_ts: 90,
    primary: b"a".to_vec(),
    ttl: 3_000,
    lock_type: 0,
    min_commit_ts: 0,
    use_async_commit: false,
    secondary_li: Vec::new(),
    txn_size: 0,
    for_update_ts: 0,
    shared_lock_li: Vec::new(),
  }
}

#[test]
fn secondary_commit_failure_keeps_primary_decision() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = FinalityBackend::new(None);
    // The primary region committed, then a secondary reported a missing lock.
    backend
      .commit_result_li
      .borrow_mut()
      .push_back(Err(KvError::TxnLockNotFound));
    backend.status_commit_ts.set(160);
    let mut txn = txn_with(backend.clone()).await?;
    txn.put(b"a", b"1")?;
    txn.put(b"b", b"2")?;
    let outcome = txn.commit_in_place().await?;
    assert_eq!(outcome.commit_ts, 160);
    assert_eq!(txn.state().commit_ts(), Some(160));
    assert!(
      backend.rollback_li.borrow().is_empty(),
      "a committed primary must never spawn a secondary rollback"
    );
    assert_eq!(
      backend.status_cnt.get(),
      1,
      "the primary status decides the outcome"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn two_phase_live_primary_lock_stays_undetermined() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = FinalityBackend::new(None);
    backend
      .commit_result_li
      .borrow_mut()
      .push_back(Err(KvError::Timeout(TimeoutKind::Statement)));
    backend
      .status_resp_li
      .borrow_mut()
      .push_back(Ok(CheckTxnStatusResp {
        lock_ttl: 3_000,
        commit_ts: 0,
        action: Action::NoAction as i32,
        lock: Some(locked_view()),
      }));
    let mut txn = txn_with(backend.clone()).await?;
    txn.put(b"a", b"1")?;
    txn.put(b"b", b"2")?;
    let out = txn
      .commit_in_place_checked(true, || async { Ok::<(), ()>(()) })
      .await;
    match out {
      Err(CommitCheckErr::Kv(KvError::Timeout(TimeoutKind::Statement))) => {}
      _ => return Err(io::Error::other("commit timeout must surface").into()),
    }
    assert!(
      matches!(txn.state().phase(), TxnPhase::Undetermined),
      "a live primary lock cannot prove the transaction rolled back"
    );
    assert_eq!(backend.status_cnt.get(), 1);
    assert!(
      !backend.status_req_li.borrow()[0].rollback_if_not_exist,
      "probing must stay read-only"
    );
    let second = txn
      .commit_in_place()
      .await
      .expect_err("an undetermined transaction must never become active");
    assert!(!matches!(second, KvError::Conflict));
    drop(txn);
    hio::yield_now().await;
    assert!(
      backend.rollback_li.borrow().is_empty(),
      "an undetermined commit must never roll back secondary locks"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn one_phase_prewrite_timeout_without_tombstone_stays_undetermined() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = FinalityBackend::new(None);
    backend
      .prewrite_result_li
      .borrow_mut()
      .push_back(Err(KvError::Timeout(TimeoutKind::Statement)));
    backend
      .status_resp_li
      .borrow_mut()
      .push_back(Ok(CheckTxnStatusResp {
        lock_ttl: 0,
        commit_ts: 0,
        action: Action::LockNotExistDoNothing as i32,
        lock: None,
      }));
    let mut txn = txn_with(backend.clone()).await?;
    txn.put(b"a", b"1")?;
    let err = txn
      .commit_in_place()
      .await
      .expect_err("1PC prewrite timeout must stay undetermined");
    assert!(matches!(err, KvError::Timeout(TimeoutKind::Statement)));
    assert!(
      matches!(txn.state().phase(), TxnPhase::Undetermined),
      "a missing lock without a rollback tombstone proves nothing"
    );
    let second = txn
      .commit_in_place()
      .await
      .expect_err("an undetermined transaction must never become active");
    assert!(!matches!(second, KvError::Conflict));
    drop(txn);
    hio::yield_now().await;
    assert!(
      backend.rollback_li.borrow().is_empty(),
      "an in-flight 1PC commit must not be rolled back"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn two_phase_prewrite_undetermined_stays_undetermined() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = FinalityBackend::new(None);
    backend
      .prewrite_result_li
      .borrow_mut()
      .push_back(Err(KvError::Undetermined));
    let mut txn = txn_with(backend.clone()).await?;
    txn.put(b"a", b"1")?;
    let err = txn
      .commit_in_place_checked(true, || async { Ok::<(), ()>(()) })
      .await
      .expect_err("undetermined two-phase prewrite must fail");
    assert!(matches!(err, CommitCheckErr::Kv(KvError::Undetermined)));
    assert!(
      matches!(txn.state().phase(), TxnPhase::Undetermined),
      "an undetermined two-phase prewrite must never become active"
    );
    assert!(txn.commit_in_place().await.is_err());
    drop(txn);
    hio::yield_now().await;
    assert!(
      backend.rollback_li.borrow().is_empty(),
      "an undetermined prewrite must not trigger a secondary rollback"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pessimistic_rollback_probe_stays_undetermined() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = FinalityBackend::new(None);
    backend
      .prewrite_result_li
      .borrow_mut()
      .push_back(Err(KvError::Timeout(TimeoutKind::Statement)));
    backend
      .status_resp_li
      .borrow_mut()
      .push_back(Ok(CheckTxnStatusResp {
        lock_ttl: 0,
        commit_ts: 0,
        action: Action::TtlExpirePessimisticRollback as i32,
        lock: None,
      }));
    let mut txn = txn_with(backend.clone()).await?;
    txn.put(b"a", b"1")?;
    let err = txn
      .commit_in_place()
      .await
      .expect_err("pessimistic rollback without a tombstone proves nothing");
    assert!(matches!(err, KvError::Timeout(TimeoutKind::Statement)));
    assert!(
      matches!(txn.state().phase(), TxnPhase::Undetermined),
      "a pessimistic-only rollback must not prove the commit did not land"
    );
    drop(txn);
    hio::yield_now().await;
    assert!(backend.rollback_li.borrow().is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn proven_rollback_still_cleans_up_secondary_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = FinalityBackend::new(None);
    backend
      .commit_result_li
      .borrow_mut()
      .push_back(Err(KvError::TxnLockNotFound));
    backend
      .status_resp_li
      .borrow_mut()
      .push_back(Ok(CheckTxnStatusResp {
        lock_ttl: 0,
        commit_ts: 0,
        action: Action::LockNotExistRollback as i32,
        lock: None,
      }));
    let mut txn = txn_with(backend.clone()).await?;
    txn.put(b"a", b"1")?;
    txn.put(b"b", b"2")?;
    let out = txn
      .commit_in_place_checked(true, || async { Ok::<(), ()>(()) })
      .await;
    assert!(matches!(
      out,
      Err(CommitCheckErr::Kv(KvError::TxnLockNotFound))
    ));
    assert!(matches!(txn.state().phase(), TxnPhase::RolledBack));
    for _ in 0..64 {
      if !backend.rollback_li.borrow().is_empty() {
        break;
      }
      hio::yield_now().await;
    }
    let rolled: Vec<Vec<u8>> = backend
      .rollback_li
      .borrow()
      .iter()
      .flatten()
      .cloned()
      .collect();
    assert!(rolled.contains(&b"a".to_vec()));
    assert!(rolled.contains(&b"b".to_vec()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn commit_outcome_uses_applied_timestamp() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = FinalityBackend::new(None);
    // The transaction selected 100, but readers pushed the lock to 160 and the
    // retry loop committed with the refreshed timestamp.
    backend
      .commit_result_li
      .borrow_mut()
      .push_back(Ok(CommitResp { commit_ts: 160 }));
    let mut txn = txn_with(backend).await?;
    txn.put(b"a", b"1")?;
    let outcome = txn.commit_in_place().await?;
    assert_eq!(outcome.commit_ts, 160);
    assert_eq!(txn.state().commit_ts(), Some(160));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn reentrant_exclusive_lock_probes_held_key_without_cleanup() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = FinalityBackend::new(None);
    let mut txn = txn_with(backend.clone()).await?;
    txn.ensure_primary(b"a");
    txn.lock(&[b"a".to_vec()], false).await?;
    txn.lock(&[b"a".to_vec(), b"b".to_vec()], false).await?;
    let req_li = backend.pessimistic_req_li.borrow();
    assert_eq!(req_li.len(), 2);
    assert_eq!(
      req_li[1].key_li,
      [b"a".to_vec(), b"b".to_vec()],
      "a reentrant key is still probed so server-side lock loss is visible"
    );
    assert_eq!(
      req_li[1].held_key_li,
      [b"a".to_vec()],
      "an already-held key must stay out of cancellation cleanup"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn cancelled_reentrant_lock_releases_only_new_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = FinalityBackend::new(None);
    let mut txn = txn_with(backend.clone()).await?;
    txn.ensure_primary(b"a");
    txn.lock(&[b"a".to_vec()], false).await?;
    backend.pessimistic_blocked.set(true);
    let entered = Rc::clone(&backend.pessimistic_entered);
    let rollback_li = Rc::clone(&backend.pessimistic_rollback_li);
    let key_li = [b"a".to_vec(), b"b".to_vec()];
    let outcome = hio::select(txn.lock(&key_li, false), wait_flag(entered)).await;
    assert!(matches!(outcome, Either::Right(())));
    for _ in 0..64 {
      if !rollback_li.borrow().is_empty() {
        break;
      }
      hio::yield_now().await;
    }
    let released: Vec<Vec<u8>> = rollback_li.borrow().iter().flatten().cloned().collect();
    assert_eq!(released, [b"b".to_vec()]);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn reentrant_lock_fetch_keeps_value_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = FinalityBackend::new(Some(b"old".to_vec()));
    let mut txn = txn_with(backend.clone()).await?;
    txn.ensure_primary(b"a");
    txn.lock(&[b"a".to_vec()], false).await?;
    backend
      .pessimistic_result_li
      .borrow_mut()
      .push_back(Ok(PessimisticResp {
        value_li: vec![Some(b"old".to_vec()), Some(b"new".to_vec())],
        ..PessimisticResp::default()
      }));
    let value_li = txn
      .lock_and_fetch_li(&[b"a".to_vec(), b"b".to_vec()], false, false)
      .await?;
    assert_eq!(value_li, [Some(b"old".to_vec()), Some(b"new".to_vec())]);
    let req_li = backend.pessimistic_req_li.borrow();
    assert_eq!(
      req_li[1].key_li,
      [b"a".to_vec(), b"b".to_vec()],
      "the value path probes both the held and the new key"
    );
    assert_eq!(
      req_li[1].held_key_li,
      [b"a".to_vec()],
      "the value path keeps the held key out of cancellation cleanup"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn commit_plan_uses_count_and_byte_ceilings() {
  // A 200-key single-region write is a one-phase commit after the ceiling was
  // relaxed from the old 64-key limit.
  let narrow = CommitPlan::select_bounded(false, Some(1), 200, 4 * 1024, false, 0);
  assert!(narrow.one_pc && narrow.is_fast());
  // One extra byte beyond the request ceiling downgrades to async commit.
  let wide =
    CommitPlan::select_bounded(false, Some(1), 200, ONE_PC_MAX_MUTATION_BYTE + 1, false, 0);
  assert!(!wide.one_pc && wide.async_commit);
  // Beyond both fast shapes the plan falls back to two-phase commit.
  let many = CommitPlan::select_bounded(false, Some(1), ONE_PC_MAX_MUTATION_CNT + 1, 0, false, 0);
  assert!(!many.one_pc && !many.async_commit);
}

#[test]
fn approx_clock_advances_with_local_elapsed_time() {
  let base = Instant::now();
  let start_ts = 100_u64 << TSO_LOGICAL_BIT;
  let mut approx = ApproxNow::new(start_ts, base);
  // A transaction running six seconds reads the wall clock, not `start_ts`.
  assert_eq!(
    approx.now_ts(base + Duration::from_secs(6)),
    (100 + 6_000) << TSO_LOGICAL_BIT
  );
  approx.observe(5_000 << TSO_LOGICAL_BIT, base + Duration::from_secs(6));
  assert_eq!(
    approx.now_ts(base + Duration::from_secs(6)),
    5_000 << TSO_LOGICAL_BIT
  );
}
