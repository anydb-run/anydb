//! A read never silently changes its routing mode after an unready replica.
//!
//! The client used to retry `DataNotReady` on the leader, which hid a broken
//! follower read and made a failed `RcCheckTs` probe look consistent. The
//! transaction layer now propagates the failure unchanged, so this test records
//! every mode that reached the backend and proves the leader is never used.

use std::{cell::RefCell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, KeyspaceId, TimeoutBudget, WindowCfg};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  ReadMode, Route, ScanReq, TiKvTxn, TxnCfg,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type ModeLog = Rc<RefCell<Vec<ReadMode>>>;

/// Backend that records the routing mode of every read and refuses non-leader
/// reads, standing in for a replica that has not applied the read timestamp.
#[derive(Clone)]
struct UnreadyReplica {
  keyspace: KeyspaceCodec,
  window: Rc<AdaptiveWindow>,
  seen: ModeLog,
}

impl UnreadyReplica {
  fn new(seen: ModeLog) -> Self {
    Self {
      keyspace: KeyspaceCodec::new(
        KeyspaceId::new(1).expect("keyspace id"),
        "read_mode_no_fallback",
      ),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      seen,
    }
  }

  /// Records one mode and rejects it unless it names the leader.
  fn record<T: Default>(&self, mode: ReadMode) -> KvResult<T> {
    self.seen.borrow_mut().push(mode);
    if mode == ReadMode::Leader {
      return Ok(T::default());
    }
    Err(KvError::DataNotReady)
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

impl KvIdentity for UnreadyReplica {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    1
  }
}

impl KvTxnRpc for UnreadyReplica {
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

  async fn check_txn_status(&self, _req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    unused()
  }

  async fn resolve_lock(&self, _req: ResolveLockReq) -> KvResult<()> {
    unused()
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

impl KvClient for UnreadyReplica {
  async fn tso(&self) -> KvResult<u64> {
    Ok(100)
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.record(req.mode)
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.record(req.mode)
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.record(req.mode)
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
    None
  }

  async fn warm_region_cnt(&self, _key_li: &[&[u8]]) -> KvResult<usize> {
    unused()
  }
}

/// Builds one transaction whose reads use `mode`.
async fn txn_with(mode: ReadMode, seen: &ModeLog) -> Result<TiKvTxn<UnreadyReplica>, KvError> {
  let client = UnreadyReplica::new(Rc::clone(seen));
  let mut cfg = TxnCfg::optimistic();
  cfg.read_mode = mode;
  TiKvTxn::begin(client, cfg, TimeoutBudget::empty()).await
}

#[test]
fn unready_follower_get_is_propagated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let seen = ModeLog::default();
    let txn = txn_with(ReadMode::Follower, &seen).await?;
    assert!(matches!(txn.get(b"key").await, Err(KvError::DataNotReady)));
    assert_eq!(*seen.borrow(), [ReadMode::Follower]);
    Ok::<_, KvError>(())
  })?;
  Ok(())
}

#[test]
fn unready_follower_batch_get_is_propagated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let seen = ModeLog::default();
    let txn = txn_with(ReadMode::Follower, &seen).await?;
    let key_li = vec![b"a".to_vec(), b"b".to_vec()];
    assert!(matches!(
      txn.batch_get(&key_li).await,
      Err(KvError::DataNotReady)
    ));
    assert_eq!(*seen.borrow(), [ReadMode::Follower]);
    Ok::<_, KvError>(())
  })?;
  Ok(())
}

#[test]
fn unready_follower_scan_is_propagated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let seen = ModeLog::default();
    let txn = txn_with(ReadMode::Follower, &seen).await?;
    assert!(matches!(
      txn.scan(b"a", b"z", 8).await,
      Err(KvError::DataNotReady)
    ));
    assert_eq!(*seen.borrow(), [ReadMode::Follower]);
    Ok::<_, KvError>(())
  })?;
  Ok(())
}

#[test]
fn failed_rc_check_ts_is_propagated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let seen = ModeLog::default();
    let txn = txn_with(ReadMode::RcCheckTs, &seen).await?;
    assert!(matches!(txn.get(b"key").await, Err(KvError::DataNotReady)));
    assert_eq!(*seen.borrow(), [ReadMode::RcCheckTs]);
    Ok::<_, KvError>(())
  })?;
  Ok(())
}

#[test]
fn data_not_ready_is_not_replayed() {
  assert!(!KvError::DataNotReady.is_retryable());
}
