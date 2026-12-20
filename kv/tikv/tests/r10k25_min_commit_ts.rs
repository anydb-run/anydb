//! Two-phase commit and pipelined flush must advertise a non-zero
//! `min_commit_ts` so concurrent snapshot reads can bypass locks without
//! waiting, and a two-phase commit must refresh its TSO after CommitTsExpired.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  error,
  rc::Rc,
  time::Instant,
};

use anydb_base::{AdaptiveWindow, KeyspaceId, TimeoutBudget, WindowCfg};
use anydb_kv::{
  CommitKind, CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity,
  KvResult, Route, ScanReq, TiKvTxn, TxnCfg,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Backend recording prewrite, flush and commit requests.
#[derive(Clone)]
struct MinCommitBackend {
  keyspace: KeyspaceCodec,
  window: Rc<AdaptiveWindow>,
  prewrite_req_li: Rc<RefCell<Vec<PrewriteReq>>>,
  flush_req_li: Rc<RefCell<Vec<FlushReq>>>,
  commit_req_li: Rc<RefCell<Vec<CommitReq>>>,
  min_commit_ts: Rc<Cell<u64>>,
  tso_li: Rc<RefCell<VecDeque<u64>>>,
}

impl MinCommitBackend {
  fn new(tso_li: impl IntoIterator<Item = u64>) -> Self {
    Self {
      keyspace: KeyspaceCodec::new(KeyspaceId::new(1).expect("keyspace id"), "min_commit_ts"),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      prewrite_req_li: Rc::new(RefCell::new(Vec::new())),
      flush_req_li: Rc::new(RefCell::new(Vec::new())),
      commit_req_li: Rc::new(RefCell::new(Vec::new())),
      min_commit_ts: Rc::new(Cell::new(0)),
      tso_li: Rc::new(RefCell::new(tso_li.into_iter().collect())),
    }
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

impl KvIdentity for MinCommitBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    1
  }
}

impl KvTxnRpc for MinCommitBackend {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.min_commit_ts.set(req.min_commit_ts);
    self.prewrite_req_li.borrow_mut().push(req);
    Ok(PrewriteResp::default())
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.commit_req_li.borrow_mut().push(req.clone());
    if req.commit_ts < self.min_commit_ts.get() {
      return Err(KvError::CommitTsExpired);
    }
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

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.flush_req_li.borrow_mut().push(req);
    Ok(())
  }

  async fn buffer_get(&self, _req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unused()
  }
}

impl KvClient for MinCommitBackend {
  async fn tso(&self) -> KvResult<u64> {
    Ok(self.tso_li.borrow_mut().pop_front().unwrap_or(200))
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
fn two_pc_prewrite_sets_min_commit_ts_and_retries_commit_ts_expired() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = MinCommitBackend::new([100, 200]);
    let cfg = TxnCfg {
      forbid_one_pc: true,
      forbid_async_commit: true,
      ..TxnCfg::optimistic()
    };
    let mut txn = TiKvTxn::begin_at(backend.clone(), cfg, TimeoutBudget::empty(), 100).await?;
    txn.put(b"a", b"1")?;
    txn.put(b"b", b"2")?;
    let outcome = txn.commit().await?;
    assert_eq!(outcome.kind, CommitKind::TwoPc);
    assert_eq!(outcome.commit_ts, 200);

    let prewrite_req_li = backend.prewrite_req_li.borrow();
    assert_eq!(prewrite_req_li.len(), 1);
    assert!(!prewrite_req_li[0].try_one_pc);
    assert!(!prewrite_req_li[0].use_async_commit);
    assert_eq!(
      prewrite_req_li[0].min_commit_ts, 101,
      "2PC prewrite must advertise lock_ts + 1"
    );

    let commit_req_li = backend.commit_req_li.borrow();
    assert_eq!(commit_req_li.len(), 2, "CommitTsExpired must retry once");
    assert_eq!(commit_req_li[0].commit_ts, 100);
    assert_eq!(commit_req_li[1].commit_ts, 200);
    assert!(commit_req_li[1].commit_ts >= prewrite_req_li[0].min_commit_ts);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn flush_chunk_sets_min_commit_ts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = MinCommitBackend::new([]);
    let mut txn = TiKvTxn::begin_at(
      backend.clone(),
      TxnCfg::optimistic(),
      TimeoutBudget::empty(),
      500,
    )
    .await?;
    txn.put(b"a", b"1")?;
    assert_eq!(txn.flush_chunk().await?, 1);

    {
      let flush_req_li = backend.flush_req_li.borrow();
      assert_eq!(flush_req_li.len(), 1);
      assert_eq!(
        flush_req_li[0].min_commit_ts, 501,
        "flush must advertise lock_ts + 1"
      );
    }
    txn.rollback().await?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
