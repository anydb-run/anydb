//! Regression tests confirming single-key commits skip redundant region probes.

#[path = "backend/mod.rs"]
mod backend;

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget};
use anydb_kv::{
  CommitKind, CoprBatch, CoprReq, DestroyReq, GetReq, KeyLi, KeyspaceCodec, KvClient, KvIdentity,
  KvResult, Route, ScanLockReq, ScanLockResp, ScanReq, TiKvTxn, TxnCfg,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use backend::{RecordingBackend, txn_with, wait_flag};
use hio::{MockRuntime, select};

type TestResult = Result<(), Box<dyn error::Error>>;
type PairLi = Vec<(Vec<u8>, Vec<u8>)>;
type ValueLi = Vec<Option<Vec<u8>>>;

#[derive(Clone)]
struct CountingBackend {
  inner: RecordingBackend,
  region_cnt_calls: Rc<Cell<u32>>,
  warm_region_cnt_calls: Rc<Cell<u32>>,
  last_try_one_pc: Rc<Cell<Option<bool>>>,
}

impl CountingBackend {
  fn new() -> Self {
    let inner = RecordingBackend::new(None);
    inner.one_pc_commit.set(true);
    Self {
      inner,
      region_cnt_calls: Rc::new(Cell::new(0)),
      warm_region_cnt_calls: Rc::new(Cell::new(0)),
      last_try_one_pc: Rc::new(Cell::new(None)),
    }
  }
}

impl KvIdentity for CountingBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for CountingBackend {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.last_try_one_pc.set(Some(req.try_one_pc));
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

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for CountingBackend {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    self.inner.scan_reverse(req).await
  }

  async fn scan_key(&self, req: ScanReq) -> KvResult<KeyLi> {
    self.inner.scan_key(req).await
  }

  async fn scan_key_reverse(&self, req: ScanReq) -> KvResult<KeyLi> {
    self.inner.scan_key_reverse(req).await
  }

  async fn scan_lock(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
    self.inner.scan_lock(req).await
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

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region, budget).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.region_cnt_calls.set(self.region_cnt_calls.get() + 1);
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self
      .warm_region_cnt_calls
      .set(self.warm_region_cnt_calls.get() + 1);
    self.inner.warm_region_cnt(key_li).await
  }
}

#[test]
fn single_key_commit_without_unmutated_locks_skips_region_cnt() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // 1. Single-key write without unmutated locks skips region_cnt entirely (even when cold).
    let backend = CountingBackend::new();
    backend.inner.cold.set(true);
    let mut txn =
      TiKvTxn::begin(backend.clone(), TxnCfg::optimistic(), TimeoutBudget::empty()).await?;
    txn.put(b"k1", b"v1")?;
    let outcome = txn.commit_in_place().await?;
    assert_eq!(outcome.kind, CommitKind::OnePc);
    assert_eq!(backend.last_try_one_pc.get(), Some(true));
    assert_eq!(backend.region_cnt_calls.get(), 0);
    assert_eq!(backend.warm_region_cnt_calls.get(), 0);

    // 2. Two-key write still queries region_cnt.
    let multi = CountingBackend::new();
    let mut txn =
      TiKvTxn::begin(multi.clone(), TxnCfg::optimistic(), TimeoutBudget::empty()).await?;
    txn.put(b"k1", b"v1")?;
    txn.put(b"k2", b"v2")?;
    let outcome = txn.commit_in_place().await?;
    assert_eq!(outcome.kind, CommitKind::OnePc);
    assert_eq!(multi.region_cnt_calls.get(), 1);

    // 3. Single-key write with an extra read-only lock still queries region_cnt for fold check.
    let locked = CountingBackend::new();
    let mut txn =
      TiKvTxn::begin(locked.clone(), TxnCfg::new(), TimeoutBudget::empty()).await?;
    txn.put(b"k1", b"v1")?;
    txn.lock(&[b"ro".to_vec()], false).await?;
    let outcome = txn.commit_in_place().await?;
    assert_eq!(outcome.kind, CommitKind::OnePc);
    assert!(locked.region_cnt_calls.get() >= 1);

    // 4. Cold two-key commit warms regions via `warm_region_cnt`.
    let cold = RecordingBackend::new(None);
    cold.cold.set(true);
    let mut txn = txn_with(cold.clone()).await?;
    txn.put(b"a", b"1")?;
    txn.put(b"b", b"2")?;
    let _ = select(txn.commit_in_place(), wait_flag(cold.warming.clone())).await;
    assert!(cold.warming.get());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
