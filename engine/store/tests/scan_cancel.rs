//! A dropped range-scan future must keep the transaction's buffered writes.
//!
//! The backend below blocks inside `scan`, so the future is cancelled while it
//! is parked in an await. The overlay is never taken out of the transaction, so
//! the buffered writes survive the cancellation and the next scan sees them.

use core::{
  cell::Cell,
  future::pending,
  task::{Context, Poll, Waker},
};
use std::{error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{SqlTxn, SqlTxnCfg};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type ValueLi = Vec<Option<Vec<u8>>>;
type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

/// Mock client that parks every range scan while `pend` is set.
#[derive(Clone)]
struct PendScan {
  inner: MockTiKvClient,
  pend: Rc<Cell<bool>>,
}

impl PendScan {
  fn new(cluster: &MockCluster, pend: Rc<Cell<bool>>) -> Result<Self, Box<dyn error::Error>> {
    let codec = cluster.codec("anydb")?;
    Ok(Self {
      inner: MockTiKvClient::new(cluster.clone(), codec),
      pend,
    })
  }

  async fn scan_mode(&self, req: ScanReq, reverse: bool) -> KvResult<PairLi> {
    if self.pend.get() {
      pending::<()>().await;
    }
    if reverse {
      self.inner.scan_reverse(req).await
    } else {
      self.inner.scan(req).await
    }
  }
}

impl KvIdentity for PendScan {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for PendScan {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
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

impl KvClient for PendScan {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self.scan_mode(req, false).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    self.scan_mode(req, true).await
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

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize, budget: TimeoutBudget) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize, budget: TimeoutBudget) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region, budget).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

#[test]
fn cancelled_scan_keeps_buffered_writes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pend = Rc::new(Cell::new(true));
    let client = PendScan::new(&cluster, Rc::clone(&pend))?;
    let mut txn = SqlTxn::begin(client, SqlTxnCfg::new()).await?;
    txn.put(b"row-1", b"one")?;
    txn.put(b"row-2", b"two")?;

    let mut forward = Box::pin(txn.scan(b"row", b"row.", 10));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
      matches!(forward.as_mut().poll(&mut cx), Poll::Pending),
      "the scan must park inside the backend"
    );
    drop(forward);
    let overlay = txn
      .overlay()
      .ok_or("cancellation dropped the write state")?;
    assert_eq!(overlay.len(), 2, "every buffered write must survive");

    let mut reverse = Box::pin(txn.scan_reverse(b"row", b"row.", 10));
    assert!(
      matches!(reverse.as_mut().poll(&mut cx), Poll::Pending),
      "the reverse scan must park inside the backend"
    );
    drop(reverse);
    let overlay = txn
      .overlay()
      .ok_or("cancellation dropped the write state")?;
    assert_eq!(overlay.len(), 2, "every buffered write must survive");

    pend.set(false);
    let pair_li = txn.scan(b"row", b"row.", 10).await?;
    assert_eq!(
      pair_li,
      vec![
        (b"row-1".to_vec(), b"one".to_vec()),
        (b"row-2".to_vec(), b"two".to_vec()),
      ]
    );
    let pair_li = txn.scan_reverse(b"row", b"row.", 10).await?;
    assert_eq!(
      pair_li,
      vec![
        (b"row-2".to_vec(), b"two".to_vec()),
        (b"row-1".to_vec(), b"one".to_vec()),
      ]
    );
    txn.rollback().await?;
    Ok(())
  })
}
