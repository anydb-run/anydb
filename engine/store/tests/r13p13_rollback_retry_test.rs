//! r13p13: `SqlTxn::rollback` keeps retryable state when rollback RPC fails.

use core::cell::Cell;
use std::{error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, LockStrength, LockWait, TimeoutBudget};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{SqlTxn, SqlTxnCfg, TxnStateTag};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type ValueLi = Vec<Option<Vec<u8>>>;
type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

#[derive(Clone)]
struct FailRollbackClient {
  inner: MockTiKvClient,
  fail_pessimistic_rollback: Rc<Cell<bool>>,
  pessimistic_rollback_cnt: Rc<Cell<u32>>,
}

impl FailRollbackClient {
  fn new(cluster: &MockCluster) -> Result<Self, Box<dyn error::Error>> {
    let codec = cluster.codec("anydb")?;
    Ok(Self {
      inner: MockTiKvClient::new(cluster.clone(), codec),
      fail_pessimistic_rollback: Rc::new(Cell::new(false)),
      pessimistic_rollback_cnt: Rc::new(Cell::new(0)),
    })
  }
}

impl KvIdentity for FailRollbackClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for FailRollbackClient {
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
    self
      .pessimistic_rollback_cnt
      .set(self.pessimistic_rollback_cnt.get().saturating_add(1));
    if self.fail_pessimistic_rollback.get() {
      return Err(KvError::RegionError("injected pessimistic rollback failure"));
    }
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

impl KvClient for FailRollbackClient {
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
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

#[test]
fn rollback_failure_keeps_txn_non_idle_until_retry_succeeds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = FailRollbackClient::new(&cluster)?;
    let mut seed = SqlTxn::begin(client.clone(), SqlTxnCfg::new()).await?;
    seed.put(b"k1", b"v1")?;
    seed.commit().await?;

    let mut txn = SqlTxn::begin(client.clone(), SqlTxnCfg::new()).await?;
    let val = txn
      .get_for_update_row(b"k1", LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(val.as_deref(), Some(b"v1".as_slice()));
    txn.notify(b"pending".to_vec())?;

    client.fail_pessimistic_rollback.set(true);
    let err = txn.rollback().await;
    assert!(err.is_err(), "first rollback must surface the RPC failure");
    assert_eq!(txn.state_tag(), TxnStateTag::Failed);
    assert_eq!(txn.notice_li().len(), 1);
    assert_eq!(client.pessimistic_rollback_cnt.get(), 1);
    assert!(
      txn.put(b"k2", b"v2").is_err(),
      "failed rollback must not accept new mutations"
    );

    client.fail_pessimistic_rollback.set(false);
    txn.rollback().await?;
    assert_eq!(txn.state_tag(), TxnStateTag::Idle);
    assert!(txn.notice_li().is_empty());
    assert_eq!(client.pessimistic_rollback_cnt.get(), 2);

    let mut other = SqlTxn::begin(client, SqlTxnCfg::new()).await?;
    let locked = other
      .get_for_update_row(b"k1", LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(locked.as_deref(), Some(b"v1".as_slice()));
    other.rollback().await?;
    Ok(())
  })
}
