//! Regression tests for CDC-driven zero-RPC `ACCESS SHARE` table-lock checks.

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, LeaseOwnerId, TimeoutBudget, now_ms};
use anydb_catalog::{
  Catalog, TableLockAcquire, TableLockHolderId, TableLockScope, table_lock_guard_key,
};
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
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const ACCESS_SHARE: u8 = 0;
const ROW_EXCLUSIVE: u8 = 3;
const ACCESS_EXCLUSIVE: u8 = 7;

#[derive(Clone)]
struct CountingClient {
  inner: MockTiKvClient,
  tso_cnt: Rc<Cell<u64>>,
  get_cnt: Rc<Cell<u64>>,
}

impl CountingClient {
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      tso_cnt: Rc::new(Cell::new(0)),
      get_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn reset(&self) {
    self.tso_cnt.set(0);
    self.get_cnt.set(0);
  }
}

impl KvIdentity for CountingClient {
  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }

  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }
}

impl KvTxnRpc for CountingClient {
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

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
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

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for CountingClient {
  async fn tso(&self) -> KvResult<u64> {
    self.tso_cnt.set(self.tso_cnt.get() + 1);
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.get_cnt.set(self.get_cnt.get() + 1);
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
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
    self
      .inner
      .warm_suffix(lower, upper, max_region, budget)
      .await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

fn holder(holder_id: u64, owner_byte: u8) -> TableLockHolderId {
  TableLockHolderId {
    holder_id,
    owner_id: LeaseOwnerId::new([owner_byte; 16]),
  }
}

fn scope(table_id: u64) -> TableLockScope {
  TableLockScope {
    org_id: 1,
    db_id: 2,
    table_id,
  }
}

#[test]
fn warm_access_share_skips_rpc_and_exclusive_blocks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = CountingClient::new(MockTiKvClient::new(
      cluster.clone(),
      cluster.codec("anydb")?,
    ));
    let cat = Catalog::new(client.clone())?;
    let budget = TimeoutBudget::empty();
    let tbl = scope(42);
    let me = holder(1, 1);
    let other = holder(2, 2);

    // Activate node lease backing the CDC snapshot.
    cat.set_table_lock_snapshot_lease(now_ms().saturating_add(30_000), 0);

    // Cold table must fall back to TiKV once to populate the snapshot.
    client.reset();
    let first = cat
      .check_table_lock_conflict(tbl, me, ACCESS_SHARE, budget)
      .await?;
    assert_eq!(first, TableLockAcquire::Acquired);
    assert_eq!(client.tso_cnt.get(), 1);
    assert_eq!(client.get_cnt.get(), 1);

    // Warm steady-state read-only ACCESS SHARE check must issue zero TSO and Get RPCs.
    client.reset();
    let warm = cat
      .check_table_lock_conflict(tbl, me, ACCESS_SHARE, budget)
      .await?;
    assert_eq!(warm, TableLockAcquire::Acquired);
    assert_eq!(client.tso_cnt.get(), 0, "warm ACCESS SHARE must skip TSO");
    assert_eq!(client.get_cnt.get(), 0, "warm ACCESS SHARE must skip Get");

    // Compatible ROW EXCLUSIVE mask via CDC keeps ACCESS SHARE zero-RPC.
    cat.apply_table_lock_cdc(tbl, Some(1_u16 << ROW_EXCLUSIVE));
    client.reset();
    let compat = cat
      .check_table_lock_conflict(tbl, me, ACCESS_SHARE, budget)
      .await?;
    assert_eq!(compat, TableLockAcquire::Acquired);
    assert_eq!(client.tso_cnt.get(), 0);
    assert_eq!(client.get_cnt.get(), 0);

    // Acquire durable ACCESS EXCLUSIVE lock from another session.
    let (acq, _) = cat
      .acquire_table_lock_grant(tbl, other, ACCESS_EXCLUSIVE, budget)
      .await?;
    assert_eq!(acq, TableLockAcquire::Acquired);
    cat.apply_table_lock_cdc(tbl, Some(1_u16 << ACCESS_EXCLUSIVE));
    let blocked = cat
      .check_table_lock_conflict(tbl, me, ACCESS_SHARE, budget)
      .await?;
    assert_eq!(blocked, TableLockAcquire::Conflict);

    // Release ACCESS EXCLUSIVE and report empty guard via CDC -> fast path resumes.
    let released = cat
      .release_table_lock(tbl, other, ACCESS_EXCLUSIVE, budget)
      .await?;
    assert!(released);
    cat.apply_table_lock_cdc(tbl, Some(0));
    client.reset();
    let unblocked = cat
      .check_table_lock_conflict(tbl, me, ACCESS_SHARE, budget)
      .await?;
    assert_eq!(unblocked, TableLockAcquire::Acquired);
    assert_eq!(client.tso_cnt.get(), 0);
    assert_eq!(client.get_cnt.get(), 0);

    // Holder Put without guard (`None`) forces TiKV verification.
    cat.apply_table_lock_cdc(tbl, None);
    client.reset();
    let forced = cat
      .check_table_lock_conflict(tbl, me, ACCESS_SHARE, budget)
      .await?;
    assert_eq!(forced, TableLockAcquire::Acquired);
    assert_eq!(client.tso_cnt.get(), 1);
    assert_eq!(client.get_cnt.get(), 1);

    // Expired lease disables fast path and falls back to TiKV.
    let guard_key = table_lock_guard_key(tbl.org_id, tbl.db_id, tbl.table_id);
    assert!(cat.get_raw(&guard_key, budget).await?.is_none());
    cat.expire_table_lock_snapshot();
    client.reset();
    let after_exp = cat
      .check_table_lock_conflict(tbl, me, ACCESS_SHARE, budget)
      .await?;
    assert_eq!(after_exp, TableLockAcquire::Acquired);
    assert_eq!(client.tso_cnt.get(), 1);
    assert_eq!(client.get_cnt.get(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
