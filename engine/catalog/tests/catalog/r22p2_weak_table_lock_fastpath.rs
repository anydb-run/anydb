//! Regression tests for zero-RPC weak table-lock checks (`ACCESS SHARE`,
//! `ROW SHARE`, `ROW EXCLUSIVE`) under a live node lease.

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
const ROW_SHARE: u8 = 1;
const ROW_EXCLUSIVE: u8 = 2;
const SHARE_UPDATE_EXCLUSIVE: u8 = 3;
const SHARE: u8 = 4;
const EXCLUSIVE: u8 = 6;
const ACCESS_EXCLUSIVE: u8 = 7;

#[derive(Default)]
struct RpcCnt {
  tso: Cell<u64>,
  get: Cell<u64>,
  scan: Cell<u64>,
  prewrite: Cell<u64>,
  commit: Cell<u64>,
}

impl RpcCnt {
  fn reset(&self) {
    self.tso.set(0);
    self.get.set(0);
    self.scan.set(0);
    self.prewrite.set(0);
    self.commit.set(0);
  }
}

#[derive(Clone)]
struct CountingClient {
  inner: MockTiKvClient,
  cnt: Rc<RpcCnt>,
}

impl CountingClient {
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      cnt: Rc::new(RpcCnt::default()),
    }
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
    self.cnt.prewrite.set(self.cnt.prewrite.get() + 1);
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.cnt.commit.set(self.cnt.commit.get() + 1);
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
    self.cnt.tso.set(self.cnt.tso.get() + 1);
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.cnt.get.set(self.cnt.get.get() + 1);
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.cnt.scan.set(self.cnt.scan.get() + 1);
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
fn weak_modes_skip_rpc_when_warm_and_conflict_on_strong_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = CountingClient::new(MockTiKvClient::new(
      cluster.clone(),
      cluster.codec("anydb")?,
    ));
    let cat = Catalog::new(client.clone())?;
    let budget = TimeoutBudget::empty();
    let tbl = scope(77);
    let me = holder(1, 1);
    let other = holder(2, 2);

    cat.set_table_lock_snapshot_lease(now_ms().saturating_add(30_000), 0);

    // Cold table must not skip TiKV verification for any mode.
    for mode in [
      ACCESS_SHARE,
      ROW_SHARE,
      ROW_EXCLUSIVE,
      SHARE_UPDATE_EXCLUSIVE,
    ] {
      assert!(!cat.can_skip_durable_weak_table_lock(tbl, mode));
    }

    // Warm via empty CDC mask -> all three weak modes pass with zero RPCs.
    cat.apply_table_lock_cdc(tbl, Some(0));
    client.cnt.reset();
    for mode in [ACCESS_SHARE, ROW_SHARE, ROW_EXCLUSIVE] {
      assert!(cat.can_skip_durable_weak_table_lock(tbl, mode));
      let outcome = cat.check_table_lock_conflict(tbl, me, mode, budget).await?;
      assert_eq!(outcome, TableLockAcquire::Acquired);
    }
    assert_eq!(client.cnt.tso.get(), 0);
    assert_eq!(client.cnt.get.get(), 0);
    assert_eq!(client.cnt.scan.get(), 0);
    assert_eq!(client.cnt.prewrite.get(), 0);
    assert_eq!(client.cnt.commit.get(), 0);

    // Strong modes never take the weak fast path even when scope is empty.
    for strong in [SHARE_UPDATE_EXCLUSIVE, SHARE, EXCLUSIVE, ACCESS_EXCLUSIVE] {
      assert!(!cat.can_skip_durable_weak_table_lock(tbl, strong));
    }

    // Compatible weak mask (`ROW EXCLUSIVE`) keeps all weak modes zero-RPC.
    cat.apply_table_lock_cdc(tbl, Some(1_u16 << ROW_EXCLUSIVE));
    client.cnt.reset();
    for mode in [ACCESS_SHARE, ROW_SHARE, ROW_EXCLUSIVE] {
      assert!(cat.can_skip_durable_weak_table_lock(tbl, mode));
      let outcome = cat.check_table_lock_conflict(tbl, me, mode, budget).await?;
      assert_eq!(outcome, TableLockAcquire::Acquired);
    }
    assert_eq!(client.cnt.tso.get(), 0);
    assert_eq!(client.cnt.get.get(), 0);
    assert_eq!(client.cnt.scan.get(), 0);

    // `SHARE` conflicts with `ROW EXCLUSIVE` while allowing `ACCESS SHARE` and `ROW SHARE`.
    let (acq, _) = cat
      .acquire_table_lock_grant(tbl, other, SHARE, budget)
      .await?;
    assert_eq!(acq, TableLockAcquire::Acquired);
    cat.apply_table_lock_cdc(tbl, Some(1_u16 << SHARE));
    assert!(cat.can_skip_durable_weak_table_lock(tbl, ACCESS_SHARE));
    assert!(cat.can_skip_durable_weak_table_lock(tbl, ROW_SHARE));
    assert!(!cat.can_skip_durable_weak_table_lock(tbl, ROW_EXCLUSIVE));
    assert_eq!(
      cat
        .check_table_lock_conflict(tbl, me, ROW_EXCLUSIVE, budget)
        .await?,
      TableLockAcquire::Conflict
    );
    assert!(cat.release_table_lock(tbl, other, SHARE, budget).await?);

    // `EXCLUSIVE` conflicts with `ROW SHARE` and `ROW EXCLUSIVE`, allows `ACCESS SHARE`.
    let (acq, _) = cat
      .acquire_table_lock_grant(tbl, other, EXCLUSIVE, budget)
      .await?;
    assert_eq!(acq, TableLockAcquire::Acquired);
    cat.apply_table_lock_cdc(tbl, Some(1_u16 << EXCLUSIVE));
    assert!(cat.can_skip_durable_weak_table_lock(tbl, ACCESS_SHARE));
    assert!(!cat.can_skip_durable_weak_table_lock(tbl, ROW_SHARE));
    assert!(!cat.can_skip_durable_weak_table_lock(tbl, ROW_EXCLUSIVE));
    assert_eq!(
      cat
        .check_table_lock_conflict(tbl, me, ROW_SHARE, budget)
        .await?,
      TableLockAcquire::Conflict
    );
    assert_eq!(
      cat
        .check_table_lock_conflict(tbl, me, ROW_EXCLUSIVE, budget)
        .await?,
      TableLockAcquire::Conflict
    );
    assert!(
      cat
        .release_table_lock(tbl, other, EXCLUSIVE, budget)
        .await?
    );

    // `guard_mask: None` invalidates the scope and forces TiKV verification.
    cat.apply_table_lock_cdc(tbl, Some(0));
    assert!(cat.can_skip_durable_weak_table_lock(tbl, ROW_EXCLUSIVE));
    cat.apply_table_lock_cdc(tbl, None);
    assert!(!cat.can_skip_durable_weak_table_lock(tbl, ROW_EXCLUSIVE));
    client.cnt.reset();
    assert_eq!(
      cat
        .check_table_lock_conflict(tbl, me, ROW_EXCLUSIVE, budget)
        .await?,
      TableLockAcquire::Acquired
    );
    assert_eq!(client.cnt.tso.get(), 1);
    assert_eq!(client.cnt.get.get(), 1);
    assert_eq!(client.cnt.scan.get(), 1);

    // Expired lease disables the fast path for every weak mode.
    let guard_key = table_lock_guard_key(tbl.org_id, tbl.db_id, tbl.table_id);
    assert!(cat.get_raw(&guard_key, budget).await?.is_none());
    cat.expire_table_lock_snapshot();
    for mode in [ACCESS_SHARE, ROW_SHARE, ROW_EXCLUSIVE] {
      assert!(!cat.can_skip_durable_weak_table_lock(tbl, mode));
    }
    client.cnt.reset();
    assert_eq!(
      cat
        .check_table_lock_conflict(tbl, me, ROW_EXCLUSIVE, budget)
        .await?,
      TableLockAcquire::Acquired
    );
    assert_eq!(client.cnt.tso.get(), 1);
    assert_eq!(client.cnt.get.get(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
