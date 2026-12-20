//! Tests for `upsert_node_lease` atomic recovery/RPC budget and paginated
//! `sweep_expired_holder_page` (r18c4).

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, LeaseOwnerId, NodeId, TimeoutBudget, tso_physical_ms};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLockId, AdvisoryLockManager, Catalog, LockMode, LockReq, NodeLease,
  advisory_owner_raw, node_lease_key,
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

const TTL_MS: u64 = 30_000;

#[derive(Clone)]
struct CountingClient {
  inner: MockTiKvClient,
  tso_cnt: Rc<Cell<usize>>,
  get_cnt: Rc<Cell<usize>>,
  prewrite_cnt: Rc<Cell<usize>>,
}

impl CountingClient {
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      tso_cnt: Rc::new(Cell::new(0)),
      get_cnt: Rc::new(Cell::new(0)),
      prewrite_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn reset(&self) {
    self.tso_cnt.set(0);
    self.get_cnt.set(0);
    self.prewrite_cnt.set(0);
  }
}

impl KvIdentity for CountingClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for CountingClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.prewrite_cnt.set(self.prewrite_cnt.get() + 1);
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
fn upsert_node_lease_recovers_after_expiry_with_single_cas_round_trip() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = CountingClient::new(MockTiKvClient::new(cluster.clone(), codec));
    let catalog = Catalog::new(client.clone())?;
    let node_id = NodeId::new(17).ok_or("invalid node id")?;
    let owner_a = LeaseOwnerId::new([0x11_u8; 16]);
    let owner_b = LeaseOwnerId::new([0x22_u8; 16]);
    let budget = TimeoutBudget::empty();

    // Initial insert via upsert: 1 TSO (for snapshot) + 1 Get + 1 CAS Put.
    // Note: 2PC commit also allocates a commit_ts TSO inside commit_mutation_li_at.
    client.reset();
    let first = catalog
      .upsert_node_lease(
        NodeLease {
          node_id,
          owner_id: owner_a,
          expire_ts_ms: 0,
          applied_control_ts: 400,
          oldest_active_start_ts: 100,
        },
        TTL_MS,
        budget,
      )
      .await?
      .ok_or("initial upsert must succeed")?;
    assert_eq!(first.applied_control_ts, 400);
    assert_eq!(client.get_cnt.get(), 1);
    assert_eq!(client.prewrite_cnt.get(), 1);
    assert_eq!(client.tso_cnt.get(), 1, "1PC single-key CAS must use exactly 1 TSO");

    // Live lease held by owner_a must reject owner_b with zero writes.
    client.reset();
    let rejected = catalog
      .upsert_node_lease(
        NodeLease {
          node_id,
          owner_id: owner_b,
          expire_ts_ms: 0,
          applied_control_ts: 900,
          oldest_active_start_ts: 0,
        },
        TTL_MS,
        budget,
      )
      .await?;
    assert!(rejected.is_none());
    assert_eq!(client.tso_cnt.get(), 1);
    assert_eq!(client.get_cnt.get(), 1);
    assert_eq!(client.prewrite_cnt.get(), 0);

    // Advance past the 30s TTL: same owner must atomically recover and keep
    // `applied_control_ts` monotonic.
    cluster.advance_physical_ms(TTL_MS + 5_000);
    client.reset();
    let recovered = catalog
      .upsert_node_lease(
        NodeLease {
          node_id,
          owner_id: owner_a,
          expire_ts_ms: 0,
          applied_control_ts: 200,
          oldest_active_start_ts: 50,
        },
        TTL_MS,
        budget,
      )
      .await?
      .ok_or("same owner must recover expired lease")?;
    assert_eq!(recovered.owner_id, owner_a);
    assert_eq!(recovered.applied_control_ts, 400);
    assert_eq!(recovered.oldest_active_start_ts, 50);
    assert_eq!(client.get_cnt.get(), 1);
    assert_eq!(client.prewrite_cnt.get(), 1);
    assert_eq!(client.tso_cnt.get(), 1, "1PC single-key CAS must use exactly 1 TSO");

    // Advance past TTL again: a different owner takes over with its own watermark.
    cluster.advance_physical_ms(TTL_MS + 5_000);
    let takeover = catalog
      .upsert_node_lease(
        NodeLease {
          node_id,
          owner_id: owner_b,
          expire_ts_ms: 0,
          applied_control_ts: 50,
          oldest_active_start_ts: 0,
        },
        TTL_MS,
        budget,
      )
      .await?
      .ok_or("expired lease must be taken over by peer")?;
    assert_eq!(takeover.owner_id, owner_b);
    assert_eq!(takeover.applied_control_ts, 50);
    Ok(())
  })
}

#[test]
fn sweep_expired_holder_page_paginates_and_keeps_live_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let catalog = Catalog::new(client.clone())?;
    let budget = TimeoutBudget::empty();
    let org_id = 1_u64;
    let db_id = 2_u64;

    let dead_node = NodeId::new(10).ok_or("invalid dead node")?;
    let dead_mgr = AdvisoryLockManager::new(
      Catalog::new(client.clone())?,
      dead_node,
      advisory_owner_raw(dead_node, 0),
      TTL_MS,
    );
    let live_node = NodeId::new(20).ok_or("invalid live node")?;
    let live_owner = advisory_owner_raw(live_node, 0);
    let live_mgr =
      AdvisoryLockManager::new(Catalog::new(client.clone())?, live_node, live_owner, TTL_MS);

    let now_ms = tso_physical_ms(client.tso().await?);
    catalog
      .put_raw(
        &node_lease_key(live_node.get()),
        &NodeLease {
          node_id: live_node,
          owner_id: live_owner,
          expire_ts_ms: now_ms.saturating_add(60_000),
          applied_control_ts: 0,
          oldest_active_start_ts: 0,
        }
        .encode(),
        budget,
      )
      .await?;

    for idx in 1..=5_u64 {
      let id = AdvisoryLockId::new(AdvisoryKind::Big, idx);
      assert!(
        dead_mgr
          .try_acquire(LockReq::new(org_id, db_id, id, LockMode::Session, 1), budget)
          .await?
      );
    }
    let live_id = AdvisoryLockId::new(AdvisoryKind::Big, 99);
    assert!(
      live_mgr
        .try_acquire(
          LockReq::new(org_id, db_id, live_id, LockMode::Session, 2),
          budget
        )
        .await?
    );

    let mut cursor: Option<Vec<u8>> = None;
    let mut page_cnt = 0_usize;
    let mut reclaimed_total = 0_u32;
    loop {
      let (reclaimed, next) = live_mgr
        .sweep_expired_holder_page(cursor.as_deref(), 2, budget)
        .await?;
      page_cnt = page_cnt.saturating_add(1);
      reclaimed_total = reclaimed_total.saturating_add(reclaimed);
      cursor = next;
      if cursor.is_none() {
        break;
      }
    }
    assert!(page_cnt >= 3, "expected multiple pages, got {page_cnt}");
    assert_eq!(reclaimed_total, 5);
    assert!(
      catalog
        .get_advisory_lock(org_id, db_id, live_id, budget)
        .await?
        .is_some(),
      "live holder lock must survive sweep"
    );
    Ok(())
  })
}
