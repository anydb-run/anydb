//! Tests for r18c2: per-core `SYS_ADMIN_GROUP` caching, concurrent scans, and
//! `BoundedLru` O(1) stale-map eviction semantics.

use std::{cell::Cell, num::NonZeroU32, rc::Rc, time::Instant};

use anydb_admin_core::{
  AdminIdentity, GroupAdminSpi as _, OrgAdminSpi as _, SYS_ADMIN_GROUP, TiKvAdminPlane,
  key::{group_org_prefix, group_user_prefix},
};
use anydb_base::{
  AdaptiveWindow, BoundedLru, OrgId, RoleId, RoleScope, TimeoutBudget, UserId,
  cpu::{GroupCache, GroupPolicy},
};
use anydb_catalog::table_id_of;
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
use anydb_org::{DEFAULT_ORG, seed_org_id};
use anydb_srv::server::scope::ModuleScope;
use hio::MockRuntime;

#[derive(Clone)]
struct CountingClient {
  inner: MockTiKvClient,
  group_def_scan_cnt: Rc<Cell<u64>>,
  grant_scan_cnt: Rc<Cell<u64>>,
  user_scan_cnt: Rc<Cell<u64>>,
  tso_cnt: Rc<Cell<u64>>,
}

impl CountingClient {
  fn new(cluster: &MockCluster) -> Self {
    Self {
      inner: MockTiKvClient::new(cluster.clone(), cluster.codec("anydb").expect("codec")),
      group_def_scan_cnt: Rc::new(Cell::new(0)),
      grant_scan_cnt: Rc::new(Cell::new(0)),
      user_scan_cnt: Rc::new(Cell::new(0)),
      tso_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn reset(&self) {
    self.group_def_scan_cnt.set(0);
    self.grant_scan_cnt.set(0);
    self.user_scan_cnt.set(0);
    self.tso_cnt.set(0);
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
    self.inner.get(req).await
  }
  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if table_id_of(&req.begin) == Some(SYS_ADMIN_GROUP) {
      self.group_def_scan_cnt.set(self.group_def_scan_cnt.get() + 1);
    } else if req.begin.starts_with(&group_org_prefix(1)) {
      self.grant_scan_cnt.set(self.grant_scan_cnt.get() + 1);
    } else if req.begin.starts_with(&group_user_prefix(1, 1)) {
      self.user_scan_cnt.set(self.user_scan_cnt.get() + 1);
    }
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
    self.inner.get_store_safe_ts(store_id, start, end, budget, now).await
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
  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }
  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }
  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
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

fn platform_identity() -> AdminIdentity {
  AdminIdentity {
    org_id: seed_org_id(DEFAULT_ORG),
    org_name: DEFAULT_ORG.to_owned(),
    role_id: RoleId::new(1),
    role_name: String::from("root"),
    user_id: None,
    scope: RoleScope::OrgAdmin,
    platform: true,
  }
}

#[test]
fn effective_policy_caches_group_defs_per_core_and_invalidates_on_write() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = CountingClient::new(&cluster);
    let plane = TiKvAdminPlane::new(client.clone(), seed_org_id(DEFAULT_ORG), DEFAULT_ORG);
    let budget = TimeoutBudget::empty();
    let plat = platform_identity();
    plane.init_default_groups(&plat, budget).await.expect("init");
    let org = plane.org_ensure(&plat, 1, 91, budget).await.expect("org");
    plane.set_group(&plat, 7, 3_000, budget).await.expect("set group 7");
    plane.grant_org_group(&plat, org, 7, budget).await.expect("grant 7");

    client.reset();
    let (limit, _) = plane.effective_policy(None, org, budget).await.expect("first");
    assert_eq!(limit.get(), 1_000);
    assert_eq!(client.group_def_scan_cnt.get(), 1, "cold load scans SYS_ADMIN_GROUP once");

    // Subsequent lookup reuses cached SYS_ADMIN_GROUP definitions with 0 rescans.
    client.reset();
    let (limit2, _) = plane.effective_policy(None, org, budget).await.expect("second");
    assert_eq!(limit2.get(), 1_000);
    assert_eq!(client.group_def_scan_cnt.get(), 0, "warm lookup skips SYS_ADMIN_GROUP scan");

    // Mutating a group definition invalidates the per-core cache immediately.
    plane.set_group(&plat, 1, 2_200, budget).await.expect("update default group");
    client.reset();
    let (limit3, _) = plane.effective_policy(None, org, budget).await.expect("third");
    assert_eq!(limit3.get(), 2_200);
    assert_eq!(client.group_def_scan_cnt.get(), 1);
  });
}

#[test]
fn bounded_lru_evicts_least_recently_used_org_not_smallest_org_id() {
  let lru: BoundedLru<(OrgId, Option<UserId>), NonZeroU32> = BoundedLru::with_const_cap::<3>();
  let k1 = (OrgId::new(1), None);
  let k2 = (OrgId::new(2), None);
  let k3 = (OrgId::new(3), None);
  let k4 = (OrgId::new(4), None);
  let v = NonZeroU32::new(1_000).expect("nz");
  lru.insert(k1, v);
  lru.insert(k2, v);
  lru.insert(k3, v);
  // Touch OrgId(1) so OrgId(2) becomes least recently used.
  assert!(lru.get(&k1).is_some());
  lru.insert(k4, v);
  assert!(lru.get(&k1).is_some(), "hot smallest OrgId must survive eviction");
  assert!(lru.get(&k2).is_none(), "least recently used entry must be evicted");
  assert!(lru.get(&k3).is_some());
  assert!(lru.get(&k4).is_some());
}

#[test]
fn attach_policy_uses_long_ttl_and_zero_steady_state_refreshes() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = CountingClient::new(&cluster);
    let plane = TiKvAdminPlane::new(client.clone(), seed_org_id(DEFAULT_ORG), DEFAULT_ORG);
    let budget = TimeoutBudget::empty();
    let plat = platform_identity();
    plane.init_default_groups(&plat, budget).await.expect("init");
    let org = plane.org_ensure(&plat, 1, 92, budget).await.expect("org");

    let policy = GroupPolicy::default();
    let scope = ModuleScope::new();
    scope.attach_policy(&policy, plane.clone()).expect("attach");
    assert_eq!(policy.resolve(org, RoleId::new(1), None).await.expect("warm").unwrap().get(), 1_000);
    client.reset();
    for _ in 0..32 {
      assert_eq!(policy.resolve(org, RoleId::new(1), None).await.expect("hit").unwrap().get(), 1_000);
    }
    assert_eq!(client.tso_cnt.get(), 0);
    assert_eq!(policy.cache_stat().expect("stat").refresh, 0);
    GroupCache::invalidate_org_local(org);
  });
}
