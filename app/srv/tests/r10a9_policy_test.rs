//! Policy loader fails closed, preserves cached snapshots and avoids head-of-line blocking.

use std::{
  cell::{Cell, RefCell},
  num::NonZeroU32,
  rc::Rc,
  thread,
  time::{Duration, Instant},
};

use anydb_admin_core::{
  AdminIdentity, GroupAdminSpi as _, OrgAdminSpi as _, TiKvAdminPlane, key::org_weight_key,
};
use anydb_base::{
  AdaptiveWindow, RoleId, RoleScope, TimeoutBudget, TimeoutKind,
  cpu::{self, GroupPolicy, org_set_weight},
};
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
use anydb_org::{DEFAULT_ORG, seed_org_id};
use anydb_srv::server::scope::ModuleScope;
use hio::{MockRuntime, sync::Notify, time::timeout};

type KeySlot = Rc<RefCell<Option<Vec<u8>>>>;

#[derive(Clone)]
struct TestClient {
  inner: MockTiKvClient,
  fail_key: KeySlot,
  fail_once: Rc<Cell<bool>>,
  slow_key: KeySlot,
  slow_gate: Rc<Cell<bool>>,
  entered: Rc<Notify>,
  resume: Rc<Notify>,
}

impl TestClient {
  fn new(cluster: &MockCluster) -> Self {
    Self {
      inner: MockTiKvClient::new(cluster.clone(), cluster.codec("anydb").expect("codec")),
      fail_key: Rc::new(RefCell::new(None)),
      fail_once: Rc::new(Cell::new(false)),
      slow_key: Rc::new(RefCell::new(None)),
      slow_gate: Rc::new(Cell::new(false)),
      entered: Rc::new(Notify::new()),
      resume: Rc::new(Notify::new()),
    }
  }

  fn has_key(req: &GetReq, needle: &KeySlot) -> bool {
    let needle = needle.borrow();
    let Some(needle) = needle.as_ref() else {
      return false;
    };
    req.key_li.iter().any(|key| key == needle)
  }
}

impl KvIdentity for TestClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for TestClient {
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

impl KvClient for TestClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    if Self::has_key(&req, &self.fail_key) && self.fail_once.replace(false) {
      return Err(KvError::Timeout(TimeoutKind::Statement));
    }
    if self.slow_gate.get() && Self::has_key(&req, &self.slow_key) {
      self.slow_gate.set(false);
      self.entered.notify_one();
      self.resume.notified().await;
    }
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
    role_name: "root".to_owned(),
    user_id: None,
    scope: RoleScope::OrgAdmin,
    platform: true,
  }
}

#[test]
fn policy_failure_never_caches_default_weight() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = TestClient::new(&cluster);
    let plane = TiKvAdminPlane::new(client.clone(), seed_org_id(DEFAULT_ORG), DEFAULT_ORG);
    let budget = TimeoutBudget::empty();
    let plat = platform_identity();
    plane
      .init_default_groups(&plat, budget)
      .await
      .expect("init");
    let org = plane.org_ensure(&plat, 1, 77, budget).await.expect("org");
    plane
      .set_org_weight(&plat, org, 2_500, budget)
      .await
      .expect("set weight");
    *client.fail_key.borrow_mut() = Some(org_weight_key(org.get()));
    client.fail_once.set(true);
    org_set_weight(org, NonZeroU32::new(2_500).expect("weight"));

    let policy = GroupPolicy::default();
    let scope = ModuleScope::new();
    scope
      .attach_policy(&policy, plane.clone())
      .expect("attach policy");
    let before = scope.policy_error_cnt();
    assert!(
      policy.resolve(org, RoleId::new(1), None).await.is_err(),
      "a failed weight load must reject rather than schedule default weight"
    );
    assert!(scope.policy_error_cnt() > before);
    assert_eq!(cpu::org_weight(org).get(), 2_500);

    // A fresh worker recovers normally once storage responds.
    let policy = GroupPolicy::default();
    let scope = ModuleScope::new();
    scope
      .attach_policy(&policy, plane.clone())
      .expect("attach policy");
    let limit = policy
      .resolve(org, RoleId::new(1), None)
      .await
      .expect("recovered lookup")
      .expect("limit");
    assert_eq!(limit.get(), 1_000);
    assert_eq!(cpu::org_weight(org).get(), 2_500);
  });
}

#[test]
fn policy_failure_serves_recent_snapshot_with_short_backoff() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = TestClient::new(&cluster);
    let plane = TiKvAdminPlane::new(client.clone(), seed_org_id(DEFAULT_ORG), DEFAULT_ORG);
    let budget = TimeoutBudget::empty();
    let plat = platform_identity();
    plane
      .init_default_groups(&plat, budget)
      .await
      .expect("init");
    let org = plane.org_ensure(&plat, 1, 78, budget).await.expect("org");
    plane
      .set_org_weight(&plat, org, 2_500, budget)
      .await
      .expect("set weight");
    *client.fail_key.borrow_mut() = Some(org_weight_key(org.get()));

    let policy = GroupPolicy::default();
    let scope = ModuleScope::new();
    scope
      .attach_policy_with_ttl(&policy, plane.clone(), Duration::from_millis(80))
      .expect("attach policy");
    assert_eq!(
      policy
        .resolve(org, RoleId::new(1), None)
        .await
        .expect("cold lookup")
        .expect("limit")
        .get(),
      1_000
    );
    assert_eq!(cpu::org_weight(org).get(), 2_500);

    // Let the cache entry expire, then fail the reload. The recent snapshot
    // must keep its real weight instead of being replaced by the default.
    thread::sleep(Duration::from_millis(120));
    client.fail_once.set(true);
    let before = scope.policy_error_cnt();
    let limit = policy
      .resolve(org, RoleId::new(1), None)
      .await
      .expect("stale snapshot")
      .expect("limit");
    assert_eq!(limit.get(), 1_000);
    assert!(scope.policy_error_cnt() > before);
    assert_eq!(cpu::org_weight(org).get(), 2_500);
  });
}

#[test]
fn policy_worker_does_not_head_of_line_block_other_tenants() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = TestClient::new(&cluster);
    let plane = TiKvAdminPlane::new(client.clone(), seed_org_id(DEFAULT_ORG), DEFAULT_ORG);
    let budget = TimeoutBudget::empty();
    let plat = platform_identity();
    plane
      .init_default_groups(&plat, budget)
      .await
      .expect("init");
    let mut org_li = Vec::new();
    for binding in 1..=16 {
      org_li.push(
        plane
          .org_ensure(&plat, 2, binding, budget)
          .await
          .expect("org"),
      );
    }
    *client.slow_key.borrow_mut() = Some(org_weight_key(org_li[0].get()));
    client.slow_gate.set(true);

    let policy = Rc::new(GroupPolicy::default());
    let scope = ModuleScope::new();
    scope
      .attach_policy(&policy, plane.clone())
      .expect("attach policy");
    let mut handle_li = Vec::new();
    for org in org_li {
      let policy = Rc::clone(&policy);
      handle_li.push(hio::spawn_local(async move {
        policy.resolve(org, RoleId::new(1), None).await
      }));
    }
    timeout(Duration::from_millis(200), client.entered.notified())
      .await
      .expect("slow lookup started");
    let slow = handle_li.remove(0);
    let fast_li = handle_li;
    timeout(Duration::from_millis(500), async {
      for handle in fast_li {
        let result = handle.await.expect("join");
        assert!(result.is_ok());
      }
    })
    .await
    .expect("other tenants must finish while one lookup is stalled");
    client.resume.notify_one();
    assert!(slow.await.expect("join").is_ok());
  });
}
