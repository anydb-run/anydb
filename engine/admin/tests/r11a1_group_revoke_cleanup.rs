//! Revocation cleanup, stale selection removal and concurrent add/revoke coverage.

use std::{
  cell::Cell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_admin_core::{
  AdminIdentity, GroupAdminSpi, OrgAdminSpi, TiKvAdminPlane, UserAdminSpi,
  key::group_org_key, rule::DEFAULT_GROUP_LI,
};
use anydb_base::{AdaptiveWindow, OrgId, RoleId, RoleScope, TimeoutBudget};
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
use hio::{MockRuntime, sync::Notify, time::sleep};

#[derive(Clone)]
struct GateClient {
  inner: MockTiKvClient,
  armed: Rc<Cell<bool>>,
  entered: Rc<Notify>,
  resume: Rc<Notify>,
  lock_probe: Vec<u8>,
}

impl GateClient {
  async fn pause_once(&self) {
    if self.armed.replace(false) {
      self.entered.notify_one();
      self.resume.notified().await;
    }
  }
}

impl KvIdentity for GateClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for GateClient {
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
    let hit = !self.lock_probe.is_empty()
      && req
        .key_li
        .iter()
        .any(|key| key.as_slice() == self.lock_probe.as_slice());
    let resp = self.inner.pessimistic_lock(req).await?;
    if hit {
      self.pause_once().await;
    }
    Ok(resp)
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

impl KvClient for GateClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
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
    self
      .inner
      .warm_prefix(start, end, max_region, budget)
      .await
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

fn budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn platform_identity() -> AdminIdentity {
  AdminIdentity {
    org_id: OrgId::new(1),
    org_name: "sys".to_owned(),
    role_id: RoleId::new(1),
    role_name: "root".to_owned(),
    user_id: None,
    scope: RoleScope::OrgAdmin,
    platform: true,
  }
}

fn tenant_identity(org_id: u64) -> AdminIdentity {
  AdminIdentity {
    org_id: OrgId::new(org_id),
    org_name: format!("org_{org_id}"),
    role_id: RoleId::new(10),
    role_name: "admin".to_owned(),
    user_id: None,
    scope: RoleScope::OrgAdmin,
    platform: false,
  }
}

fn plain_plane(cluster: &MockCluster) -> TiKvAdminPlane<MockTiKvClient> {
  let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb").expect("codec"));
  TiKvAdminPlane::new(client, OrgId::new(1), "sys")
}

#[test]
fn revoke_clears_selection_and_regrant_keeps_user_on_default() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let plane = plain_plane(&cluster);
    let plat = platform_identity();
    plane
      .init_default_groups(&plat, budget())
      .await
      .expect("init defaults");
    let org_id = plane.org_ensure(&plat, 20, 1, budget()).await.expect("org");
    let tenant = tenant_identity(org_id.get());
    let (uid, _) = plane
      .user_create(&tenant, None, "alice", None, budget())
      .await
      .expect("user");
    assert!(
      plane
        .grant_org_group(&plat, org_id, 2, budget())
        .await
        .expect("grant")
    );
    assert!(
      plane
        .add_user_group(&tenant, None, uid, 2, budget())
        .await
        .expect("select")
    );
    assert_eq!(
      plane
        .effective_cpu_ms(Some((org_id, uid)), budget())
        .await
        .expect("effective before revoke"),
      DEFAULT_GROUP_LI[1].1
    );

    assert!(
      plane
        .revoke_org_group(&plat, org_id, 2, budget())
        .await
        .expect("revoke")
    );
    assert!(
      plane
        .list_user_group(&tenant, None, None, budget())
        .await
        .expect("list after revoke")
        .is_empty()
    );
    assert!(
      plane
        .list_user_group(&plat, None, None, budget())
        .await
        .expect("platform list after revoke")
        .is_empty()
    );

    assert!(
      plane
        .grant_org_group(&plat, org_id, 2, budget())
        .await
        .expect("regrant")
    );
    assert!(
      plane
        .list_user_group(&tenant, None, None, budget())
        .await
        .expect("list after regrant")
        .is_empty()
    );
    assert_eq!(
      plane
        .effective_cpu_ms(Some((org_id, uid)), budget())
        .await
        .expect("effective after regrant"),
      DEFAULT_GROUP_LI[0].1
    );
  });
}

#[test]
fn remove_user_group_cleans_stale_selection_without_active_org_user() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let plane = plain_plane(&cluster);
    let plat = platform_identity();
    plane
      .init_default_groups(&plat, budget())
      .await
      .expect("init defaults");

    let suspended_org = plane.org_ensure(&plat, 20, 1, budget()).await.expect("org");
    let suspended_tenant = tenant_identity(suspended_org.get());
    let (suspended_uid, _) = plane
      .user_create(&suspended_tenant, None, "bob", None, budget())
      .await
      .expect("user");
    assert!(
      plane
        .grant_org_group(&plat, suspended_org, 2, budget())
        .await
        .expect("grant")
    );
    assert!(
      plane
        .add_user_group(&suspended_tenant, None, suspended_uid, 2, budget())
        .await
        .expect("select")
    );
    plane
      .org_set_suspended(&plat, 20, 1, true, budget())
      .await
      .expect("suspend");
    assert!(
      plane
        .remove_user_group(&suspended_tenant, None, suspended_uid, 2, budget())
        .await
        .expect("remove under suspended org")
    );
    assert!(
      plane
        .list_user_group(&suspended_tenant, None, None, budget())
        .await
        .expect("list suspended")
        .is_empty()
    );
    assert!(
      !plane
        .remove_user_group(&suspended_tenant, None, suspended_uid, 2, budget())
        .await
        .expect("remove missing")
    );

    let deleted_org = plane.org_ensure(&plat, 20, 2, budget()).await.expect("org 2");
    let deleted_tenant = tenant_identity(deleted_org.get());
    let (deleted_uid, _) = plane
      .user_create(&deleted_tenant, None, "carol", None, budget())
      .await
      .expect("user 2");
    assert!(
      plane
        .grant_org_group(&plat, deleted_org, 2, budget())
        .await
        .expect("grant 2")
    );
    assert!(
      plane
        .add_user_group(&deleted_tenant, None, deleted_uid, 2, budget())
        .await
        .expect("select 2")
    );
    plane
      .org_store()
      .delete_user(deleted_org, deleted_uid, budget())
      .await
      .expect("delete user")
      .expect("user row");
    assert!(
      plane
        .remove_user_group(&deleted_tenant, None, deleted_uid, 2, budget())
        .await
        .expect("remove deleted user selection")
    );
    assert!(
      plane
        .list_user_group(&deleted_tenant, None, None, budget())
        .await
        .expect("list deleted user")
        .is_empty()
    );
  });
}

#[test]
fn concurrent_add_and_revoke_leave_no_selection() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let plat = platform_identity();
    let org_probe = {
      let plane = plain_plane(&cluster);
      plane
        .init_default_groups(&plat, budget())
        .await
        .expect("init defaults");
      plane.org_ensure(&plat, 20, 1, budget()).await.expect("org")
    };
    let grant_probe = group_org_key(org_probe.get(), 2);
    let armed = Rc::new(Cell::new(false));
    let entered = Rc::new(Notify::new());
    let resume = Rc::new(Notify::new());
    let client = GateClient {
      inner: MockTiKvClient::new(cluster.clone(), cluster.codec("anydb").expect("codec")),
      armed: Rc::clone(&armed),
      entered: Rc::clone(&entered),
      resume: Rc::clone(&resume),
      lock_probe: grant_probe,
    };
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let tenant = tenant_identity(org_probe.get());
    let (uid, _) = plane
      .user_create(&tenant, None, "dave", None, budget())
      .await
      .expect("user");
    assert!(
      plane
        .grant_org_group(&plat, org_probe, 2, budget())
        .await
        .expect("grant")
    );

    armed.set(true);
    let add_plane = plane.clone();
    let add_tenant = tenant.clone();
    let add_task = hio::spawn_local(async move {
      add_plane
        .add_user_group(&add_tenant, None, uid, 2, budget())
        .await
    });
    entered.notified().await;

    let revoke_plane = plane.clone();
    let revoke_plat = plat.clone();
    let revoke_task = hio::spawn_local(async move {
      revoke_plane
        .revoke_org_group(&revoke_plat, org_probe, 2, budget())
        .await
    });
    sleep(Duration::from_millis(2)).await;
    resume.notify_one();

    assert!(add_task.await.expect("add join").expect("add"));
    assert!(revoke_task.await.expect("revoke join").expect("revoke"));
    assert!(
      plane
        .list_user_group(&tenant, None, None, budget())
        .await
        .expect("list")
        .is_empty()
    );
    assert_eq!(
      plane
        .effective_cpu_ms(Some((org_probe, uid)), budget())
        .await
        .expect("effective"),
      DEFAULT_GROUP_LI[0].1
    );
  });
}
