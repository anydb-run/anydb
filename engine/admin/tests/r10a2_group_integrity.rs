//! Concurrency and referential integrity coverage for CPU group administration.

use std::{
  cell::Cell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_admin_core::{
  AdminIdentity, Error, GroupAdminSpi, OrgAdminSpi, TiKvAdminPlane, UserAdminSpi,
  key::group_key, rule::DEFAULT_GROUP,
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

type Handles = (Rc<Cell<bool>>, Rc<Notify>, Rc<Notify>);

#[derive(Clone)]
struct GateClient {
  inner: MockTiKvClient,
  armed: Rc<Cell<bool>>,
  entered: Rc<Notify>,
  resume: Rc<Notify>,
  gate_tso: bool,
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
    if hit && self.armed.get() {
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
    let ts = self.inner.tso().await?;
    if self.gate_tso {
      self.pause_once().await;
    }
    Ok(ts)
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

fn budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn gated_client(cluster: &MockCluster, gate_tso: bool, lock_probe: Vec<u8>) -> (GateClient, Handles) {
  let armed = Rc::new(Cell::new(false));
  let entered = Rc::new(Notify::new());
  let resume = Rc::new(Notify::new());
  let client = GateClient {
    inner: MockTiKvClient::new(cluster.clone(), cluster.codec("anydb").expect("codec")),
    armed: Rc::clone(&armed),
    entered: Rc::clone(&entered),
    resume: Rc::clone(&resume),
    gate_tso,
    lock_probe,
  };
  (client, (armed, entered, resume))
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

#[test]
fn add_user_group_rejects_revoked_grant_after_old_start_ts() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let (client, (armed, entered, resume)) = gated_client(&cluster, true, Vec::new());
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity();

    plane
      .init_default_groups(&plat, budget())
      .await
      .expect("init defaults");
    let org_id = plane.org_ensure(&plat, 20, 1, budget()).await.expect("org");
    let tenant = tenant_identity(org_id.get());
    let (uid, _) = plane
      .user_create(&tenant, None, "bob", None, budget())
      .await
      .expect("user");
    assert!(
      plane
        .grant_org_group(&plat, org_id, 2, budget())
        .await
        .expect("grant")
    );

    // Pause `add_user_group` after it allocates its transaction start timestamp.
    armed.set(true);
    let add_plane = plane.clone();
    let add_tenant = tenant.clone();
    let add_task = hio::spawn_local(async move {
      add_plane
        .add_user_group(&add_tenant, None, uid, 2, budget())
        .await
    });
    entered.notified().await;

    // The concurrent revocation commits after the add transaction's start_ts.
    assert!(
      plane
        .revoke_org_group(&plat, org_id, 2, budget())
        .await
        .expect("revoke")
    );
    resume.notify_one();

    let added = add_task.await.expect("join");
    assert!(matches!(added, Err(Error::GroupNotGranted)));
    assert!(
      plane
        .list_user_group(&tenant, None, None, budget())
        .await
        .expect("list")
        .is_empty()
    );
  });
}

#[test]
fn delete_group_serializes_with_concurrent_grant() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let probe = group_key(3);
    let (client, (armed, entered, resume)) = gated_client(&cluster, false, probe);
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity();

    plane
      .init_default_groups(&plat, budget())
      .await
      .expect("init defaults");
    plane
      .set_group(&plat, 3, 5_000, budget())
      .await
      .expect("set group");
    let org_id = plane.org_ensure(&plat, 20, 1, budget()).await.expect("org");

    // Pause the grant after it acquires its shared lock on the group definition.
    armed.set(true);
    let grant_plane = plane.clone();
    let grant_plat = plat.clone();
    let grant_task = hio::spawn_local(async move {
      grant_plane
        .grant_org_group(&grant_plat, org_id, 3, budget())
        .await
    });
    entered.notified().await;

    let delete_plane = plane.clone();
    let delete_plat = plat.clone();
    let delete_task = hio::spawn_local(async move {
      delete_plane.delete_group(&delete_plat, 3, budget()).await
    });
    sleep(Duration::from_millis(2)).await;
    resume.notify_one();

    assert!(grant_task.await.expect("join").expect("grant"));
    assert!(matches!(
      delete_task.await.expect("join"),
      Err(Error::Conflict(_))
    ));
    assert!(
      plane
        .list_org_group(&plat, Some(org_id), budget())
        .await
        .expect("list")
        .iter()
        .any(|row| row.org_id == org_id.get() && row.group_id == 3)
    );
    assert!(
      plane
        .get_group(3, budget())
        .await
        .expect("get")
        .is_some()
    );
  });
}

#[test]
fn delete_group_blocks_concurrent_grant_when_delete_wins() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let probe = group_key(3);
    let (client, (armed, entered, resume)) = gated_client(&cluster, false, probe);
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity();

    plane
      .init_default_groups(&plat, budget())
      .await
      .expect("init defaults");
    plane
      .set_group(&plat, 3, 5_000, budget())
      .await
      .expect("set group");
    let org_id = plane.org_ensure(&plat, 20, 1, budget()).await.expect("org");

    // Pause deletion after it acquires the exclusive lock on the group row.
    armed.set(true);
    let delete_plane = plane.clone();
    let delete_plat = plat.clone();
    let delete_task = hio::spawn_local(async move {
      delete_plane.delete_group(&delete_plat, 3, budget()).await
    });
    entered.notified().await;

    let grant_plane = plane.clone();
    let grant_plat = plat.clone();
    let grant_task = hio::spawn_local(async move {
      grant_plane
        .grant_org_group(&grant_plat, org_id, 3, budget())
        .await
    });
    sleep(Duration::from_millis(2)).await;
    resume.notify_one();

    assert!(delete_task.await.expect("join").expect("delete"));
    assert!(matches!(
      grant_task.await.expect("join"),
      Err(Error::GroupNotFound)
    ));
    assert!(
      plane
        .list_org_group(&plat, Some(org_id), budget())
        .await
        .expect("list")
        .is_empty()
    );
    assert!(
      plane
        .get_group(3, budget())
        .await
        .expect("get")
        .is_none()
    );
  });
}

#[test]
fn group_referential_integrity_and_status_semantics() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let (client, _) = gated_client(&cluster, false, Vec::new());
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity();

    plane
      .init_default_groups(&plat, budget())
      .await
      .expect("init defaults");
    assert!(matches!(
      plane.delete_group(&plat, DEFAULT_GROUP, budget()).await,
      Err(Error::Conflict(_))
    ));
    assert!(
      plane
        .get_group(DEFAULT_GROUP, budget())
        .await
        .expect("default group")
        .is_some()
    );

    let org_id = plane.org_ensure(&plat, 20, 1, budget()).await.expect("org");
    assert!(matches!(
      plane
        .grant_org_group(&plat, OrgId::new(999), 2, budget())
        .await,
      Err(Error::Org(_))
    ));
    let suspended = plane.org_ensure(&plat, 20, 2, budget()).await.expect("org 2");
    plane
      .org_set_suspended(&plat, 20, 2, true, budget())
      .await
      .expect("suspend");
    assert!(matches!(
      plane
        .grant_org_group(&plat, suspended, 2, budget())
        .await,
      Err(Error::Forbidden(_))
    ));

    assert!(
      plane
        .grant_org_group(&plat, org_id, 2, budget())
        .await
        .expect("grant")
    );
    assert!(matches!(
      plane.delete_group(&plat, 2, budget()).await,
      Err(Error::Conflict(_))
    ));
    assert!(
      plane
        .revoke_org_group(&plat, org_id, 2, budget())
        .await
        .expect("revoke")
    );
    assert!(
      plane
        .delete_group(&plat, 2, budget())
        .await
        .expect("delete")
    );
    assert!(
      plane
        .get_group(2, budget())
        .await
        .expect("deleted")
        .is_none()
    );
    assert!(
      !plane
        .delete_group(&plat, 2, budget())
        .await
        .expect("missing")
    );

    plane
      .set_group(&plat, 3, 4_000, budget())
      .await
      .expect("create group");
    plane
      .set_group(&plat, 3, 4_500, budget())
      .await
      .expect("update group");
    plane
      .set_group(&plat, 3, 4_500, budget())
      .await
      .expect("idempotent group");
    assert_eq!(
      plane
        .get_group(3, budget())
        .await
        .expect("get group")
        .expect("present")
        .cpu_ms,
      4_500
    );
    plane
      .set_org_weight(&plat, org_id, 2_500, budget())
      .await
      .expect("set weight");
    plane
      .set_org_weight(&plat, org_id, 2_500, budget())
      .await
      .expect("idempotent weight");
    plane
      .set_org_weight(&plat, org_id, 750, budget())
      .await
      .expect("update weight");
    assert_eq!(
      plane
        .effective_org_weight(org_id, budget())
        .await
        .expect("effective weight")
        .get(),
      750
    );
  });
}

#[test]
fn platform_user_filter_resolves_owner_org() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let (client, _) = gated_client(&cluster, false, Vec::new());
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity();

    plane
      .init_default_groups(&plat, budget())
      .await
      .expect("init defaults");
    let org_a = plane.org_ensure(&plat, 20, 1, budget()).await.expect("org a");
    let org_b = plane.org_ensure(&plat, 20, 2, budget()).await.expect("org b");
    let tenant_a = tenant_identity(org_a.get());
    let tenant_b = tenant_identity(org_b.get());
    let (uid_a, _) = plane
      .user_create(&tenant_a, None, "alice", None, budget())
      .await
      .expect("user a");
    let (uid_b, _) = plane
      .user_create(&tenant_b, None, "bob", None, budget())
      .await
      .expect("user b");
    assert!(
      plane
        .grant_org_group(&plat, org_b, 2, budget())
        .await
        .expect("grant b")
    );
    assert!(
      plane
        .grant_org_group(&plat, org_a, 2, budget())
        .await
        .expect("grant a")
    );
    assert!(
      plane
        .add_user_group(&tenant_b, None, uid_b, 2, budget())
        .await
        .expect("add b")
    );
    assert!(
      plane
        .add_user_group(&tenant_a, None, uid_a, 2, budget())
        .await
        .expect("add a")
    );

    let rows = plane
      .list_user_group(&plat, None, Some(uid_b), budget())
      .await
      .expect("platform user filter");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].org_id, org_b.get());
    assert_eq!(rows[0].user_id, uid_b.get());
    assert_eq!(rows[0].group_id, 2);

    assert!(
      plane
        .list_user_group(&tenant_a, None, Some(uid_b), budget())
        .await
        .expect("tenant filter")
        .is_empty()
    );
    assert!(
      plane
        .list_user_group(&plat, None, Some(anydb_base::UserId::new(999_999)), budget())
        .await
        .expect("unknown user")
        .is_empty()
    );
  });
}
