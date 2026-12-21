//! Role retirement, admin invariants, role inheritance and suspended-org guards.

use core::cell::Cell;
use std::{error, rc::Rc, time::Instant};

use anydb_base::{
  AdaptiveWindow, AuthCredential, EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget,
  TimeoutCeiling,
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
use anydb_org::{
  AclDoc, AclDocKind, AclRecord, DbCleanupBatch, DbEngine, DbInstall, DbRequest, DbRetireSpi,
  DbRetireTarget, EnabledEngineSet, EngineAllocation, Error, InstallFuture, OrgLoader, OrgRole,
  PlatformRoleBinding, Result as OrgResult, RoleMember, TiKvOrgStore, org_role_member_rev_key,
  platform_binding_key, register_db_retire_handler, unregister_db_retire_hook,
};
use hio::{MockRuntime, sync::Notify};

use crate::support::login::login_snapshot;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

struct PgEngine;

impl DbEngine for PgEngine {
  fn kind(&self) -> EngineKind {
    EngineKind::Pg
  }

  fn keyspace_id(&self) -> u32 {
    3
  }

  fn credential(&self, raw: &[u8]) -> OrgResult<AuthCredential> {
    Ok(AuthCredential::ScramSha256(raw.to_vec()))
  }

  fn install<'a>(&'a self, _job: &'a DbInstall, _budget: TimeoutBudget) -> InstallFuture<'a> {
    Box::pin(async { Ok(()) })
  }
}

struct RetireHandler;

impl DbRetireSpi for RetireHandler {
  type Error = String;

  async fn prepare_db_retire(
    &self,
    _target: DbRetireTarget,
    _budget: TimeoutBudget,
  ) -> Result<(), Self::Error> {
    Ok(())
  }

  async fn cleanup_db_batch(
    &self,
    _target: DbRetireTarget,
    _cursor: &[u8],
    _budget: TimeoutBudget,
  ) -> Result<DbCleanupBatch, Self::Error> {
    Ok(DbCleanupBatch {
      cursor: Vec::new(),
      done: true,
    })
  }
}

struct RetireGuard;

impl Drop for RetireGuard {
  fn drop(&mut self) {
    unregister_db_retire_hook(EngineKind::Pg);
  }
}

#[derive(Default)]
struct PrewriteGate {
  armed: Cell<bool>,
  entered: Notify,
  opened: Notify,
}

#[derive(Clone)]
struct GateClient {
  inner: MockTiKvClient,
  gate: Rc<PrewriteGate>,
}

impl GateClient {
  fn new(cluster: MockCluster, codec: KeyspaceCodec, gate: Rc<PrewriteGate>) -> Self {
    Self {
      inner: MockTiKvClient::new(cluster, codec),
      gate,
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

impl KvTxnRpc for GateClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    if self.gate.armed.replace(false) {
      self.gate.entered.notify_one();
      self.gate.opened.notified().await;
    }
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

fn raw_put(cluster: &MockCluster, codec: &KeyspaceCodec, key: &[u8], value: Vec<u8>) {
  let physical = codec.pack_key(key);
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(vec![(physical, Some(value))], start_ts, commit_ts, 0);
}

async fn bind_only_pg<B: KvClient + Clone + 'static>(
  store: &TiKvOrgStore<B>,
  source: u64,
  binding: u64,
  budget: TimeoutBudget,
) -> TestResult<OrgId> {
  let org = store.ensure_bound_org(source, binding, budget).await?;
  let mut meta = store.get_org(org, budget).await?.expect("bound org");
  meta.enabled_engine_set = EnabledEngineSet::NONE;
  meta.enabled_engine_set.insert(EngineKind::Pg);
  store.upsert_org(&meta, budget).await?;
  Ok(org)
}

fn role(org: OrgId, role_id: u64, name: &str, scope: RoleScope) -> OrgRole {
  let mut base = login_snapshot().role_li[0].clone();
  base.org_id = org;
  base.role_id = RoleId::new(role_id);
  base.user_id = None;
  base.engine = EngineKind::Pg;
  base.name = name.into();
  base.scope = scope;
  base.allowed_db_id = None;
  base.valid_until_us = None;
  base.conn_limit = -1;
  base.timeout_ceiling = TimeoutCeiling::default();
  base
}

fn member(org: OrgId, granted: u64, receiver: u64) -> RoleMember {
  RoleMember {
    org_id: org,
    engine: EngineKind::Pg,
    role_id: RoleId::new(granted),
    member_id: RoleId::new(receiver),
    admin_option: false,
    inherit_option: true,
    set_option: true,
  }
}

async fn pg_org<B: KvClient + Clone + 'static>(
  store: &TiKvOrgStore<B>,
  budget: TimeoutBudget,
) -> TestResult<OrgId> {
  let org = store.ensure_bound_org(2, 42, budget).await?;
  store
    .ensure_allocation(&EngineAllocation::new(org, EngineKind::Pg, 1, 0), budget)
    .await?;
  Ok(org)
}

#[test]
fn renamed_dedicated_role_retires_without_orphan_name_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvOrgStore::new(MockTiKvClient::new(cluster.clone(), codec));
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let req = DbRequest {
      source: 2,
      binding: 42,
      namespace: 0,
      ticket: 1,
    };
    let receipt = store
      .create_db(req, &PgEngine, "shop", b"fixture", budget)
      .await?;
    let mut dedicated = store
      .get_role(org, EngineKind::Pg, receipt.resource.role_id, budget)
      .await?
      .expect("dedicated role");
    dedicated.name = "app_owner".into();
    store.alter_role(&dedicated, budget).await?;
    register_db_retire_handler(EngineKind::Pg, Rc::new(RetireHandler));
    let _guard = RetireGuard;
    store
      .delete_db(
        org,
        receipt.resource.db_id,
        receipt.resource.reservation.token,
        budget,
      )
      .await?;
    let snapshot = store
      .load_by_id(org, budget)
      .await?
      .expect("org remains after database retirement");
    assert!(snapshot.role_li.is_empty());
    assert!(
      store
        .get_role_by_name(org, EngineKind::Pg, "app_owner", budget)
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn drop_role_clears_acl_binding_and_guards_last_admin() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvOrgStore::new(MockTiKvClient::new(cluster.clone(), codec.clone()));
    let budget = TimeoutBudget::empty();
    let org = pg_org(&store, budget).await?;

    let mut admin = role(org, 11, "admin", RoleScope::OrgAdmin);
    admin.can_login = true;
    store.create_role(&admin, budget).await?;
    let victim = role(org, 12, "victim", RoleScope::DatabaseScoped);
    store.create_role(&victim, budget).await?;

    store
      .upsert_acl(
        &AclRecord {
          org_id: org,
          engine: EngineKind::Pg,
          role_id: victim.role_id,
          pattern: "~orders:*".into(),
          flag: 1,
          credential: AuthCredential::ScramSha256(b"acl".to_vec()),
        },
        budget,
      )
      .await?;
    let binding = PlatformRoleBinding {
      org_id: org,
      engine: EngineKind::Pg,
      role_id: victim.role_id,
      scope: RoleScope::DatabaseScoped,
      enabled: true,
    };
    raw_put(
      &cluster,
      &codec,
      &platform_binding_key(org, EngineKind::Pg, victim.role_id),
      binding.encode()?,
    );

    let mut downgraded = admin.clone();
    downgraded.scope = RoleScope::DatabaseScoped;
    assert!(matches!(
      store.alter_role(&downgraded, budget).await,
      Err(Error::LastAdmin)
    ));
    assert!(matches!(
      store
        .drop_role(org, EngineKind::Pg, admin.role_id, budget)
        .await,
      Err(Error::LastAdmin)
    ));

    store
      .drop_role(org, EngineKind::Pg, victim.role_id, budget)
      .await?;
    let snapshot = store.load_by_id(org, budget).await?.expect("org");
    assert!(snapshot.acl_li.is_empty());
    assert!(snapshot.binding_li.is_empty());
    assert_eq!(snapshot.role_li.len(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn disabled_binding_does_not_count_as_surviving_admin() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvOrgStore::new(MockTiKvClient::new(cluster.clone(), codec.clone()));
    let budget = TimeoutBudget::empty();
    let org = pg_org(&store, budget).await?;

    let admin = role(org, 21, "alice_admin", RoleScope::OrgAdmin);
    let backup = role(org, 22, "bob_backup", RoleScope::DatabaseScoped);
    store.create_role(&admin, budget).await?;
    store.create_role(&backup, budget).await?;
    let (alice, _) = store.create_user(org, "alice", None, budget).await?;
    let (bob, _) = store.create_user(org, "bob", None, budget).await?;
    store
      .bind_login(org, alice.user_id, EngineKind::Pg, admin.role_id, budget)
      .await?;
    store
      .bind_login(org, bob.user_id, EngineKind::Pg, backup.role_id, budget)
      .await?;

    let disabled_binding = PlatformRoleBinding {
      org_id: org,
      engine: EngineKind::Pg,
      role_id: backup.role_id,
      scope: RoleScope::OrgAdmin,
      enabled: false,
    };
    raw_put(
      &cluster,
      &codec,
      &platform_binding_key(org, EngineKind::Pg, backup.role_id),
      disabled_binding.encode()?,
    );
    assert!(matches!(
      store
        .set_user_disabled(org, alice.user_id, true, budget)
        .await,
      Err(Error::LastAdmin)
    ));

    let enabled_binding = PlatformRoleBinding {
      enabled: true,
      ..disabled_binding
    };
    raw_put(
      &cluster,
      &codec,
      &platform_binding_key(org, EngineKind::Pg, backup.role_id),
      enabled_binding.encode()?,
    );
    assert!(
      store
        .set_user_disabled(org, alice.user_id, true, budget)
        .await?
        .is_some()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn concurrent_role_inheritance_edges_serialize_and_reject_cycle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let gate = Rc::new(PrewriteGate::default());
    let store = TiKvOrgStore::new(GateClient::new(cluster.clone(), codec, Rc::clone(&gate)));
    let budget = TimeoutBudget::empty();
    let org = pg_org(&store, budget).await?;
    for id in 31..=34 {
      store
        .create_role(
          &role(org, id, &format!("role_{id}"), RoleScope::DatabaseScoped),
          budget,
        )
        .await?;
    }
    store
      .grant_role_member(&member(org, 31, 32), budget)
      .await?;
    store
      .grant_role_member(&member(org, 33, 34), budget)
      .await?;

    gate.armed.set(true);
    let (first, second) = hio::join(
      store.grant_role_member(&member(org, 32, 33), budget),
      async {
        gate.entered.notified().await;
        let result = store.grant_role_member(&member(org, 34, 31), budget).await;
        gate.opened.notify_one();
        result
      },
    )
    .await;
    assert!(second.is_ok(), "second grant must commit: {second:?}");
    assert!(
      matches!(
        first,
        Err(Error::InvalidRole {
          reason: "role membership cycle"
        })
      ),
      "first grant must retry and reject the cycle: {first:?}"
    );
    let edges = store.list_role_member_li(org, budget).await?;
    assert_eq!(edges.len(), 3, "the closing edge must never be committed");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn suspended_and_destroying_org_reject_rbac_writes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvOrgStore::new(MockTiKvClient::new(cluster, codec));
    let budget = TimeoutBudget::empty();
    let org = pg_org(&store, budget).await?;

    let first = role(org, 41, "first", RoleScope::DatabaseScoped);
    let second = role(org, 42, "second", RoleScope::DatabaseScoped);
    store.create_role(&first, budget).await?;
    store.create_role(&second, budget).await?;
    let (user, _) = store.create_user(org, "temp", None, budget).await?;
    let acl = AclRecord {
      org_id: org,
      engine: EngineKind::Pg,
      role_id: first.role_id,
      pattern: "~x".into(),
      flag: 1,
      credential: AuthCredential::ScramSha256(b"acl".to_vec()),
    };
    let doc = AclDoc {
      org_id: org,
      engine: EngineKind::Pg,
      kind: AclDocKind::Role,
      name: "doc".into(),
      verifier_li: Vec::new(),
      selector_li: Vec::new(),
      rbac_role_li: Vec::new(),
      rule_raw: Vec::new(),
      commit_ts: Default::default(),
    };

    store.set_org_suspended(2, 42, true, budget).await?;
    assert!(matches!(
      store
        .create_role(&role(org, 43, "third", RoleScope::DatabaseScoped), budget)
        .await,
      Err(Error::OrgSuspended)
    ));
    assert!(matches!(
      store.alter_role(&first, budget).await,
      Err(Error::OrgSuspended)
    ));
    assert!(matches!(
      store
        .drop_role(org, EngineKind::Pg, first.role_id, budget)
        .await,
      Err(Error::OrgSuspended)
    ));
    assert!(matches!(
      store.grant_role_member(&member(org, 41, 42), budget).await,
      Err(Error::OrgSuspended)
    ));
    assert!(matches!(
      store
        .revoke_role_member(
          org,
          EngineKind::Pg,
          RoleId::new(41),
          RoleId::new(42),
          budget
        )
        .await,
      Err(Error::OrgSuspended)
    ));
    assert!(matches!(
      store.upsert_acl(&acl, budget).await,
      Err(Error::OrgSuspended)
    ));
    assert!(matches!(
      store
        .delete_acl(org, EngineKind::Pg, first.role_id, "~x", budget)
        .await,
      Err(Error::OrgSuspended)
    ));
    assert!(matches!(
      store.upsert_acl_doc(&doc, budget).await,
      Err(Error::OrgSuspended)
    ));
    assert!(matches!(
      store
        .delete_acl_doc(org, EngineKind::Pg, AclDocKind::Role, "doc", budget)
        .await,
      Err(Error::OrgSuspended)
    ));
    assert!(matches!(
      store.delete_user(org, user.user_id, budget).await,
      Err(Error::OrgSuspended)
    ));

    store.set_org_suspended(2, 42, false, budget).await?;
    store.begin_org_destroy(org, budget).await?;
    assert!(matches!(
      store
        .create_role(&role(org, 44, "fourth", RoleScope::DatabaseScoped), budget)
        .await,
      Err(Error::OrgDestroyPending { .. })
    ));
    assert!(matches!(
      store.upsert_acl(&acl, budget).await,
      Err(Error::OrgDestroyPending { .. })
    ));
    assert!(matches!(
      store.grant_role_member(&member(org, 41, 42), budget).await,
      Err(Error::OrgDestroyPending { .. })
    ));
    assert!(matches!(
      store.delete_user(org, user.user_id, budget).await,
      Err(Error::OrgDestroyPending { .. })
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn grant_role_member_stores_encoded_flag_on_reverse_edge() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvOrgStore::new(MockTiKvClient::new(cluster.clone(), codec.clone()));
    let budget = TimeoutBudget::empty();
    let org = pg_org(&store, budget).await?;
    store
      .create_role(&role(org, 51, "granted", RoleScope::DatabaseScoped), budget)
      .await?;
    store
      .create_role(
        &role(org, 52, "receiver", RoleScope::DatabaseScoped),
        budget,
      )
      .await?;
    let mut edge = member(org, 51, 52);
    edge.admin_option = true;
    edge.inherit_option = false;
    edge.set_option = true;
    store.grant_role_member(&edge, budget).await?;
    let reverse = org_role_member_rev_key(org, EngineKind::Pg, edge.member_id, edge.role_id);
    let raw = cluster
      .get_value(&codec.pack_key(&reverse), u64::MAX)
      .expect("reverse membership row");
    assert_eq!(raw, edge.encode_flag());
    assert_eq!(raw.len(), 3);
    assert_eq!(store.list_role_member_li(org, budget).await?, vec![edge]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
