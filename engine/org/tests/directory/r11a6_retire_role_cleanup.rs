//! Database retirement removes every associated row of its dedicated role.

use core::cell::{Cell, RefCell};
use std::{error, rc::Rc, time::Instant};

use anydb_base::{
  AdaptiveWindow, AuthCredential, EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget,
  TimeoutCeiling,
};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  MutOp, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{
  AclRecord, DbCleanupBatch, DbEngine, DbInstall, DbRequest, DbRetireSpi, DbRetireTarget,
  EnabledEngineSet, InstallFuture, OrgLoader, OrgRole, PlatformRoleBinding, Result as OrgResult,
  RoleMember, TiKvOrgStore, db_resource_key, platform_binding_key, register_db_retire_handler,
  unregister_db_retire_hook,
};
use hio::MockRuntime;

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
struct FaultState {
  fail_resource_delete: Cell<bool>,
  resource_key: RefCell<Vec<u8>>,
}

#[derive(Clone)]
struct FaultClient {
  inner: MockTiKvClient,
  state: Rc<FaultState>,
}

impl FaultClient {
  fn new(cluster: MockCluster, codec: KeyspaceCodec, state: Rc<FaultState>) -> Self {
    Self {
      inner: MockTiKvClient::new(cluster, codec),
      state,
    }
  }
}

impl KvIdentity for FaultClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for FaultClient {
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

impl KvTxnRpc for FaultClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    if self.state.fail_resource_delete.get() {
      let resource_key = self.state.resource_key.borrow();
      let deletes_resource = req
        .mutation_li
        .iter()
        .any(|entry| entry.op == MutOp::Delete && entry.key == *resource_key);
      if deletes_resource {
        self.state.fail_resource_delete.set(false);
        return Err(KvError::DataNotReady);
      }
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

fn role(org: OrgId, role_id: u64, name: &str) -> OrgRole {
  let mut base = login_snapshot().role_li[0].clone();
  base.org_id = org;
  base.role_id = RoleId::new(role_id);
  base.user_id = None;
  base.engine = EngineKind::Pg;
  base.name = name.into();
  base.scope = RoleScope::DatabaseScoped;
  base.allowed_db_id = None;
  base.valid_until_us = None;
  base.conn_limit = -1;
  base.timeout_ceiling = TimeoutCeiling::default();
  base
}

fn member(org: OrgId, granted: RoleId, receiver: RoleId) -> RoleMember {
  RoleMember {
    org_id: org,
    engine: EngineKind::Pg,
    role_id: granted,
    member_id: receiver,
    admin_option: false,
    inherit_option: true,
    set_option: true,
  }
}

fn raw_put(cluster: &MockCluster, codec: &KeyspaceCodec, key: &[u8], value: Vec<u8>) {
  let physical = codec.pack_key(key);
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(vec![(physical, Some(value))], start_ts, commit_ts, 0);
}

async fn seed_role_associations<B: KvClient + Clone + 'static>(
  store: &TiKvOrgStore<B>,
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  org: OrgId,
  dedicated: RoleId,
  budget: TimeoutBudget,
) -> TestResult<(RoleId, RoleId)> {
  let first = RoleId::new(9001);
  let second = RoleId::new(9002);
  store
    .create_role(&role(org, first.get(), "peer_first"), budget)
    .await?;
  store
    .create_role(&role(org, second.get(), "peer_second"), budget)
    .await?;
  store
    .grant_role_member(&member(org, dedicated, first), budget)
    .await?;
  store
    .grant_role_member(&member(org, second, dedicated), budget)
    .await?;
  store
    .upsert_acl(
      &AclRecord {
        org_id: org,
        engine: EngineKind::Pg,
        role_id: dedicated,
        pattern: "~retired:*".into(),
        flag: 1,
        credential: AuthCredential::ScramSha256(b"acl".to_vec()),
      },
      budget,
    )
    .await?;
  store
    .upsert_acl(
      &AclRecord {
        org_id: org,
        engine: EngineKind::Pg,
        role_id: first,
        pattern: "~kept:*".into(),
        flag: 1,
        credential: AuthCredential::ScramSha256(b"kept".to_vec()),
      },
      budget,
    )
    .await?;
  let binding = PlatformRoleBinding {
    org_id: org,
    engine: EngineKind::Pg,
    role_id: dedicated,
    scope: RoleScope::DatabaseScoped,
    enabled: true,
  };
  raw_put(
    cluster,
    codec,
    &platform_binding_key(org, EngineKind::Pg, dedicated),
    binding.encode()?,
  );
  Ok((first, second))
}

#[test]
fn retire_deletes_dedicated_role_acl_binding_and_membership_edges() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvOrgStore::new(MockTiKvClient::new(cluster.clone(), codec.clone()));
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let receipt = store
      .create_db(
        DbRequest {
          source: 2,
          binding: 42,
          namespace: 0,
          ticket: 1,
        },
        &PgEngine,
        "shop",
        b"fixture",
        budget,
      )
      .await?;
    let dedicated = receipt.resource.role_id;
    let (first, _) =
      seed_role_associations(&store, &cluster, &codec, org, dedicated, budget).await?;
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

    assert!(
      store
        .get_role(org, EngineKind::Pg, dedicated, budget)
        .await?
        .is_none()
    );
    assert!(
      store
        .load_by_id(org, budget)
        .await?
        .expect("org")
        .acl_li
        .iter()
        .all(|acl| acl.role_id != dedicated)
    );
    let snapshot = store.load_by_id(org, budget).await?.expect("org");
    assert!(snapshot.binding_li.is_empty());
    assert_eq!(snapshot.acl_li.len(), 1);
    assert_eq!(snapshot.acl_li[0].role_id, first);
    assert!(
      snapshot
        .role_li
        .iter()
        .all(|role| role.role_id != dedicated)
    );
    assert!(store.list_role_member_li(org, budget).await?.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn retire_role_cleanup_retries_after_final_commit_failure() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let state = Rc::new(FaultState::default());
    let store = TiKvOrgStore::new(FaultClient::new(
      cluster.clone(),
      codec.clone(),
      Rc::clone(&state),
    ));
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let receipt = store
      .create_db(
        DbRequest {
          source: 2,
          binding: 42,
          namespace: 0,
          ticket: 1,
        },
        &PgEngine,
        "shop",
        b"fixture",
        budget,
      )
      .await?;
    let dedicated = receipt.resource.role_id;
    seed_role_associations(&store, &cluster, &codec, org, dedicated, budget).await?;
    *state.resource_key.borrow_mut() = db_resource_key(org, receipt.resource.db_id);
    register_db_retire_handler(EngineKind::Pg, Rc::new(RetireHandler));
    let _guard = RetireGuard;
    state.fail_resource_delete.set(true);
    assert!(
      store
        .delete_db(
          org,
          receipt.resource.db_id,
          receipt.resource.reservation.token,
          budget,
        )
        .await
        .is_err()
    );
    assert!(
      store
        .get_role(org, EngineKind::Pg, dedicated, budget)
        .await?
        .is_some()
    );
    assert!(!store.list_role_member_li(org, budget).await?.is_empty());
    assert_eq!(store.resume_db_retire(budget).await?, 1);
    assert!(
      store
        .get_role(org, EngineKind::Pg, dedicated, budget)
        .await?
        .is_none()
    );
    assert!(store.list_role_member_li(org, budget).await?.is_empty());
    assert!(store.pending_db_retire_li(budget).await?.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
