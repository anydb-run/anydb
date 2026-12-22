//! Role retirement, admin invariants, role inheritance and suspended-org guards.

use std::{error, rc::Rc};

use anydb_base::{
  AuthCredential, EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_org::{
  AclDoc, AclDocKind, AclRecord, DbCleanupBatch, DbEngine, DbInstall, DbRequest, DbRetireSpi,
  DbRetireTarget, EnabledEngineSet, EngineAllocation, Error, InstallFuture, OrgLoader, OrgRole,
  OrgStore, PlatformRoleBinding, Result as OrgResult, RoleMember, org_role_member_rev_key,
  platform_binding_key, register_db_retire_handler, unregister_db_retire_hook,
};
use hio::{MockRuntime, join};

use crate::support::{
  fault_client::{FaultState, FaultStore},
  login::login_snapshot,
};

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

async fn raw_put(kv: &ScopedMemKvStore, key: &[u8], value: Vec<u8>) -> TestResult {
  kv.write_batch(
    &[WriteItem {
      key: key.to_vec(),
      op: WriteOp::Put(value),
      cond: WriteCond::None,
    }],
    None,
  )
  .await?;
  Ok(())
}

async fn bind_only_pg<B: KvStore + Clone + 'static>(
  store: &OrgStore<B>,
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

async fn pg_org<B: KvStore + Clone + 'static>(
  store: &OrgStore<B>,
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
    let cluster = MockKvCluster::new();
    let store = OrgStore::new(cluster.scoped_by_name("anydb")?);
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
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let store = OrgStore::new(kv.clone());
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
      &kv,
      &platform_binding_key(org, EngineKind::Pg, victim.role_id),
      binding.encode()?,
    )
    .await?;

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
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let store = OrgStore::new(kv.clone());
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
      &kv,
      &platform_binding_key(org, EngineKind::Pg, backup.role_id),
      disabled_binding.encode()?,
    )
    .await?;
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
      &kv,
      &platform_binding_key(org, EngineKind::Pg, backup.role_id),
      enabled_binding.encode()?,
    )
    .await?;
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
    let cluster = MockKvCluster::new();
    let gate = FaultState::new();
    let store = OrgStore::new(FaultStore::new(&cluster, "anydb", gate.clone())?);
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

    gate.arm_commit_gate();
    let (first, second) = join(
      store.grant_role_member(&member(org, 32, 33), budget),
      async {
        gate.wait_commit_gate().await;
        let result = store.grant_role_member(&member(org, 34, 31), budget).await;
        gate.open_commit_gate();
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
    let cluster = MockKvCluster::new();
    let store = OrgStore::new(cluster.scoped_by_name("anydb")?);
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
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let store = OrgStore::new(kv.clone());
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
    let raw = kv
      .get(&reverse, None, None)
      .await?
      .expect("reverse membership row");
    assert_eq!(raw, edge.encode_flag());
    assert_eq!(raw.len(), 3);
    assert_eq!(store.list_role_member_li(org, budget).await?, vec![edge]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
