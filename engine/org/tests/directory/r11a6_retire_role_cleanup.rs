//! Database retirement removes every associated row of its dedicated role.

use std::{error, rc::Rc};

use anydb_base::{
  AuthCredential, EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_org::{
  AclRecord, DbCleanupBatch, DbEngine, DbInstall, DbRequest, DbRetireSpi, DbRetireTarget,
  EnabledEngineSet, InstallFuture, OrgLoader, OrgRole, OrgStore, PlatformRoleBinding,
  Result as OrgResult, RoleMember, db_resource_key, platform_binding_key, register_db_retire_handler,
  unregister_db_retire_hook,
};
use hio::MockRuntime;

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

async fn seed_role_associations<B: KvStore + Clone + 'static>(
  store: &OrgStore<B>,
  kv: &ScopedMemKvStore,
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
    kv,
    &platform_binding_key(org, EngineKind::Pg, dedicated),
    binding.encode()?,
  )
  .await?;
  Ok((first, second))
}

#[test]
fn retire_deletes_dedicated_role_acl_binding_and_membership_edges() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let store = OrgStore::new(kv.clone());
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
    let (first, _) = seed_role_associations(&store, &kv, org, dedicated, budget).await?;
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
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let state = FaultState::new();
    let store = OrgStore::new(FaultStore::new(&cluster, "anydb", state.clone())?);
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
    seed_role_associations(&store, &kv, org, dedicated, budget).await?;
    state.fail_on_delete_key(Some(db_resource_key(org, receipt.resource.db_id)));
    register_db_retire_handler(EngineKind::Pg, Rc::new(RetireHandler));
    let _guard = RetireGuard;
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
