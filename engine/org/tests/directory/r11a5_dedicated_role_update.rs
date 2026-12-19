//! Dedicated database login field immutability and retirement consistency.

use std::{error, rc::Rc};

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, OrgId, RoleScope, TimeoutBudget, UserId,
};
use anydb_kv::KvClient;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{
  DbCleanupBatch, DbEngine, DbInstall, DbRequest, DbResourceState, DbResourceVisibility,
  DbRetireSpi, DbRetireTarget, EnabledEngineSet, Error, InstallFuture, Result as OrgResult,
  TiKvOrgStore, register_db_retire_handler, unregister_db_retire_hook,
};
use hio::MockRuntime;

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

async fn bind_only_pg<B: KvClient + Clone + 'static>(
  store: &TiKvOrgStore<B>,
  source: u64,
  binding: u64,
  budget: TimeoutBudget,
) -> TestResult<OrgId> {
  let org = store.ensure_bound_org(source, binding, budget).await?;
  let mut meta = store.get_org(org, budget).await?.ok_or("bound org")?;
  meta.enabled_engine_set = EnabledEngineSet::NONE;
  meta.enabled_engine_set.insert(EngineKind::Pg);
  store.upsert_org(&meta, budget).await?;
  Ok(org)
}

#[test]
fn dedicated_role_rejects_binding_scope_and_user_rewrites() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = TiKvOrgStore::new(MockTiKvClient::new(cluster, codec));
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
    let base = store
      .get_role(org, EngineKind::Pg, receipt.resource.role_id, budget)
      .await?
      .ok_or("dedicated role")?;
    assert_eq!(base.allowed_db_id, Some(receipt.resource.db_id));
    assert_eq!(base.scope, RoleScope::DatabaseScoped);

    let mut cleared = base.clone();
    cleared.allowed_db_id = None;
    assert!(matches!(
      store.alter_role(&cleared, budget).await,
      Err(Error::InvalidRole {
        reason: "dedicated role database binding is immutable"
      })
    ));

    let mut moved = base.clone();
    moved.allowed_db_id = Some(DatabaseId::new(
      receipt.resource.db_id.get().saturating_add(1),
    ));
    assert!(matches!(
      store.alter_role(&moved, budget).await,
      Err(Error::InvalidRole {
        reason: "dedicated role database binding is immutable"
      })
    ));

    let mut promoted = base.clone();
    promoted.scope = RoleScope::OrgAdmin;
    assert!(matches!(
      store.alter_role(&promoted, budget).await,
      Err(Error::InvalidRole {
        reason: "dedicated role scope is immutable"
      })
    ));

    let mut rebound = base.clone();
    rebound.user_id = Some(UserId::new(999));
    assert!(matches!(
      store.alter_role(&rebound, budget).await,
      Err(Error::RoleNotAuthorized)
    ));

    let current = store
      .get_role(org, EngineKind::Pg, receipt.resource.role_id, budget)
      .await?
      .ok_or("dedicated role")?;
    assert_eq!(current, base);

    // Rotating the verifier, changing the connection limit and toggling login
    // remain legal and must not poison listing or retirement.
    let mut rotated = base.clone();
    rotated.set_scram_verifier(Some(b"new-verifier".to_vec()));
    rotated.conn_limit = 4;
    store.alter_role(&rotated, budget).await?;
    let mut disabled = rotated.clone();
    disabled.can_login = false;
    store.alter_role(&disabled, budget).await?;
    let page = store
      .list_db_resource_li(org, None, 10, DbResourceVisibility::All, budget)
      .await?;
    assert_eq!(page.entry_li.len(), 1);
    assert_eq!(page.entry_li[0].state, DbResourceState::Unavailable);
    store.alter_role(&rotated, budget).await?;
    let page = store
      .list_db_resource_li(org, None, 10, DbResourceVisibility::Published, budget)
      .await?;
    assert_eq!(page.entry_li.len(), 1);
    assert_eq!(page.entry_li[0].state, DbResourceState::Published);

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
    assert!(store.pending_db_retire_li(budget).await?.is_empty());
    assert!(
      store
        .list_db_resource_li(org, None, 10, DbResourceVisibility::All, budget)
        .await?
        .entry_li
        .is_empty()
    );
    assert!(
      store
        .get_role(org, EngineKind::Pg, receipt.resource.role_id, budget)
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
