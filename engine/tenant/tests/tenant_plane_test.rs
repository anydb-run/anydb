//! Per-core login resolution, reload coalescing and CDC invalidation.

pub mod support;
use core::cell::Cell;
use std::rc::Rc;

use anydb_base::{
  DatabaseId, EngineKind, Error as BaseError, RoleId, RoleScope, TenantId, TimeoutBudget,
  TimeoutCeiling,
};
use anydb_engine_spi::EngineAuthSpi;
use anydb_tenant::{
  AuthLookup, EnabledEngineSet, Error, PlatformRoleBinding, TenantLoader, TenantSnapshot,
};
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::*;

type TestResult = Result<(), BaseError>;

#[test]
fn login_resolves_tenant_database_and_role_from_one_snapshot() -> TestResult {
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  let request = req(EngineKind::Pg, "app@acme", "9", false);

  let lookup = plane.resolve_login(&request)?;
  assert_eq!(lookup.identity.tenant_id, TenantId::new(7));
  assert_eq!(lookup.identity.engine, EngineKind::Pg);
  assert_eq!(lookup.identity.tenant_name.as_str(), "acme");
  // SQL database names are not numeric indices.
  assert_eq!(lookup.identity.db_id, DatabaseId::new(0));
  assert_eq!(lookup.identity.db_name.as_str(), "9");
  assert_eq!(lookup.identity.role_id, RoleId::new(11));
  assert_eq!(lookup.identity.role_name.as_str(), "app");
  assert_eq!(lookup.credential, role_credential(EngineKind::Pg));
  assert_eq!(lookup.scram_verifier(), lookup.credential.scram_bytes());
  assert!(!lookup.bypass_rls);
  assert_eq!(lookup.role_conn_limit, -1);
  assert_eq!(lookup.role_cap(), None);
  assert!(!format!("{lookup:?}").contains("stored-key"));
  assert_eq!(plane.cached_tenant_cnt(), 1);

  // A second login is served from the same resident snapshot.
  let again = plane.resolve_login(&request)?;
  assert_eq!(again, lookup);

  // Another database keeps its own resolved identity.
  let other_db = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "10", false))?;
  assert_eq!(other_db.identity.db_name.as_str(), "10");
  Ok(())
}

#[test]
fn valkey_database_index_is_parsed_and_rejects_garbage() -> TestResult {
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  let lookup = plane.resolve_login(&req(EngineKind::Valkey, "app@acme", "42", false))?;
  assert_eq!(lookup.identity.db_id, DatabaseId::new(42));
  assert!(matches!(
    plane.resolve_login(&req(EngineKind::Valkey, "app@acme", "not-a-db", false)),
    Err(Error::InvalidDatabaseId)
  ));
  Ok(())
}

#[test]
fn platform_binding_widens_only_the_bound_engine() -> TestResult {
  let mut snapshot = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  snapshot.binding_li.push(PlatformRoleBinding {
    tenant_id: TenantId::new(7),
    engine: EngineKind::Pg,
    role_id: RoleId::new(11),
    scope: RoleScope::ClusterSuperuser,
    enabled: true,
  });
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot);

  let pg = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1", false))?;
  assert_eq!(pg.identity.scope, RoleScope::ClusterSuperuser);
  assert!(pg.identity.is_superuser);

  // The same numeric role id on another engine must not inherit the binding.
  let maria = plane.resolve_login(&req(EngineKind::MariaDb, "app@acme", "1", false))?;
  assert_eq!(maria.identity.scope, RoleScope::DatabaseScoped);
  assert!(!maria.identity.is_superuser);
  Ok(())
}

#[test]
fn platform_binding_never_narrows_the_tenant_role_scope() -> TestResult {
  let mut snapshot = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  snapshot.role_li[0].scope = RoleScope::TenantAdmin;
  snapshot.binding_li.push(PlatformRoleBinding {
    tenant_id: TenantId::new(7),
    engine: EngineKind::Pg,
    role_id: RoleId::new(11),
    scope: RoleScope::DatabaseScoped,
    enabled: true,
  });
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot);
  let lookup = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1", false))?;
  assert_eq!(lookup.identity.scope, RoleScope::TenantAdmin);
  Ok(())
}

#[test]
fn every_enabled_engine_uses_its_own_credential_row() -> TestResult {
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  for engine in EngineKind::ALL {
    let lookup = plane.resolve_login(&req(engine, "app@acme", "1", false))?;
    assert_eq!(lookup.identity.engine, engine);
    assert_eq!(lookup.credential, role_credential(engine));
  }
  Ok(())
}

#[test]
fn tls_requirement_and_engine_enablement_are_enforced() -> TestResult {
  let plane = local_plane(4)?;
  let mut only_pg = EnabledEngineSet::NONE;
  only_pg.insert(EngineKind::Pg);
  plane.install_snapshot(snapshot(only_pg, true, 0, 0, -1));

  assert!(matches!(
    plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1", false)),
    Err(Error::TlsRequired { .. })
  ));
  assert!(
    plane
      .resolve_login(&req(EngineKind::Pg, "app@acme", "1", true))
      .is_ok()
  );
  assert!(matches!(
    plane.resolve_login(&req(EngineKind::Valkey, "app@acme", "1", true)),
    Err(Error::EngineDisabled {
      engine: EngineKind::Valkey,
      ..
    })
  ));
  Ok(())
}

#[test]
fn unknown_tenant_and_non_login_role_are_auth_failure() -> TestResult {
  let plane = local_plane(4)?;
  let mut snapshot = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  snapshot.role_li[0].can_login = false;
  plane.install_snapshot(snapshot);

  // A local miss is a reload hint, not an authentication failure.
  assert!(matches!(
    plane.resolve_login(&req(EngineKind::Pg, "app@other", "1", false)),
    Err(Error::TenantNotResident)
  ));
  assert!(matches!(
    plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1", false)),
    Err(Error::RoleNotAuthorized)
  ));
  Ok(())
}

#[test]
fn engine_auth_spi_drives_the_async_contract() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plane = local_plane(4)?;
    plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 4, 4, -1));
    let request = req(EngineKind::Pg, "app@acme", "5", false);
    let abort = AbortSource::new();
    let token = abort.token();
    let lookup = plane
      .resolve_auth(&request, TimeoutBudget::empty(), &token)
      .await?;
    assert_eq!(lookup.identity.role_name.as_str(), "app");

    let lease = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    assert_eq!(lease.tenant_id(), TenantId::new(7));
    plane.release_conn_lease(lease).await?;

    // Without a storage loader a cold name is a confirmed absence.
    assert!(matches!(
      plane
        .resolve_auth(
          &req(EngineKind::Pg, "app@missing", "5", false),
          TimeoutBudget::empty(),
          &token,
        )
        .await,
      Err(BaseError::Auth)
    ));
    Ok::<(), BaseError>(())
  })?;
  Ok(())
}

struct StaticLoader {
  snapshot: TenantSnapshot,
}

impl TenantLoader for StaticLoader {
  async fn load_by_name(
    &self,
    _name: &str,
    _budget: TimeoutBudget,
  ) -> Result<Option<TenantSnapshot>, Error> {
    Ok(Some(self.snapshot.clone()))
  }

  async fn load_by_id(
    &self,
    _tenant_id: TenantId,
    _budget: TimeoutBudget,
  ) -> Result<Option<TenantSnapshot>, Error> {
    Ok(Some(self.snapshot.clone()))
  }
}

#[test]
fn a_cold_login_reloads_through_the_loader_instead_of_failing_auth() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plane = plane_with_loader(
      4,
      StaticLoader {
        snapshot: snapshot(EnabledEngineSet::ALL, false, 0, 0, -1),
      },
    )?;
    let request = req(EngineKind::Pg, "app@acme", "1", false);
    let abort = AbortSource::new();
    let token = abort.token();
    let lookup = plane
      .resolve_auth(&request, TimeoutBudget::empty(), &token)
      .await?;
    assert_eq!(lookup.identity.tenant_id, TenantId::new(7));
    assert_eq!(plane.cached_tenant_cnt(), 1);

    // A cold connection lease reloads the same tenant by id.
    plane.clear();
    let lease = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    plane.release_conn_lease(lease).await?;
    Ok::<(), BaseError>(())
  })?;
  Ok(())
}

struct CountingLoader {
  snapshot: TenantSnapshot,
  call_cnt: Rc<Cell<u32>>,
}

impl TenantLoader for CountingLoader {
  async fn load_by_name(
    &self,
    _name: &str,
    _budget: TimeoutBudget,
  ) -> Result<Option<TenantSnapshot>, Error> {
    self.call_cnt.set(self.call_cnt.get() + 1);
    hio::yield_now().await;
    Ok(Some(self.snapshot.clone()))
  }

  async fn load_by_id(
    &self,
    _tenant_id: TenantId,
    _budget: TimeoutBudget,
  ) -> Result<Option<TenantSnapshot>, Error> {
    self.call_cnt.set(self.call_cnt.get() + 1);
    hio::yield_now().await;
    Ok(Some(self.snapshot.clone()))
  }
}

#[test]
fn concurrent_cold_login_shares_one_flight() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let call_cnt = Rc::new(Cell::new(0));
    let plane = plane_with_loader(
      4,
      CountingLoader {
        snapshot: snapshot(EnabledEngineSet::ALL, false, 0, 0, -1),
        call_cnt: Rc::clone(&call_cnt),
      },
    )?;
    let request = req(EngineKind::Pg, "app@acme", "1", false);
    let abort = AbortSource::new();
    let token = abort.token();
    let (first, second) = hio::join(
      plane.resolve_auth(&request, TimeoutBudget::empty(), &token),
      plane.resolve_auth(&request, TimeoutBudget::empty(), &token),
    )
    .await;
    assert_eq!(first?.identity.tenant_id, TenantId::new(7));
    assert_eq!(second?.identity.tenant_id, TenantId::new(7));
    assert_eq!(call_cnt.get(), 1);
    assert_eq!(plane.cached_tenant_cnt(), 1);
    Ok::<(), BaseError>(())
  })?;
  Ok(())
}

#[test]
fn auth_lookup_is_complete_and_never_leaks_the_verifier() -> TestResult {
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 8, 4, 3));
  let lookup: AuthLookup = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1", false))?;
  assert_eq!(lookup.tenant_cap, 8);
  assert_eq!(lookup.engine_cap, 4);
  assert_eq!(lookup.db_cap, 0);
  assert_eq!(lookup.role_cap(), Some(3));
  assert!(lookup.scram_verifier().is_some());
  let moved = lookup
    .clone()
    .with_database(DatabaseId::new(2), TimeoutCeiling::default(), 5);
  assert_eq!(moved.db_cap, 5);
  assert_eq!(moved.identity.db_id, DatabaseId::new(2));
  assert!(!format!("{moved:?}").contains("stored-key"));
  Ok(())
}
