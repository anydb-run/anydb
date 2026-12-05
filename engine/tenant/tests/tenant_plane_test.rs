//! Per-core login resolution, connection leases and CDC invalidation.

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, Error as BaseError, RoleId, RoleScope, TenantId,
  TimeoutCeiling,
};
use anydb_engine_spi::{ConnLease, EngineAuthSpi, EngineLoginReq};
use anydb_tenant::{
  EnabledEngineSet, EngineAllocation, Error, PlatformRoleBinding, TenantInvalidation, TenantMeta,
  TenantPlane, TenantRole, TenantSnapshot,
};
use hio::MockRuntime;

type TestResult = Result<(), BaseError>;

fn role_credential(engine: EngineKind) -> AuthCredential {
  let mut raw = b"stored-key".to_vec();
  raw.push(engine as u8);
  AuthCredential::ScramSha256(raw)
}

fn snapshot(
  enabled_engines: EnabledEngineSet,
  require_tls: bool,
  max_conn: u32,
  allocation_cap: u32,
  role_conn_limit: i32,
) -> TenantSnapshot {
  let tenant_id = TenantId::new(7);
  TenantSnapshot {
    meta: TenantMeta {
      tenant_id,
      name: "acme".into(),
      timeout_ceiling: TimeoutCeiling::strict_multi_tenant(),
      max_conn,
      require_tls,
      enabled_engines,
    },
    allocation_li: EngineKind::ALL
      .into_iter()
      .map(|engine| EngineAllocation::new(tenant_id, engine, engine as u32 + 1, allocation_cap))
      .collect(),
    role_li: EngineKind::ALL
      .into_iter()
      .map(|engine| TenantRole {
        tenant_id,
        role_id: RoleId::new(11),
        engine,
        name: "app".into(),
        credential: role_credential(engine),
        scope: RoleScope::DatabaseScoped,
        can_login: true,
        bypass_rls: false,
        can_replicate: false,
        conn_limit: role_conn_limit,
        timeout_ceiling: TimeoutCeiling::default(),
      })
      .collect(),
    acl_li: Vec::new(),
    binding_li: Vec::new(),
  }
}

fn req<'a>(
  engine: EngineKind,
  role_name: &'a str,
  database_name: &'a str,
  is_tls: bool,
) -> EngineLoginReq<'a> {
  EngineLoginReq {
    engine,
    role_name,
    database_name,
    tenant_hint: None,
    sni_host: None,
    is_tls,
    default_tenant: None,
  }
}

#[test]
fn login_resolves_tenant_database_and_role_from_one_snapshot() -> TestResult {
  let mut plane = TenantPlane::new(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  let request = req(EngineKind::Pg, "app@acme", "9", false);

  let lookup = plane.resolve_login(&request)?;
  assert_eq!(lookup.tenant_id, TenantId::new(7));
  assert_eq!(lookup.identity.engine, EngineKind::Pg);
  assert_eq!(lookup.identity.tenant_name.as_str(), "acme");
  assert_eq!(lookup.identity.db_id, DatabaseId::new(9));
  assert_eq!(lookup.identity.role_id, RoleId::new(11));
  assert_eq!(lookup.identity.role_name.as_str(), "app");
  assert_eq!(lookup.credential, role_credential(EngineKind::Pg));
  assert!(!format!("{lookup:?}").contains("stored-key"));
  assert_eq!(plane.cached_tenant_cnt(), 1);
  assert_eq!(plane.cached_login_cnt(), 1);

  // A second login is served from the login cache.
  let again = plane.resolve_login(&request)?;
  assert_eq!(again, lookup);
  assert_eq!(plane.cached_login_cnt(), 1);

  // The database participates in the cache key, so another database cannot
  // receive the first identity.
  let other_db = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "10", false))?;
  assert_eq!(other_db.identity.db_id, DatabaseId::new(10));
  assert_eq!(other_db.identity.db_name.as_str(), "10");
  assert_eq!(plane.cached_login_cnt(), 2);
  Ok(())
}

#[test]
fn platform_binding_widens_the_tenant_role_scope() -> TestResult {
  let mut snapshot = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  snapshot.binding_li.push(PlatformRoleBinding {
    tenant_id: TenantId::new(7),
    role_id: RoleId::new(11),
    scope: RoleScope::ClusterSuperuser,
    enabled: true,
  });
  let mut plane = TenantPlane::new(4)?;
  plane.install_snapshot(snapshot);
  let lookup = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1", false))?;
  assert_eq!(lookup.identity.scope, RoleScope::ClusterSuperuser);
  assert!(lookup.identity.is_superuser);
  Ok(())
}

#[test]
fn platform_binding_never_narrows_the_tenant_role_scope() -> TestResult {
  let mut snapshot = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  snapshot.role_li[0].scope = RoleScope::TenantAdmin;
  snapshot.binding_li.push(PlatformRoleBinding {
    tenant_id: TenantId::new(7),
    role_id: RoleId::new(11),
    scope: RoleScope::DatabaseScoped,
    enabled: true,
  });
  let mut plane = TenantPlane::new(4)?;
  plane.install_snapshot(snapshot);
  let lookup = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1", false))?;
  assert_eq!(lookup.identity.scope, RoleScope::TenantAdmin);
  Ok(())
}

#[test]
fn every_enabled_engine_uses_its_own_credential_row() -> TestResult {
  let mut plane = TenantPlane::new(4)?;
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
  let mut plane = TenantPlane::new(4)?;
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
  // A cached TLS login must not admit a later cleartext attempt.
  assert!(matches!(
    plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1", false)),
    Err(Error::TlsRequired { .. })
  ));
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
  let mut plane = TenantPlane::new(4)?;
  let mut snapshot = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  snapshot.role_li[0].can_login = false;
  plane.install_snapshot(snapshot);

  assert!(matches!(
    plane.resolve_login(&req(EngineKind::Pg, "app@other", "1", false)),
    Err(Error::UnknownTenant)
  ));
  assert!(matches!(
    plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1", false)),
    Err(Error::RoleNotAuthorized)
  ));
  Ok(())
}

#[test]
fn connection_cap_takes_the_smallest_tenant_allocation_and_role_layer() -> TestResult {
  let mut plane = TenantPlane::new(4)?;
  // tenant 3, allocation 2, role unlimited -> cap 2.
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 3, 2, -1));
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  let first = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id)?;
  let second = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id),
    Err(Error::ConnLimitExceeded {
      cap: 2,
      used: 2,
      ..
    })
  ));

  plane.release_conn(second)?;
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id)
      .is_ok()
  );
  plane.release_conn(first)?;
  Ok(())
}

#[test]
fn role_connection_limit_tightens_an_unlimited_tenant() -> TestResult {
  let mut plane = TenantPlane::new(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, 1));
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  let lease = plane.acquire_conn(EngineKind::MariaDb, tenant_id, db_id, role_id)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::MariaDb, tenant_id, db_id, role_id),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));
  plane.release_conn(lease)?;
  assert!(
    plane
      .acquire_conn(EngineKind::MariaDb, tenant_id, db_id, role_id)
      .is_ok()
  );
  Ok(())
}

#[test]
fn zero_role_connection_limit_forbids_every_connection() -> TestResult {
  let mut plane = TenantPlane::new(4)?;
  let snap = snapshot(EnabledEngineSet::ALL, false, 0, 0, 0);
  assert_eq!(snap.conn_cap(EngineKind::Pg, None), None);
  assert_eq!(snap.conn_cap(EngineKind::Pg, snap.role_li.first()), Some(0));
  plane.install_snapshot(snap);
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id),
    Err(Error::ConnLimitExceeded { cap: 0, .. })
  ));
  Ok(())
}

#[test]
fn double_release_is_reported_as_underflow() -> TestResult {
  let mut plane = TenantPlane::new(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);
  let lease = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id)?;
  plane.release_conn(lease)?;
  let stale = ConnLease::new(EngineKind::Pg, tenant_id, db_id, role_id, 1, 0);
  assert!(matches!(
    plane.release_conn(stale),
    Err(Error::LeaseUnderflow)
  ));
  Ok(())
}

#[test]
fn role_cap_is_accounted_per_role() -> TestResult {
  let mut snapshot = snapshot(EnabledEngineSet::ALL, false, 0, 0, 1);
  let mut second = snapshot.role_li[0].clone();
  second.role_id = RoleId::new(12);
  snapshot.role_li.push(second);
  let mut plane = TenantPlane::new(4)?;
  plane.install_snapshot(snapshot);
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);

  let first = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, RoleId::new(11))?;
  let other = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, RoleId::new(12))?;
  // Each role owns an independent cap.
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, tenant_id, db_id, RoleId::new(11))
      .is_err()
  );
  plane.release_conn(other)?;
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, tenant_id, db_id, RoleId::new(11))
      .is_err()
  );
  plane.release_conn(first)?;
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, tenant_id, db_id, RoleId::new(11))
      .is_ok()
  );
  Ok(())
}

#[test]
fn tenant_cap_is_shared_across_role() -> TestResult {
  let mut snapshot = snapshot(EnabledEngineSet::ALL, false, 1, 0, -1);
  let mut second = snapshot.role_li[0].clone();
  second.role_id = RoleId::new(12);
  snapshot.role_li.push(second);
  let mut plane = TenantPlane::new(4)?;
  plane.install_snapshot(snapshot);
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);

  let first = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, RoleId::new(11))?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, RoleId::new(12)),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));
  plane.release_conn(first)?;
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, tenant_id, db_id, RoleId::new(12))
      .is_ok()
  );
  Ok(())
}

#[test]
fn a_renamed_tenant_drops_the_old_routing_name() -> TestResult {
  let mut plane = TenantPlane::new(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  assert!(
    plane
      .resolve_login(&req(EngineKind::Pg, "app@acme", "1", false))
      .is_ok()
  );

  let mut renamed = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  renamed.meta.name = "beta".into();
  plane.install_snapshot(renamed);
  assert!(matches!(
    plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1", false)),
    Err(Error::UnknownTenant)
  ));
  assert!(
    plane
      .resolve_login(&req(EngineKind::Pg, "app@beta", "1", false))
      .is_ok()
  );
  Ok(())
}

#[test]
fn invalidation_evicts_the_snapshot_and_every_cached_login() -> TestResult {
  let mut plane = TenantPlane::new(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  let request = req(EngineKind::Pg, "app@acme", "1", false);
  assert!(plane.resolve_login(&request).is_ok());
  assert_eq!(plane.cached_login_cnt(), 1);

  plane.apply_invalidation(TenantInvalidation {
    tenant_id: TenantId::new(7),
  });
  assert_eq!(plane.cached_tenant_cnt(), 0);
  assert_eq!(plane.cached_login_cnt(), 0);
  assert!(matches!(
    plane.resolve_login(&request),
    Err(Error::UnknownTenant)
  ));

  // The next `<prefix>_sys` reload restores O(1) login.
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  assert!(plane.resolve_login(&request).is_ok());
  Ok(())
}

#[test]
fn engine_auth_spi_drives_the_async_contract() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut plane = TenantPlane::new(4)?;
    plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 4, 4, -1));
    let request = req(EngineKind::Pg, "app@acme", "5", false);
    let lookup = plane.resolve_auth(&request).await?;
    assert_eq!(lookup.identity.role_name.as_str(), "app");

    let lease = plane
      .acquire_conn_lease(
        EngineKind::Pg,
        TenantId::new(7),
        DatabaseId::new(5),
        RoleId::new(11),
      )
      .await?;
    assert_eq!(lease.tenant_id(), TenantId::new(7));
    plane.release_conn_lease(lease).await?;
    Ok::<(), BaseError>(())
  })?;
  Ok(())
}
