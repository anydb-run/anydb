//! Per-core login resolution, connection leases and CDC invalidation.

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, Error as BaseError, RoleId, RoleScope, TenantId,
  TimeoutBudget, TimeoutCeiling, Tso,
};
use anydb_engine_spi::{ConnLease, EngineAuthSpi, EngineLoginReq};
use anydb_tenant::{
  ConnLeaseSlice, EnabledEngineSet, EngineAllocation, Error, PlatformRoleBinding,
  TenantInvalidation, TenantLoader, TenantMeta, TenantPlane, TenantRole, TenantSnapshot,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), BaseError>;

fn role_credential(engine: EngineKind) -> AuthCredential {
  let mut raw = b"stored-key".to_vec();
  raw.push(engine as u8);
  AuthCredential::ScramSha256(raw)
}

fn snapshot(
  enabled_engine_set: EnabledEngineSet,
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
      enabled_engine_set,
    },
    commit_ts: Tso::new(100),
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
  let mut plane = TenantPlane::local(4)?;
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
  let mut plane = TenantPlane::local(4)?;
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
  let mut plane = TenantPlane::local(4)?;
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
  let mut plane = TenantPlane::local(4)?;
  plane.install_snapshot(snapshot);
  let lookup = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1", false))?;
  assert_eq!(lookup.identity.scope, RoleScope::TenantAdmin);
  Ok(())
}

#[test]
fn every_enabled_engine_uses_its_own_credential_row() -> TestResult {
  let mut plane = TenantPlane::local(4)?;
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
  let mut plane = TenantPlane::local(4)?;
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
  let mut plane = TenantPlane::local(4)?;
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
fn connection_cap_takes_the_smallest_tenant_allocation_and_role_layer() -> TestResult {
  let mut plane = TenantPlane::local(4)?;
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
fn tenant_cap_is_shared_across_every_engine() -> TestResult {
  let mut plane = TenantPlane::local(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 1, 0, -1));
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  let first = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::MariaDb, tenant_id, db_id, role_id),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));
  plane.release_conn(first)?;
  assert!(
    plane
      .acquire_conn(EngineKind::MariaDb, tenant_id, db_id, role_id)
      .is_ok()
  );
  Ok(())
}

#[test]
fn engine_cap_is_counted_per_engine() -> TestResult {
  let mut plane = TenantPlane::local(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 1, -1));
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  let pg = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));
  // Another engine owns an independent allocation counter.
  let maria = plane.acquire_conn(EngineKind::MariaDb, tenant_id, db_id, role_id)?;
  plane.release_conn(maria)?;
  plane.release_conn(pg)?;
  Ok(())
}

#[test]
fn role_connection_limit_tightens_an_unlimited_tenant() -> TestResult {
  let mut plane = TenantPlane::local(4)?;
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
  let mut plane = TenantPlane::local(4)?;
  let snap = snapshot(EnabledEngineSet::ALL, false, 0, 0, 0);
  assert_eq!(snap.conn_cap(EngineKind::Pg, None), None);
  assert_eq!(snap.conn_cap(EngineKind::Pg, snap.role_li.first()), Some(0));
  plane.install_snapshot(snap);
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id),
    Err(Error::ConnLimitExceeded {
      cap: 0,
      used: 0,
      ..
    })
  ));
  Ok(())
}

#[test]
fn disabled_engine_and_revoked_role_cannot_acquire_a_lease() -> TestResult {
  let mut plane = TenantPlane::local(4)?;
  let mut only_pg = EnabledEngineSet::NONE;
  only_pg.insert(EngineKind::Pg);
  plane.install_snapshot(snapshot(only_pg, false, 0, 0, -1));
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  assert!(matches!(
    plane.acquire_conn(EngineKind::Valkey, tenant_id, db_id, role_id),
    Err(Error::EngineDisabled { .. })
  ));

  // The role may be revoked between login and lease acquisition.
  let mut revoked = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  for role in &mut revoked.role_li {
    role.can_login = false;
  }
  plane.install_snapshot(revoked);
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id),
    Err(Error::RoleNotAuthorized)
  ));
  Ok(())
}

#[test]
fn double_release_is_reported_as_underflow() -> TestResult {
  let mut plane = TenantPlane::local(4)?;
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
  let mut plane = TenantPlane::local(4)?;
  plane.install_snapshot(snapshot);
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);

  let first = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, RoleId::new(11))?;
  let other = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, RoleId::new(12))?;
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
fn a_renamed_tenant_drops_the_old_routing_name() -> TestResult {
  let mut plane = TenantPlane::local(4)?;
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
    Err(Error::TenantNotResident)
  ));
  assert!(
    plane
      .resolve_login(&req(EngineKind::Pg, "app@beta", "1", false))
      .is_ok()
  );
  Ok(())
}

#[test]
fn invalidation_evicts_the_snapshot_and_rejects_the_stale_reload() -> TestResult {
  let mut plane = TenantPlane::local(4)?;
  let stale = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  plane.install_snapshot(stale.clone());
  let request = req(EngineKind::Pg, "app@acme", "1", false);
  assert!(plane.resolve_login(&request).is_ok());
  let observed = plane.observed_epoch(TenantId::new(7));

  plane.apply_invalidation(TenantInvalidation {
    tenant_id: TenantId::new(7),
    commit_ts: Tso::new(200),
  });
  assert_eq!(plane.cached_tenant_cnt(), 0);
  assert!(matches!(
    plane.resolve_login(&request),
    Err(Error::TenantNotResident)
  ));
  // A reload that started before the invalidation must not be installed.
  assert!(!plane.install_if_fresh(stale, observed));

  // The next fresh `<prefix>_sys` load restores O(1) login.
  let observed = plane.observed_epoch(TenantId::new(7));
  assert!(plane.install_if_fresh(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1), observed));
  assert!(plane.resolve_login(&request).is_ok());
  Ok(())
}

#[test]
fn engine_auth_spi_drives_the_async_contract() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut plane = TenantPlane::local(4)?;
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

#[test]
fn node_quota_slice_caps_connections_until_it_expires() -> TestResult {
  let mut plane = TenantPlane::local(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);
  plane.install_conn_slice(ConnLeaseSlice {
    tenant_id,
    engine: EngineKind::Pg,
    node_id: 1,
    granted: 1,
    expires_at_ms: u64::MAX,
  });

  let lease = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));
  plane.release_conn(lease)?;
  plane.clear_conn_slice(EngineKind::Pg, tenant_id);

  // An expired slice is ignored, so the allocation cap governs again.
  plane.install_conn_slice(ConnLeaseSlice {
    tenant_id,
    engine: EngineKind::Pg,
    node_id: 1,
    granted: 0,
    expires_at_ms: 1,
  });
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id)
      .is_ok()
  );
  Ok(())
}

/// Loader that serves one preloaded snapshot for every lookup.
struct StaticLoader {
  snapshot: TenantSnapshot,
}

impl TenantLoader for StaticLoader {
  async fn load_by_name(&self, _name: &str) -> Result<Option<TenantSnapshot>, Error> {
    Ok(Some(self.snapshot.clone()))
  }

  async fn load_by_id(&self, _tenant_id: TenantId) -> Result<Option<TenantSnapshot>, Error> {
    Ok(Some(self.snapshot.clone()))
  }
}

#[test]
fn a_cold_login_reloads_through_the_loader_instead_of_failing_auth() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plane = TenantPlane::with_loader(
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
