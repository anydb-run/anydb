//! Cache invalidation, watermarks and the unknown-tenant negative cache.

use anydb_base::{
  AuthCredential, EngineKind, Error as BaseError, RoleId, RoleScope, TenantId, TimeoutCeiling, Tso,
};
use anydb_engine_spi::EngineLoginReq;
use anydb_tenant::{
  EnabledEngineSet, EngineAllocation, Error, TenantCache, TenantInvalidation, TenantMeta,
  TenantPlane, TenantRole, TenantSnapshot,
};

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
  snapshot_at(
    Tso::new(100),
    enabled_engine_set,
    require_tls,
    max_conn,
    allocation_cap,
    role_conn_limit,
  )
}

fn snapshot_at(
  commit_ts: Tso,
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
    commit_ts,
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
        pg_oid: 0,
        allowed_db_id: None,
        can_create_db: false,
        can_create_role: false,
        name: "app".into(),
        credential: role_credential(engine),
        scope: RoleScope::DatabaseScoped,
        can_login: true,
        bypass_rls: false,
        can_replicate: false,
        conn_limit: role_conn_limit,
        valid_until_us: None,
        timeout_ceiling: TimeoutCeiling::default(),
      })
      .collect(),
    acl_li: Vec::new(),
    binding_li: Vec::new(),
  }
}

fn tenant_snapshot(tenant_id: TenantId, name: &str) -> TenantSnapshot {
  let mut snapshot = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  snapshot.meta.tenant_id = tenant_id;
  snapshot.meta.name = name.into();
  for allocation in &mut snapshot.allocation_li {
    allocation.tenant_id = tenant_id;
  }
  for role in &mut snapshot.role_li {
    role.tenant_id = tenant_id;
  }
  snapshot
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
fn a_renamed_tenant_drops_the_old_routing_name() -> TestResult {
  let plane = TenantPlane::local(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  assert!(
    plane
      .resolve_login(&req(EngineKind::Pg, "app@acme", "1", false))
      .is_ok()
  );

  let mut renamed = snapshot_at(Tso::new(200), EnabledEngineSet::ALL, false, 0, 0, -1);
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
  let plane = TenantPlane::local(4)?;
  let stale = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  plane.install_snapshot(stale.clone());
  let request = req(EngineKind::Pg, "app@acme", "1", false);
  assert!(plane.resolve_login(&request).is_ok());
  let observed = plane.observe_tenant(TenantId::new(7));

  plane.apply_invalidation(TenantInvalidation::tenant(TenantId::new(7), Tso::new(200)));
  assert_eq!(plane.cached_tenant_cnt(), 0);
  assert!(matches!(
    plane.resolve_login(&request),
    Err(Error::TenantNotResident)
  ));
  // A reload that started before the invalidation must not be installed.
  assert!(!plane.install_if_fresh(stale, observed));

  // A snapshot below the watermark is stale even with a fresh observation.
  let old = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  assert!(!plane.install_if_fresh(old, plane.observe_tenant(TenantId::new(7))));

  // The next fresh `<prefix>_sys` load restores O(1) login.
  let fresh = snapshot_at(Tso::new(200), EnabledEngineSet::ALL, false, 0, 0, -1);
  let observed = plane.observe_tenant(TenantId::new(7));
  assert!(plane.install_if_fresh(fresh, observed));
  assert!(plane.resolve_login(&request).is_ok());
  Ok(())
}

#[test]
fn name_invalidation_evicts_the_resident_tenant() -> TestResult {
  let plane = TenantPlane::local(4)?;
  plane.install_snapshot(snapshot_at(
    Tso::new(100),
    EnabledEngineSet::ALL,
    false,
    0,
    0,
    -1,
  ));
  let request = req(EngineKind::Pg, "app@acme", "1", false);
  assert!(plane.resolve_login(&request).is_ok());

  plane.apply_invalidation(TenantInvalidation::name("acme", Tso::new(150)));
  assert_eq!(plane.cached_tenant_cnt(), 0);
  let observed = plane.observe_name("acme");
  assert!(!plane.install_if_fresh(
    snapshot_at(Tso::new(100), EnabledEngineSet::ALL, false, 0, 0, -1),
    observed
  ));
  Ok(())
}

#[test]
fn all_invalidation_clears_every_snapshot() -> TestResult {
  let plane = TenantPlane::local(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  let mut other = snapshot_at(Tso::new(100), EnabledEngineSet::ALL, false, 0, 0, -1);
  other.meta.tenant_id = TenantId::new(8);
  other.meta.name = "other".into();
  for allocation in &mut other.allocation_li {
    allocation.tenant_id = TenantId::new(8);
  }
  for role in &mut other.role_li {
    role.tenant_id = TenantId::new(8);
  }
  plane.install_snapshot(other);
  assert_eq!(plane.cached_tenant_cnt(), 2);

  plane.apply_invalidation(TenantInvalidation::all(Tso::new(300)));
  assert_eq!(plane.cached_tenant_cnt(), 0);
  let stale = snapshot_at(Tso::new(100), EnabledEngineSet::ALL, false, 0, 0, -1);
  assert!(!plane.install_if_fresh(stale, plane.observe_tenant(TenantId::new(7))));
  Ok(())
}

#[test]
fn reclaim_keeps_the_name_index_exact() -> TestResult {
  let plane = TenantPlane::local(4)?;
  for (id, name) in [(7_u64, "alpha"), (8, "beta"), (9, "gamma")] {
    plane.install_snapshot(tenant_snapshot(TenantId::new(id), name));
  }
  assert_eq!(plane.cached_tenant_cnt(), 3);
  plane.reclaim();
  assert_eq!(plane.cached_tenant_cnt(), 2);
  // The least recently used tenant and its routing name are both gone.
  assert!(matches!(
    plane.resolve_login(&req(EngineKind::Pg, "app@alpha", "1", false)),
    Err(Error::TenantNotResident)
  ));
  assert!(
    plane
      .resolve_login(&req(EngineKind::Pg, "app@beta", "1", false))
      .is_ok()
  );
  assert!(
    plane
      .resolve_login(&req(EngineKind::Pg, "app@gamma", "1", false))
      .is_ok()
  );
  Ok(())
}

#[test]
fn negative_cache_is_cleared_by_install_and_name_invalidation() -> TestResult {
  let cache = TenantCache::new(4)?;
  cache.mark_absent("acme");
  assert!(cache.is_absent("acme"));
  cache.install(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  assert!(!cache.is_absent("acme"));

  // A resident name ignores `mark_absent`; once the tenant is evicted the
  // routing name can be cached as absent again.
  cache.mark_absent("acme");
  assert!(!cache.is_absent("acme"));
  cache.apply_invalidation(TenantInvalidation::tenant(TenantId::new(7), Tso::new(1)));
  cache.mark_absent("acme");
  assert!(cache.is_absent("acme"));
  cache.apply_invalidation(TenantInvalidation::name("acme", Tso::new(2)));
  assert!(!cache.is_absent("acme"));
  Ok(())
}
