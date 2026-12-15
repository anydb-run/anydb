//! Cache invalidation, watermarks and the unknown-org negative cache.

pub mod support;
use anydb_base::{
  AuthCredential, EngineKind, Error as BaseError, OrgId, RoleId, RoleScope, TimeoutCeiling, Tso,
};
use anydb_engine_spi::EngineLoginReq;
use anydb_org::{
  EnabledEngineSet, EngineAllocation, Error, OrgCache, OrgInvalidation, OrgMeta, OrgRole,
  OrgSnapshot,
};
use support::*;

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
) -> OrgSnapshot {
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
) -> OrgSnapshot {
  let org_id = OrgId::new(7);
  OrgSnapshot {
    meta: OrgMeta {
      org_id,
      name: "acme".into(),
      timeout_ceiling: TimeoutCeiling::strict_multi_org(),
      max_conn,
      require_tls,
      enabled_engine_set,
    },
    commit_ts,
    allocation_li: EngineKind::ALL
      .into_iter()
      .map(|engine| EngineAllocation::new(org_id, engine, engine as u32 + 1, allocation_cap))
      .collect(),
    role_li: EngineKind::ALL
      .into_iter()
      .map(|engine| OrgRole {
        user_id: None,
        org_id,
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

fn org_snapshot(org_id: OrgId, name: &str) -> OrgSnapshot {
  let mut snapshot = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  snapshot.meta.org_id = org_id;
  snapshot.meta.name = name.into();
  for allocation in &mut snapshot.allocation_li {
    allocation.org_id = org_id;
  }
  for role in &mut snapshot.role_li {
    role.org_id = org_id;
  }
  snapshot
}

fn versioned(mut snapshot: OrgSnapshot, commit_ts: Tso, can_login: bool) -> OrgSnapshot {
  snapshot.commit_ts = commit_ts;
  for role in &mut snapshot.role_li {
    role.can_login = can_login;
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
    org_hint: None,
    sni_host: None,
    is_tls,
    default_org: None,
  }
}

#[test]
fn a_renamed_org_drops_the_old_routing_name() -> TestResult {
  let plane = local_plane(4)?;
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
    Err(Error::OrgNotResident)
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
  let plane = local_plane(4)?;
  let stale = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  plane.install_snapshot(stale.clone());
  let request = req(EngineKind::Pg, "app@acme", "1", false);
  assert!(plane.resolve_login(&request).is_ok());
  let observed = plane.observe_org(OrgId::new(7));

  plane.apply_invalidation(OrgInvalidation::org(OrgId::new(7), Tso::new(200)));
  assert_eq!(plane.cached_org_cnt(), 0);
  assert!(matches!(
    plane.resolve_login(&request),
    Err(Error::OrgNotResident)
  ));
  // A reload that started before the invalidation must not be installed.
  assert!(!plane.install_if_fresh(stale, observed));

  // A snapshot below the watermark is stale even with a fresh observation.
  let old = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  assert!(!plane.install_if_fresh(old, plane.observe_org(OrgId::new(7))));

  // The next fresh `<prefix>_sys` load restores O(1) login.
  let fresh = snapshot_at(Tso::new(200), EnabledEngineSet::ALL, false, 0, 0, -1);
  let observed = plane.observe_org(OrgId::new(7));
  assert!(plane.install_if_fresh(fresh, observed));
  assert!(plane.resolve_login(&request).is_ok());
  Ok(())
}

#[test]
fn name_invalidation_evicts_the_resident_org() -> TestResult {
  let plane = local_plane(4)?;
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

  plane.apply_invalidation(OrgInvalidation::name("acme", Tso::new(150)));
  assert_eq!(plane.cached_org_cnt(), 0);
  let observed = plane.observe_name("acme");
  assert!(!plane.install_if_fresh(
    snapshot_at(Tso::new(100), EnabledEngineSet::ALL, false, 0, 0, -1),
    observed
  ));
  Ok(())
}

#[test]
fn all_invalidation_clears_every_snapshot() -> TestResult {
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  let mut other = snapshot_at(Tso::new(100), EnabledEngineSet::ALL, false, 0, 0, -1);
  other.meta.org_id = OrgId::new(8);
  other.meta.name = "other".into();
  for allocation in &mut other.allocation_li {
    allocation.org_id = OrgId::new(8);
  }
  for role in &mut other.role_li {
    role.org_id = OrgId::new(8);
  }
  plane.install_snapshot(other);
  assert_eq!(plane.cached_org_cnt(), 2);

  plane.apply_invalidation(OrgInvalidation::all(Tso::new(300)));
  assert_eq!(plane.cached_org_cnt(), 0);
  let stale = snapshot_at(Tso::new(100), EnabledEngineSet::ALL, false, 0, 0, -1);
  assert!(!plane.install_if_fresh(stale, plane.observe_org(OrgId::new(7))));
  Ok(())
}

#[test]
fn reclaim_keeps_the_name_index_exact() -> TestResult {
  let plane = local_plane(4)?;
  for (id, name) in [(7_u64, "alpha"), (8, "beta"), (9, "gamma")] {
    plane.install_snapshot(org_snapshot(OrgId::new(id), name));
  }
  assert_eq!(plane.cached_org_cnt(), 3);
  plane.reclaim();
  assert_eq!(plane.cached_org_cnt(), 2);
  // The least recently used org and its routing name are both gone.
  assert!(matches!(
    plane.resolve_login(&req(EngineKind::Pg, "app@alpha", "1", false)),
    Err(Error::OrgNotResident)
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
  let cache = OrgCache::new(4)?;
  cache.mark_absent("acme");
  assert!(cache.is_absent("acme"));
  cache.install(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  assert!(!cache.is_absent("acme"));

  // A resident name ignores `mark_absent`; once the org is evicted the
  // routing name can be cached as absent again.
  cache.mark_absent("acme");
  assert!(!cache.is_absent("acme"));
  cache.apply_invalidation(OrgInvalidation::org(OrgId::new(7), Tso::new(1)));
  cache.mark_absent("acme");
  assert!(cache.is_absent("acme"));
  cache.apply_invalidation(OrgInvalidation::name("acme", Tso::new(2)));
  assert!(!cache.is_absent("acme"));
  Ok(())
}

#[test]
fn absence_observed_before_a_racing_invalidation_is_not_cached() -> TestResult {
  let cache = OrgCache::new(4)?;
  let observed = cache.observe_name("ghost");

  // The org is created while the loader that returned `None` is still in
  // flight. Caching that absence would hide the new org for a whole TTL.
  cache.apply_invalidation(OrgInvalidation::name("ghost", Tso::new(5)));
  assert!(!cache.mark_absent_if_fresh("ghost", observed));
  assert!(!cache.is_absent("ghost"));

  // A fresh observation may cache the absence.
  let observed = cache.observe_name("ghost");
  assert!(cache.mark_absent_if_fresh("ghost", observed));
  assert!(cache.is_absent("ghost"));
  Ok(())
}

#[test]
fn absence_observed_before_a_full_clear_is_not_cached() -> TestResult {
  let cache = OrgCache::new(4)?;
  let observed = cache.observe_name("ghost");
  cache.clear();
  assert!(!cache.mark_absent_if_fresh("ghost", observed));
  assert!(!cache.is_absent("ghost"));
  Ok(())
}

#[test]
fn a_late_name_load_cannot_override_the_newer_id_version() -> TestResult {
  let plane = local_plane(2)?;
  let request = req(EngineKind::Pg, "app@acme", "1", false);

  // A name-keyed reload observes the cache first, then an id-keyed reload
  // observes the same org and installs the newer revoking snapshot.
  let name_observed = plane.observe_name("acme");
  let id_observed = plane.observe_org(OrgId::new(7));
  assert!(plane.install_if_fresh(
    versioned(
      snapshot_at(Tso::new(200), EnabledEngineSet::ALL, false, 0, 0, -1),
      Tso::new(200),
      false
    ),
    id_observed
  ));

  // The slower name-keyed load returns the older permissive version after the
  // revocation is already resident. It must not be installed or served.
  assert!(!plane.install_if_fresh(
    versioned(
      snapshot_at(Tso::new(100), EnabledEngineSet::ALL, false, 0, 0, -1),
      Tso::new(100),
      true
    ),
    name_observed
  ));
  assert!(matches!(
    plane.resolve_login(&request),
    Err(Error::RoleNotAuthorized)
  ));
  assert_eq!(plane.cached_org_cnt(), 1);
  Ok(())
}

#[test]
fn a_late_id_load_cannot_override_the_newer_name_version() -> TestResult {
  let plane = local_plane(2)?;
  let request = req(EngineKind::Pg, "app@acme", "1", false);

  let id_observed = plane.observe_org(OrgId::new(7));
  let name_observed = plane.observe_name("acme");
  assert!(plane.install_if_fresh(
    versioned(
      snapshot_at(Tso::new(200), EnabledEngineSet::ALL, false, 0, 0, -1),
      Tso::new(200),
      false
    ),
    name_observed
  ));

  assert!(!plane.install_if_fresh(
    versioned(
      snapshot_at(Tso::new(100), EnabledEngineSet::ALL, false, 0, 0, -1),
      Tso::new(100),
      true
    ),
    id_observed
  ));
  assert!(matches!(
    plane.resolve_login(&request),
    Err(Error::RoleNotAuthorized)
  ));
  Ok(())
}

#[test]
fn forward_install_order_keeps_the_newest_version() -> TestResult {
  let plane = local_plane(2)?;
  let request = req(EngineKind::Pg, "app@acme", "1", false);

  let name_observed = plane.observe_name("acme");
  let id_observed = plane.observe_org(OrgId::new(7));
  assert!(plane.install_if_fresh(
    versioned(
      snapshot_at(Tso::new(100), EnabledEngineSet::ALL, false, 0, 0, -1),
      Tso::new(100),
      true
    ),
    name_observed
  ));
  assert!(plane.resolve_login(&request).is_ok());

  // The newer revocation may arrive through the other entry and must win.
  assert!(plane.install_if_fresh(
    versioned(
      snapshot_at(Tso::new(200), EnabledEngineSet::ALL, false, 0, 0, -1),
      Tso::new(200),
      false
    ),
    id_observed
  ));
  assert!(matches!(
    plane.resolve_login(&request),
    Err(Error::RoleNotAuthorized)
  ));
  Ok(())
}

#[test]
fn a_recreated_name_rejects_the_old_org_version() -> TestResult {
  let plane = local_plane(4)?;
  let request = req(EngineKind::Pg, "app@acme", "1", false);

  plane.install_snapshot(versioned(
    org_snapshot(OrgId::new(7), "acme"),
    Tso::new(200),
    true,
  ));
  plane.apply_invalidation(OrgInvalidation::name("acme", Tso::new(250)));

  // The name is recreated for another org before the old load finishes.
  assert!(plane.install_if_fresh(
    versioned(org_snapshot(OrgId::new(8), "acme"), Tso::new(300), true),
    plane.observe_name("acme")
  ));
  // The old org snapshot is older than the resident name owner, so it is
  // rejected even with a current observation.
  assert!(!plane.install_if_fresh(
    versioned(org_snapshot(OrgId::new(7), "acme"), Tso::new(200), true),
    plane.observe_name("acme")
  ));
  let lookup = plane.resolve_login(&request)?;
  assert_eq!(lookup.identity.org_id, OrgId::new(8));
  Ok(())
}

#[test]
fn capacity_one_eviction_does_not_resurrect_an_older_version() -> TestResult {
  let plane = local_plane(1)?;
  let request = req(EngineKind::Pg, "app@acme", "1", false);

  plane.install_snapshot(versioned(
    org_snapshot(OrgId::new(7), "acme"),
    Tso::new(200),
    true,
  ));
  // Installing the recreated org evicts the old snapshot and rewrites the
  // routing-name index to the new owner in one step.
  plane.install_snapshot(versioned(
    org_snapshot(OrgId::new(8), "acme"),
    Tso::new(300),
    true,
  ));
  assert_eq!(plane.cached_org_cnt(), 1);

  assert!(!plane.install_if_fresh(
    versioned(org_snapshot(OrgId::new(7), "acme"), Tso::new(200), true),
    plane.observe_name("acme")
  ));
  let lookup = plane.resolve_login(&request)?;
  assert_eq!(lookup.identity.org_id, OrgId::new(8));
  Ok(())
}

/// Fills one cache and reports the entries a missing name invalidation examines.
fn missing_name_probe(cap: usize, orgs: usize, absent: usize) -> Result<(u64, u64), BaseError> {
  let cache = OrgCache::new(cap)?;
  for idx in 0..orgs {
    let org_id = OrgId::new(10_000 + idx as u64);
    cache.install(org_snapshot(org_id, &format!("org{idx}")));
  }
  for idx in 0..absent {
    cache.mark_absent(&format!("ghost{idx}"));
  }
  let before = cache.name_probe_cnt();
  cache.apply_invalidation(OrgInvalidation::name("absent-name", Tso::new(500)));
  let probes = cache.name_probe_cnt() - before;
  Ok((probes, cache.resident_cnt() as u64))
}

#[test]
fn a_missing_name_invalidation_examines_no_resident_entry() -> TestResult {
  let (small_probe, small_resident) = missing_name_probe(64, 64, 256)?;
  let (large_probe, large_resident) = missing_name_probe(65_536, 65_536, 4_096)?;
  assert_eq!(small_resident, 64);
  assert_eq!(large_resident, 65_536);
  assert!(
    large_probe <= small_probe + 8,
    "name invalidation must not scan the cache: {small_probe} probes at 64 entries, \
     {large_probe} at {large_resident}"
  );
  Ok(())
}

#[test]
fn name_buckets_follow_rename_rebuild_and_negative_promotion() -> TestResult {
  let cache = OrgCache::new(8)?;
  cache.install(org_snapshot(OrgId::new(7), "acme"));
  assert_eq!(cache.name_bucket_entry_cnt(), 1);

  // Renaming the same org replaces the bucket entry instead of adding one.
  cache.install(org_snapshot(OrgId::new(7), "acme2"));
  assert_eq!(cache.name_bucket_entry_cnt(), 1);
  cache.apply_invalidation(OrgInvalidation::name("acme", Tso::new(300)));
  assert_eq!(cache.resident_cnt(), 1);
  cache.apply_invalidation(OrgInvalidation::name("acme2", Tso::new(301)));
  assert_eq!(cache.resident_cnt(), 0);
  assert_eq!(cache.name_bucket_entry_cnt(), 0);

  // A name rebuilt by another org owns the mapping while the older org
  // stays resident without a routing name.
  cache.install(org_snapshot(OrgId::new(7), "acme"));
  cache.install(org_snapshot(OrgId::new(8), "acme"));
  assert_eq!(cache.resident_cnt(), 2);
  assert_eq!(cache.name_bucket_entry_cnt(), 1);
  cache.apply_invalidation(OrgInvalidation::name("acme", Tso::new(302)));
  assert_eq!(cache.resident_cnt(), 1);
  assert!(cache.org_by_name("acme").is_none());
  assert_eq!(cache.name_bucket_entry_cnt(), 0);

  // A promoted negative entry leaves neither a negative nor a stale positive
  // bucket entry behind.
  cache.mark_absent("solo");
  assert_eq!(cache.name_bucket_entry_cnt(), 1);
  cache.install(org_snapshot(OrgId::new(9), "solo"));
  assert!(!cache.is_absent("solo"));
  assert_eq!(cache.name_bucket_entry_cnt(), 1);
  cache.apply_invalidation(OrgInvalidation::name("solo", Tso::new(303)));
  assert_eq!(cache.resident_cnt(), 1);
  assert_eq!(cache.name_bucket_entry_cnt(), 0);
  Ok(())
}

#[test]
fn eviction_reclaim_and_clear_leave_no_bucket_history() -> TestResult {
  let cache = OrgCache::new(2)?;
  for idx in 0..100_u64 {
    cache.install(org_snapshot(OrgId::new(1_000 + idx), &format!("org{idx}")));
  }
  assert_eq!(cache.resident_cnt(), 2);
  assert_eq!(cache.name_bucket_entry_cnt(), 2);
  cache.reclaim();
  assert_eq!(cache.resident_cnt(), 1);
  assert_eq!(cache.name_bucket_entry_cnt(), 1);

  // A miss costs no bucket probes after eviction.
  let before = cache.name_probe_cnt();
  cache.apply_invalidation(OrgInvalidation::name("never-cached", Tso::new(400)));
  assert_eq!(cache.name_probe_cnt(), before);

  // Negative entries are tracked by the same structure and released by clear.
  for idx in 0..40 {
    cache.mark_absent(&format!("ghost{idx}"));
  }
  let resident = cache.resident_cnt();
  assert!(cache.name_bucket_entry_cnt() >= resident);
  cache.clear();
  assert_eq!(cache.resident_cnt(), 0);
  assert_eq!(cache.name_bucket_entry_cnt(), 0);
  assert!(!cache.is_absent("ghost0"));
  Ok(())
}
