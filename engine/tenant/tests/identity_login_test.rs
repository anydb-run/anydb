//! Scoped cold-login footprint, identity cache accounting and invalidation.

pub mod support;
use std::{error, time::Instant};

use anydb_base::{
  AuthCredential, EngineKind, Error as BaseError, LeaseOwnerId, RoleId, RoleScope, TenantId,
  TimeoutBudget, TimeoutCeiling, TimeoutKind, Tso,
};
use anydb_engine_spi::EngineAuthSpi;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_tenant::{
  AclRecord, EnabledEngineSet, EngineAllocation, PlatformRoleBinding, TenantInvalidation,
  TenantLoader, TenantMeta, TenantPlane, TenantRole, TenantSnapshot, TiKvTenantStore,
};
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::*;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Base snapshot with one Pg login role and one platform binding.
fn snapshot() -> TenantSnapshot {
  let tenant_id = TenantId::new(7);
  TenantSnapshot {
    meta: TenantMeta {
      tenant_id,
      name: "acme".into(),
      timeout_ceiling: TimeoutCeiling::strict_multi_tenant(),
      max_conn: 32,
      require_tls: false,
      enabled_engine_set: EnabledEngineSet::ALL,
    },
    commit_ts: Tso::new(1),
    allocation_li: EngineKind::ALL
      .into_iter()
      .map(|engine| EngineAllocation::new(tenant_id, engine, engine as u32 + 1, 16))
      .collect(),
    role_li: vec![TenantRole {
      user_id: None,
      tenant_id,
      role_id: RoleId::new(3),
      engine: EngineKind::Pg,
      pg_oid: 0,
      allowed_db_id: None,
      can_create_db: false,
      can_create_role: false,
      name: "app".into(),
      credential: AuthCredential::ScramSha256(b"verifier".to_vec()),
      scope: RoleScope::TenantAdmin,
      can_login: true,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: 8,
      valid_until_us: Some(1_700_000_000_000_000),
      timeout_ceiling: TimeoutCeiling::default(),
    }],
    acl_li: Vec::new(),
    binding_li: vec![PlatformRoleBinding {
      tenant_id,
      engine: EngineKind::Pg,
      role_id: RoleId::new(3),
      scope: RoleScope::ClusterSuperuser,
      enabled: true,
    }],
  }
}

/// Builds a snapshot with one login role and `unrelated` extra roles and ACLs.
fn scale_snapshot(unrelated: usize) -> TenantSnapshot {
  let mut snapshot = snapshot();
  let tenant_id = snapshot.meta.tenant_id;
  let login_role_id = snapshot.role_li[0].role_id;
  for idx in 0..3 {
    snapshot.acl_li.push(AclRecord {
      tenant_id,
      engine: EngineKind::Pg,
      role_id: login_role_id,
      pattern: format!("~app:{idx}").into(),
      flag: idx as u64,
      credential: AuthCredential::None,
    });
  }
  for idx in 0..unrelated {
    let mut role = snapshot.role_li[0].clone();
    role.role_id = RoleId::new(1_000 + idx as u64);
    role.name = format!("unrelated{idx}").into();
    snapshot.acl_li.push(AclRecord {
      tenant_id,
      engine: EngineKind::Pg,
      role_id: role.role_id,
      pattern: format!("~key:{idx}").into(),
      flag: 1,
      credential: AuthCredential::None,
    });
    snapshot.role_li.push(role);
  }
  snapshot
}

/// Reads one login identity and reports the cost of that cold load.
async fn login_load_cost(unrelated: usize) -> Result<(u64, usize, usize), Box<dyn error::Error>> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb")?;
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = TiKvTenantStore::new(client.clone());
  let snapshot = scale_snapshot(unrelated);
  write_snapshot(&client, None, &snapshot, TimeoutBudget::empty()).await?;
  let before = cluster.scan_call_cnt();
  let loaded = store
    .load_identity("acme", EngineKind::Pg, "app", TimeoutBudget::empty())
    .await?
    .expect("tenant must exist");
  let scans = cluster.scan_call_cnt() - before;
  let bytes = loaded
    .role_li
    .iter()
    .map(|role| role.name.as_str().len() + role.credential.byte_len())
    .sum::<usize>()
    + loaded
      .acl_li
      .iter()
      .map(|acl| acl.pattern.as_str().len() + acl.credential.byte_len())
      .sum::<usize>();
  Ok((scans, loaded.role_li.len(), bytes))
}

/// Reads the whole management view and reports the cost of that cold load.
async fn management_load_cost(unrelated: usize) -> Result<u64, Box<dyn error::Error>> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb")?;
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = TiKvTenantStore::new(client.clone());
  let snapshot = scale_snapshot(unrelated);
  write_snapshot(&client, None, &snapshot, TimeoutBudget::empty()).await?;
  let before = cluster.scan_call_cnt();
  let _ = store
    .load_by_name("acme", TimeoutBudget::empty())
    .await?
    .expect("tenant must exist");
  Ok(cluster.scan_call_cnt() - before)
}

#[test]
fn cold_login_read_cost_is_independent_of_unrelated_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let small = login_load_cost(8).await?;
    let large = login_load_cost(4_000).await?;
    assert_eq!(large.1, 1, "a login must load only the authenticated role");
    assert!(
      large.0 <= small.0 + 2,
      "scan calls must not grow with unrelated rows: {small:?} vs {large:?}"
    );
    assert!(
      large.2 <= small.2 * 2,
      "returned bytes must not grow with unrelated rows: {small:?} vs {large:?}"
    );
    let full_small = management_load_cost(8).await?;
    let full_large = management_load_cost(4_000).await?;
    assert!(
      full_large > full_small + 4,
      "the full management view still enumerates every page: {full_small} vs {full_large}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn scoped_login_reads_only_the_identity_closure() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let store = TiKvTenantStore::new(client.clone());
    write_snapshot(
      &client,
      None,
      &scale_snapshot(4_000),
      TimeoutBudget::empty(),
    )
    .await?;
    let plane = TenantPlane::with_node(
      8,
      store.clone(),
      store.clone(),
      1,
      1,
      LeaseOwnerId::default(),
    )?;
    let abort = AbortSource::new();
    let token = abort.token();
    let request = req(EngineKind::Pg, "app@acme", "1", false);
    let before = cluster.scan_call_cnt();
    let lookup = plane
      .resolve_auth(&request, TimeoutBudget::empty(), &token)
      .await?;
    let login_scans = cluster.scan_call_cnt() - before;
    assert!(
      login_scans <= 2,
      "a scoped login must not scan unrelated pages, saw {login_scans}"
    );
    assert_eq!(lookup.identity.role_id, RoleId::new(3));
    assert_eq!(lookup.acl_li().len(), 3);
    assert_eq!(plane.cached_identity_cnt(), 1);
    // A warm login reuses the closure without any further read.
    let before = cluster.scan_call_cnt();
    let warm = plane
      .resolve_auth(&request, TimeoutBudget::empty(), &token)
      .await?;
    assert_eq!(cluster.scan_call_cnt(), before);
    assert_eq!(warm.acl_li(), lookup.acl_li());
    // The scoped ACL closure equals the full management view of that role,
    // while the full view still carries every unrelated role.
    let full = store
      .load_by_name("acme", TimeoutBudget::empty())
      .await?
      .expect("tenant must exist");
    assert_eq!(full.role_li.len(), 4_001);
    let full_acl: Vec<AclRecord> = full
      .acl_li
      .iter()
      .filter(|acl| acl.role_id == RoleId::new(3))
      .cloned()
      .collect();
    assert_eq!(full_acl.as_slice(), lookup.acl_li());
    // The lease plan resolves from the same scoped closure.
    let lease = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    plane.release_conn_lease(lease).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn scoped_login_sees_rejection_and_revocation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let store = TiKvTenantStore::new(client.clone());
    let original = scale_snapshot(16);
    write_snapshot(&client, None, &original, TimeoutBudget::empty()).await?;
    let plane = TenantPlane::with_node(8, store.clone(), store, 1, 1, LeaseOwnerId::default())?;
    let abort = AbortSource::new();
    let token = abort.token();
    let request = req(EngineKind::Pg, "app@acme", "1", false);
    assert!(
      plane
        .resolve_auth(&request, TimeoutBudget::empty(), &token)
        .await
        .is_ok()
    );
    let mut revoked = original.clone();
    for role in &mut revoked.role_li {
      role.can_login = false;
    }
    let commit = write_snapshot(&client, Some(&original), &revoked, TimeoutBudget::empty()).await?;
    plane.apply_invalidation(TenantInvalidation::tenant(TenantId::new(7), commit));
    assert!(matches!(
      plane
        .resolve_auth(&request, TimeoutBudget::empty(), &token)
        .await,
      Err(BaseError::Auth)
    ));
    // A role that does not exist is rejected without caching a tenant absence.
    let ghost = req(EngineKind::Pg, "ghost@acme", "1", false);
    assert!(matches!(
      plane
        .resolve_auth(&ghost, TimeoutBudget::empty(), &token)
        .await,
      Err(BaseError::Auth)
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn a_cancelled_or_expired_cold_login_publishes_no_closure() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let store = TiKvTenantStore::new(client.clone());
    write_snapshot(&client, None, &scale_snapshot(64), TimeoutBudget::empty()).await?;
    let plane = TenantPlane::with_node(8, store.clone(), store, 1, 1, LeaseOwnerId::default())?;
    let request = req(EngineKind::Pg, "app@acme", "1", false);
    let aborted = AbortSource::new();
    aborted.abort();
    assert!(matches!(
      plane
        .resolve_auth(&request, TimeoutBudget::empty(), &aborted.token())
        .await,
      Err(BaseError::Canceled)
    ));
    assert_eq!(plane.cached_identity_cnt(), 0);
    let abort = AbortSource::new();
    let expired = TimeoutBudget::new(Some(Instant::now()), None, None);
    assert!(matches!(
      plane.resolve_auth(&request, expired, &abort.token()).await,
      Err(BaseError::Timeout(TimeoutKind::Statement))
    ));
    assert_eq!(plane.cached_identity_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn an_over_budget_identity_is_served_but_not_resident() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let store = TiKvTenantStore::new(client.clone());
    let mut snapshot = scale_snapshot(0);
    for idx in 0..2_000 {
      snapshot.acl_li.push(AclRecord {
        tenant_id: TenantId::new(7),
        engine: EngineKind::Pg,
        role_id: RoleId::new(3),
        pattern: format!("~heavy:{idx}").into(),
        flag: idx as u64,
        credential: AuthCredential::None,
      });
    }
    write_snapshot(&client, None, &snapshot, TimeoutBudget::empty()).await?;
    // A capacity of one grants a 64 KiB identity budget; this closure is larger.
    let plane = TenantPlane::with_node(1, store.clone(), store, 1, 1, LeaseOwnerId::default())?;
    let abort = AbortSource::new();
    let token = abort.token();
    let request = req(EngineKind::Pg, "app@acme", "1", false);
    let lookup = plane
      .resolve_auth(&request, TimeoutBudget::empty(), &token)
      .await?;
    assert_eq!(lookup.acl_li().len(), 2_003);
    assert!(plane.identity_budget() > 0);
    assert_eq!(plane.cached_identity_cnt(), 0);
    assert_eq!(plane.cached_identity_bytes(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn identity_cache_evicts_within_capacity_and_budget() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let store = TiKvTenantStore::new(client.clone());
    let mut snapshot = scale_snapshot(16);
    let mut guest = snapshot.role_li[0].clone();
    guest.role_id = RoleId::new(99);
    guest.name = "guest".into();
    snapshot.role_li.push(guest);
    write_snapshot(&client, None, &snapshot, TimeoutBudget::empty()).await?;
    let plane = TenantPlane::with_node(1, store.clone(), store, 1, 1, LeaseOwnerId::default())?;
    let abort = AbortSource::new();
    let token = abort.token();
    for role_name in ["app", "guest", "app"] {
      let login_name = format!("{role_name}@acme");
      let request = req(EngineKind::Pg, &login_name, "1", false);
      assert!(
        plane
          .resolve_auth(&request, TimeoutBudget::empty(), &token)
          .await
          .is_ok()
      );
      assert!(plane.cached_identity_cnt() <= 1);
      assert!(plane.cached_identity_bytes() <= plane.identity_budget());
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn identity_bucket_tracks_name_invalidation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let store = TiKvTenantStore::new(client.clone());
    write_snapshot(&client, None, &scale_snapshot(16), TimeoutBudget::empty()).await?;
    let plane = TenantPlane::with_node(8, store.clone(), store, 1, 1, LeaseOwnerId::default())?;
    let abort = AbortSource::new();
    let token = abort.token();
    let request = req(EngineKind::Pg, "app@acme", "1", false);
    assert!(
      plane
        .resolve_auth(&request, TimeoutBudget::empty(), &token)
        .await
        .is_ok()
    );
    assert_eq!(plane.cached_identity_cnt(), 1);
    assert_eq!(plane.name_bucket_entry_cnt(), 1);

    // A missing name costs no bucket probe in the identity cache.
    let before = plane.name_probe_cnt();
    plane.apply_invalidation(TenantInvalidation::name("never", Tso::new(500)));
    assert_eq!(plane.name_probe_cnt(), before);
    assert_eq!(plane.cached_identity_cnt(), 1);

    // The real name hash drops the scoped closure and its bucket entry.
    plane.apply_invalidation(TenantInvalidation::name("acme", Tso::new(501)));
    assert_eq!(plane.cached_identity_cnt(), 0);
    assert_eq!(plane.name_bucket_entry_cnt(), 0);

    // A reload repopulates the bucket, and a full clear releases it.
    assert!(
      plane
        .resolve_auth(&request, TimeoutBudget::empty(), &token)
        .await
        .is_ok()
    );
    assert_eq!(plane.name_bucket_entry_cnt(), 1);
    plane.clear();
    assert_eq!(plane.name_bucket_entry_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
