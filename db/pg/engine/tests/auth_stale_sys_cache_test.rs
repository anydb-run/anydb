//! Regression tests for stale `SysOrg` snapshots during single-role auth lookups.

use std::{error, rc::Rc};

use anydb_base::{OrgId, RoleId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_mock_tenant::MockTenantPlane;
use anydb_pg_engine::{AnyDbConfig, EngineCtx, PgOrgAuth, PgRoleRecord};
use anydb_spi_tenant::{CapMask, EngineAuthSpi, EngineLoginReq};
use anydb_spi_type::EngineId;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

fn login_req<'a>(org_name: &'a str, db_name: &'a str, role_name: &'a str) -> EngineLoginReq<'a> {
  EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: role_name,
    database_name: db_name,
    tenant_hint: Some(org_name),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(org_name),
  }
}

#[test]
fn pg_role_snapshot_reloads_when_sys_org_cache_misses_new_role() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let keyspace = cluster.register_keyspace(&cfg.shared.keyspace)?;
    let store = cluster.scoped(keyspace.clone());
    let plane = Rc::new(MockTenantPlane::new());

    let writer = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      store.clone(),
      keyspace.clone(),
      Rc::clone(&plane),
      &cfg,
    )?);
    let reader = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      store, keyspace, plane, &cfg,
    )?);

    let (org, db, alice) = writer
      .seed("stale_org", "stale_db", "alice", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let budget = TimeoutBudget::empty();
    let reader_auth = PgOrgAuth::new(Rc::clone(&reader), Some(org.name.as_str()));
    let abort = AbortSource::new();
    let token = abort.token();

    // Warm reader's org interest, database metadata, and SysOrg snapshot with only `alice`.
    let alice_req = login_req(org.name.as_str(), db.name.as_str(), "alice");
    let _alice_lookup = reader_auth.resolve_auth(&alice_req, None, &token).await?;
    let _ = reader.ensure_db_loaded(org_id, db.db_id, budget).await?;
    let initial_roles = reader.list_role_li(org_id, budget).await?;
    assert_eq!(initial_roles.len(), 1);
    assert_eq!(initial_roles[0].role_id, alice.role_id);

    // Create `bob` on `writer` without delivering a `_sys` invalidation to `reader`.
    let bob = PgRoleRecord {
      role_id: RoleId::new(alice.role_id.get().saturating_add(100)),
      org_id,
      pg_oid: alice.pg_oid.saturating_add(100),
      name: "bob".into(),
      superuser: false,
      inherit: true,
      cap_mask: CapMask::EMPTY,
      allowed_db_id: Some(db.db_id),
      can_login: true,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      timeout_ceiling: TimeoutCeiling::default(),
      disabled: false,
      frozen: false,
      scram_verifier: None,
      created_ms: 0,
      updated_ms: 0,
    };
    writer.register_role(&bob).await?;

    // Confirm `reader`'s cached SysOrg snapshot is still stale and lacks `bob`.
    assert!(
      reader
        .get_role_by_name(org_id, "bob", budget)
        .await?
        .is_none()
    );

    // `pg_role_snapshot` must skip the stale SysOrg hit and reload `bob` from storage.
    let bob_req = login_req(org.name.as_str(), db.name.as_str(), "bob");
    let bob_lookup = reader_auth.resolve_auth(&bob_req, None, &token).await?;
    assert_eq!(bob_lookup.identity.principal_id.get(), bob.role_id.get());
    assert_eq!(&*bob_lookup.identity.principal_name, "bob");
    assert_eq!(&*bob_lookup.identity.db_name, db.name.as_str());

    let admission = reader
      .validate_session_access(&bob_lookup.identity, false, budget)
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    assert_eq!(admission.role_oid, bob.pg_oid);

    // SysOrg remained cached and untouched; login succeeded via the targeted role reload.
    assert!(
      reader
        .get_role_by_name(org_id, "bob", budget)
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
