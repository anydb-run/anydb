//! Catalog-backed login routing and connection admission.

use std::error;

use anydb::{AnyDbConfig, EmbedAuthLookup, EngineCtx};
use anydb_base::{RoleId, RoleScope, TimeoutCeiling};
use anydb_pg_spi::{AuthLookupSpi, LoginReq, LoginRoute};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: anydb_pg_spi::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn login_req<'a>(
  role: &'a str,
  database: &'a str,
  hint: Option<&'a str>,
  sni: Option<&'a str>,
) -> LoginReq<'a> {
  LoginReq {
    role_name: role,
    database_name: database,
    tenant_hint: hint,
    sni_host: sni,
    is_tls: sni.is_some(),
    default_tenant: Some("acme"),
  }
}

#[test]
fn login_routes_select_the_expected_tenant() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = EngineCtx::new_mock(&AnyDbConfig::default())?;
    engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut auth = EmbedAuthLookup::new(engine.catalog.clone(), engine.dir.clone(), Some("acme"));

    let default = sql(
      auth
        .lookup(&login_req("alice", "acme_db", None, None))
        .await,
    )?;
    assert_eq!(default.tenant.name.as_str(), "acme");
    assert_eq!(default.role.name.as_str(), "alice");
    assert_eq!(default.tenant.timeout_ceiling.statement_ms, 0);

    let hint = sql(
      auth
        .lookup(&login_req("alice", "acme_db", Some("acme"), None))
        .await,
    )?;
    assert_eq!(hint.tenant.name.as_str(), "acme");

    let compound = sql(
      auth
        .lookup(&login_req("alice@acme", "acme_db", None, None))
        .await,
    )?;
    assert_eq!(compound.role.name.as_str(), "alice");
    assert_eq!(compound.effective_conn_limit, None);

    let sni = sql(
      auth
        .lookup(&login_req(
          "alice",
          "acme_db",
          None,
          Some("acme.example.com"),
        ))
        .await,
    )?;
    assert_eq!(sni.tenant.name.as_str(), "acme");
    let resolved = login_req("alice", "acme_db", None, Some("acme.example.com")).resolve();
    assert_eq!(resolved.route, LoginRoute::Sni);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn unknown_tenant_is_rejected_with_28000() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = EngineCtx::new_mock(&AnyDbConfig::default())?;
    engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut auth = EmbedAuthLookup::new(engine.catalog.clone(), engine.dir.clone(), None);
    let err = auth
      .lookup(&login_req("alice", "acme_db", Some("ghost"), None))
      .await
      .expect_err("unknown tenant must fail");
    assert_eq!(err.sqlstate, "28000");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn connection_slots_respect_the_tenant_cap() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = EngineCtx::new_mock(&AnyDbConfig::default())?;
    let (tenant, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut capped = tenant.clone();
    capped.max_conn = 1;
    engine.catalog.register_tenant(&capped).await?;
    let mut auth = EmbedAuthLookup::new(engine.catalog.clone(), engine.dir.clone(), Some("acme"));
    let first = sql(
      auth
        .acquire_conn_slot(tenant.tenant_id, database.db_id, role.role_id)
        .await,
    )?;
    let err = auth
      .acquire_conn_slot(tenant.tenant_id, database.db_id, role.role_id)
      .await
      .expect_err("the second slot exceeds the cap");
    assert_eq!(err.sqlstate, "53300");
    auth.release_conn_slot(first);
    assert!(
      auth
        .acquire_conn_slot(tenant.tenant_id, database.db_id, role.role_id)
        .await
        .is_ok()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn non_login_role_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = EngineCtx::new_mock(&AnyDbConfig::default())?;
    let (tenant, database, _role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let group = anydb_catalog::RoleMeta {
      role_id: RoleId::new(77),
      tenant_id: tenant.tenant_id,
      pg_oid: 9001,
      name: "grp".into(),
      scope: RoleScope::DatabaseScoped,
      allowed_db_id: Some(database.db_id),
      can_login: false,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      scram_verifier: None,
      timeout_ceiling: TimeoutCeiling::default(),
    };
    engine.catalog.create_role(&group).await?;
    let mut auth = EmbedAuthLookup::new(engine.catalog.clone(), engine.dir.clone(), Some("acme"));
    let err = auth
      .lookup(&login_req("grp", "acme_db", None, None))
      .await
      .expect_err("a group role cannot log in");
    assert_eq!(err.sqlstate, "28000");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
