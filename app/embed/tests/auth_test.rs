//! Catalog-backed login routing and connection admission.

use std::error;

use anydb::{AnyDbConfig, EmbedAuthLookup, EngineCtx, auth::auth_lookup};
use anydb_base::{
  EngineKind, Error as BaseError, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling,
};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, LoginRoute};
use anydb_pg_proto::AuthLookup;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn lookup(auth: &EmbedAuthLookup, req: &EngineLoginReq<'_>) -> Result<AuthLookup, BaseError> {
  let abort = AbortSource::new();
  let token = abort.token();
  auth.resolve_auth(req, TimeoutBudget::empty(), &token).await
}

fn login_req<'a>(
  role: &'a str,
  database: &'a str,
  hint: Option<&'a str>,
  sni: Option<&'a str>,
) -> EngineLoginReq<'a> {
  EngineLoginReq {
    engine: EngineKind::Pg,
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
    let auth = EmbedAuthLookup::new(engine.catalog.clone(), engine.dir.clone(), Some("acme"));

    let default = lookup(&auth, &login_req("alice", "acme_db", None, None)).await?;
    assert_eq!(default.identity.tenant_name.as_str(), "acme");
    assert_eq!(default.identity.role_name.as_str(), "alice");
    assert_eq!(default.identity.tenant_ceiling.statement_ms, 0);

    let hint = lookup(&auth, &login_req("alice", "acme_db", Some("acme"), None)).await?;
    assert_eq!(hint.identity.tenant_name.as_str(), "acme");

    let compound = lookup(&auth, &login_req("alice@acme", "acme_db", None, None)).await?;
    assert_eq!(compound.identity.role_name.as_str(), "alice");
    assert_eq!(compound.identity.effective_conn_limit, None);

    let sni = lookup(
      &auth,
      &login_req("alice", "acme_db", None, Some("acme.example.com")),
    )
    .await?;
    assert_eq!(sni.identity.tenant_name.as_str(), "acme");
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
    let auth = EmbedAuthLookup::new(engine.catalog.clone(), engine.dir.clone(), None);
    let err = lookup(&auth, &login_req("alice", "acme_db", Some("ghost"), None))
      .await
      .expect_err("unknown tenant must fail");
    assert_eq!(err.sqlstate(), "28000");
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
    let auth = EmbedAuthLookup::new(engine.catalog.clone(), engine.dir.clone(), Some("acme"));
    let cap_lookup = auth_lookup(capped.clone(), database.clone(), role.clone());
    let abort = AbortSource::new();
    let token = abort.token();
    let first = auth
      .acquire_conn_lease(&cap_lookup, TimeoutBudget::empty(), &token)
      .await
      .expect("first slot");
    let err = auth
      .acquire_conn_lease(&cap_lookup, TimeoutBudget::empty(), &token)
      .await
      .expect_err("the second slot exceeds the cap");
    assert!(matches!(err, BaseError::LimitExceeded(_)));
    auth.release_conn_lease(first).await.expect("release");
    assert!(
      auth
        .acquire_conn_lease(&cap_lookup, TimeoutBudget::empty(), &token)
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
    let auth = EmbedAuthLookup::new(engine.catalog.clone(), engine.dir.clone(), Some("acme"));
    let err = lookup(&auth, &login_req("grp", "acme_db", None, None))
      .await
      .expect_err("a group role cannot log in");
    assert_eq!(err.sqlstate(), "28000");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
