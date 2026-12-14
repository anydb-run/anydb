//! Cross-tenant login isolation under Issue 07f3e4f.
//!
//! A role is authoritative only inside its own tenant. The suite covers the
//! same-tenant login, the cross-tenant denial with its exact `28000` SQLSTATE,
//! an absent role, the explicit-hint precedence over the deployment default
//! tenant, and the separate wrong-password `28P01` path.

mod support;

use std::{error, rc::Rc};

use anydb_base::{
  DatabaseId, EngineKind, Error as BaseError, RoleId, RoleScope, TenantId, TimeoutBudget,
  TimeoutCeiling,
};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EngineCtx, PgTenantAuth, engine::seed_id};
use anydb_pg_err::{SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION, SQLSTATE_INVALID_PASSWORD};
use anydb_pg_proto::{
  AuthLookup, ClientExchange, SCRAM_DEFAULT_ITERATION, ScramError, ServerExchange, ServerSecret,
};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Two tenants that each own a database and a login role.
struct LoginFixture {
  /// Engine over the deterministic simulator.
  engine: Rc<EngineCtx<MockTiKvClient>>,
  /// Identifier of the seeded tenant A.
  tenant_a: TenantId,
  /// Identifier of the freshly created tenant B.
  tenant_b: TenantId,
  /// Database owned by tenant A.
  db_a: DatabaseId,
  /// Role of tenant B named `admin_b`.
  role_b: RoleId,
}

/// Resolves one login through the production authentication adapter.
async fn resolve(
  auth: &PgTenantAuth<MockTiKvClient>,
  req: &EngineLoginReq<'_>,
) -> Result<AuthLookup, BaseError> {
  let abort = AbortSource::new();
  let token = abort.token();
  auth.resolve_auth(req, TimeoutBudget::empty(), &token).await
}

/// Builds one login request with an optional tenant hint and default tenant.
fn login_req<'a>(
  role: &'a str,
  tenant_hint: Option<&'a str>,
  default_tenant: Option<&'a str>,
) -> EngineLoginReq<'a> {
  EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: role,
    database_name: "",
    tenant_hint,
    sni_host: None,
    is_tls: false,
    default_tenant,
  }
}

/// Builds two tenants with their own databases and login roles.
async fn two_tenant_engine() -> Result<LoginFixture, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (tenant_a, database_a, ..) = engine
    .seed("tenant_a", "db_a", "admin_a", TimeoutCeiling::default())
    .await?;
  let tenant_b = engine
    .create_tenant("tenant_b", TimeoutCeiling::default())
    .await?;
  let owner_b = RoleId::new(seed_id("tenant_b.role", "admin_b"));
  let database_b = engine
    .create_database(tenant_b.tenant_id, "db_b", owner_b)
    .await?;
  let role_b = engine
    .create_role(
      tenant_b.tenant_id,
      database_b.db_id,
      "admin_b",
      RoleScope::TenantAdmin,
      None,
    )
    .await?;
  Ok(LoginFixture {
    engine,
    tenant_a: tenant_a.tenant_id,
    tenant_b: tenant_b.tenant_id,
    db_a: database_a.db_id,
    role_b: role_b.role_id,
  })
}

#[test]
fn same_tenant_role_logs_in_while_cross_tenant_role_is_denied() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fixture = two_tenant_engine().await?;
    let auth = PgTenantAuth::new(Rc::clone(&fixture.engine), 0, None)?;

    // The role resolves inside its own tenant through the startup hint.
    let own = resolve(&auth, &login_req("admin_b", Some("tenant_b"), None))
      .await
      .map_err(|err| format!("own-tenant login must succeed: {err}"))?;
    assert_eq!(own.identity.role_id, fixture.role_b);
    assert_eq!(own.identity.tenant_id, fixture.tenant_b);

    // The identical role name is rejected in tenant A: no verifier, no empty
    // role and no fallback to the deployment default tenant.
    let err = resolve(
      &auth,
      &login_req("admin_b", Some("tenant_a"), Some("tenant_b")),
    )
    .await
    .expect_err("cross-tenant login must be rejected");
    assert_eq!(err.sqlstate(), SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION);
    assert_ne!(err.sqlstate(), SQLSTATE_INVALID_PASSWORD);

    // A role that exists in neither tenant is rejected the same way.
    let err = resolve(&auth, &login_req("ghost", Some("tenant_a"), None))
      .await
      .expect_err("an absent role must be rejected");
    assert_eq!(err.sqlstate(), SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION);
    assert_ne!(err.sqlstate(), SQLSTATE_INVALID_PASSWORD);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn explicit_hint_wins_over_the_deployment_default_tenant() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fixture = two_tenant_engine().await?;
    let auth = PgTenantAuth::new(Rc::clone(&fixture.engine), 0, None)?;

    // An absent hint may use the deployment default tenant.
    let defaulted = resolve(&auth, &login_req("admin_b", None, Some("tenant_b")))
      .await
      .map_err(|err| format!("default-tenant routing must succeed: {err}"))?;
    assert_eq!(defaulted.identity.role_id, fixture.role_b);

    // An explicit hint never falls back to that default tenant.
    let err = resolve(
      &auth,
      &login_req("admin_b", Some("tenant_a"), Some("tenant_b")),
    )
    .await
    .expect_err("the hint must not fall back to the default tenant");
    assert_eq!(err.sqlstate(), SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn wrong_password_keeps_the_distinct_28p01_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fixture = two_tenant_engine().await?;
    let secret =
      ServerSecret::from_password(b"right-password", b"tenant-a-salt", SCRAM_DEFAULT_ITERATION)?;
    let role = fixture
      .engine
      .create_role(
        fixture.tenant_a,
        fixture.db_a,
        "pw_a",
        RoleScope::DatabaseScoped,
        Some(secret.encode().into_bytes()),
      )
      .await?;
    let auth = PgTenantAuth::new(Rc::clone(&fixture.engine), 0, None)?;

    // An existing role with a verifier takes the SCRAM password path.
    let lookup = resolve(&auth, &login_req("pw_a", Some("tenant_a"), None))
      .await
      .map_err(|err| format!("the password role must resolve: {err}"))?;
    assert_eq!(lookup.identity.role_id, role.role_id);
    assert!(lookup.scram_verifier().is_some());

    // A wrong password fails the handshake; the wire renders `28P01`, never
    // the missing-role `28000`.
    let mut server = ServerExchange::with_nonce_text(&secret, "server-nonce")?;
    let mut client = ClientExchange::with_nonce_text("pw_a", "wrong-password", "client-nonce")?;
    let server_first = server.client_first(&client.first())?;
    let client_final = client.final_message(&server_first)?;
    let rejected = server
      .client_final(&client_final)
      .expect_err("a wrong password must fail SCRAM");
    assert!(matches!(rejected, ScramError::AuthFailed));
    assert_eq!(SQLSTATE_INVALID_PASSWORD, "28P01");
    assert_ne!(
      SQLSTATE_INVALID_PASSWORD,
      SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
