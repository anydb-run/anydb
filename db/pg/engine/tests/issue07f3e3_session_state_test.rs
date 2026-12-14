//! Regression coverage for the precise session-open SQLSTATE mapping of
//! Issue 07f3e3: missing databases, disabled logins and closed databases must
//! never collapse into an administrative shutdown.

mod support;

use std::{rc::Rc, time::Instant};

use anydb_base::{DatabaseId, EngineKind, TimeoutBudget, TimeoutCeiling};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, PgTenantAuth};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), String>;

async fn exec(session: &mut EmbedSqlSession<MockTiKvClient>, sql: &str) -> Result<(), String> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}

const TENANT: &str = "rev07f3e3_state";

async fn login(
  auth: &PgTenantAuth<MockTiKvClient>,
  role: &str,
  db: &str,
) -> Result<SessionIdentity, String> {
  let abort = AbortSource::new();
  let req = EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: role,
    database_name: db,
    tenant_hint: Some(TENANT),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(TENANT),
  };
  auth
    .resolve_auth(&req, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|lookup| lookup.identity)
    .map_err(|err| format!("{err:?}"))
}

async fn build() -> Result<(Rc<EngineCtx<MockTiKvClient>>, PgTenantAuth<MockTiKvClient>), String> {
  let cfg = AnyDbConfig::default();
  let engine = Rc::new(support::mock_engine(&cfg).map_err(|err| err.to_string())?);
  engine
    .seed(TENANT, "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|err| err.to_string())?;
  let auth =
    PgTenantAuth::new(Rc::clone(&engine), 0, Some(TENANT)).map_err(|err| err.to_string())?;
  Ok((engine, auth))
}

#[test]
fn validate_session_access_reports_exact_sqlstate() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let (engine, auth) = build().await?;
    let admin_id = login(&auth, "admin", "main_db").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id);
    exec(
      &mut admin,
      r#"
      CREATE ROLE gate_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO gate_u;
      "#,
    )
    .await?;
    let gate_id = login(&auth, "gate_u", "main_db").await?;
    engine
      .validate_session_access(&gate_id, false, TimeoutBudget::empty())
      .await
      .map_err(|diag| diag.message.to_string())?;

    let mut missing = gate_id.clone();
    missing.db_id = DatabaseId::new(9_999);
    let diag = engine
      .validate_session_access(&missing, false, TimeoutBudget::empty())
      .await
      .expect_err("a missing database must be rejected");
    assert_eq!(diag.sqlstate, "3D000");

    // An expired budget faults the first catalog read. The KV timeout class
    // must pass through instead of collapsing into an internal error.
    engine.mark_db_stale(gate_id.tenant_id, gate_id.db_id, 0, None);
    let expired = TimeoutBudget::new(Some(Instant::now()), None, None);
    let diag = engine
      .validate_session_access(&gate_id, false, expired)
      .await
      .expect_err("an expired budget must surface the KV timeout");
    assert_eq!(diag.sqlstate, "57014");

    exec(&mut admin, "ALTER ROLE gate_u NOLOGIN").await?;
    let diag = engine
      .validate_session_access(&gate_id, false, TimeoutBudget::empty())
      .await
      .expect_err("a disabled login must be rejected");
    assert_eq!(diag.sqlstate, "28000");

    exec(&mut admin, "ALTER ROLE gate_u LOGIN").await?;
    exec(
      &mut admin,
      "ALTER DATABASE main_db ALLOW_CONNECTIONS = false",
    )
    .await?;
    let diag = engine
      .validate_session_access(&gate_id, false, TimeoutBudget::empty())
      .await
      .expect_err("a database refusing connections must be rejected");
    assert_eq!(diag.sqlstate, "55000");
    Ok::<(), String>(())
  })
}

#[test]
fn startup_role_missing_and_database_scope_report_exact_sqlstate() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let (engine, auth) = build().await?;
    let admin_id = login(&auth, "admin", "main_db").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id);
    exec(
      &mut admin,
      r#"
      CREATE DATABASE db_a;
      CREATE DATABASE db_b;
      CREATE ROLE gone_r NOLOGIN;
      CREATE ROLE scope_r NOLOGIN;
      CREATE ROLE miss_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE ROLE scope_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      ALTER DATABASE db_b OWNER TO scope_u;
      GRANT CONNECT ON DATABASE main_db TO miss_u;
      GRANT CONNECT ON DATABASE db_a TO scope_r, scope_u;
      GRANT gone_r TO miss_u;
      GRANT scope_r TO scope_u;
      ALTER ROLE miss_u SET role = gone_r;
      ALTER ROLE scope_u SET role = scope_r;
      "#,
    )
    .await?;

    // Capture both identities while every referenced role still exists.
    let miss_id = login(&auth, "miss_u", "main_db").await?;
    let scope_id = login(&auth, "scope_u", "db_a").await?;
    exec(&mut admin, "DROP ROLE gone_r").await?;
    let diag = engine
      .validate_session_access(&miss_id, false, TimeoutBudget::empty())
      .await
      .expect_err("a missing startup role must be rejected");
    assert_eq!(diag.sqlstate, "42704");

    // The configured startup role is bound to `db_a`; opening `db_b` must
    // report the database-scope conflict instead of silently staying on the
    // login role.
    let db_b_id = engine
      .probe()
      .dir
      .borrow()
      .database(miss_id.tenant_id, "db_b")
      .ok_or("db_b missing")?;
    let mut in_b = scope_id;
    in_b.db_id = db_b_id;
    let diag = engine
      .validate_session_access(&in_b, false, TimeoutBudget::empty())
      .await
      .expect_err("a database-scoped startup role must be rejected");
    assert_eq!(diag.sqlstate, "22023");
    Ok::<(), String>(())
  })
}
