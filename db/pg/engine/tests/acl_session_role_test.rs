//! Session role transitions: the login `BYPASSRLS` baseline survives a startup
//! role, and `SET LOCAL ROLE` rollback keeps `SHOW role` consistent.

#[path = "support/pl_sql.rs"]
mod pl_sql;
mod support;

use std::rc::Rc;

use anydb_base::{EngineKind, TimeoutBudget, TimeoutCeiling};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, PgTenantAuth};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use pl_sql::{cell_str, exec_all};

type TestResult = Result<(), String>;

const _: () = {
  let _ = pl_sql::exec_err;
  let _ = pl_sql::sql::<()>;
};

const TENANT: &str = "rev07f3e3_session_role";

async fn login(auth: &PgTenantAuth<MockTiKvClient>, role: &str) -> Result<SessionIdentity, String> {
  let abort = AbortSource::new();
  let req = EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: role,
    database_name: "main_db",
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

type Fixture = (
  Rc<EngineCtx<MockTiKvClient>>,
  EmbedSqlSession<MockTiKvClient>,
  PgTenantAuth<MockTiKvClient>,
);

async fn build() -> Result<Fixture, String> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  engine
    .seed(TENANT, "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth = PgTenantAuth::new(Rc::clone(&engine), 0, Some(TENANT)).map_err(|e| e.to_string())?;
  let admin_id = login(&auth, "admin").await?;
  let admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id);
  Ok((engine, admin, auth))
}

#[test]
fn reset_role_and_set_role_none_drop_the_startup_bypass() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let (engine, mut admin, auth) = build().await?;
    exec_all(
      &mut admin,
      r#"
      CREATE TABLE rls_t (id int8 PRIMARY KEY);
      INSERT INTO rls_t VALUES (1), (2), (3);
      ALTER TABLE rls_t ENABLE ROW LEVEL SECURITY;
      CREATE POLICY p_sel ON rls_t FOR SELECT USING (id > 1);
      CREATE ROLE bp BYPASSRLS NOLOGIN;
      CREATE ROLE sess_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO sess_u;
      GRANT USAGE ON SCHEMA public TO sess_u;
      GRANT SELECT ON rls_t TO bp;
      GRANT bp TO sess_u;
      ALTER ROLE sess_u SET role = bp;
      "#,
    )
    .await?;

    let sess_id = login(&auth, "sess_u").await?;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), sess_id);
    // The startup role bypasses RLS and sees every row.
    assert_eq!(
      cell_str(&mut sess, "SELECT count(*) FROM rls_t")
        .await?
        .as_deref(),
      Some("3")
    );
    exec_all(&mut sess, "SET ROLE NONE").await?;
    assert_eq!(
      cell_str(&mut sess, "SELECT current_user").await?.as_deref(),
      Some("sess_u")
    );
    assert_eq!(
      cell_str(&mut sess, "SELECT count(*) FROM rls_t")
        .await?
        .as_deref(),
      Some("2"),
      "SET ROLE NONE must restore the login role's row-security visibility"
    );

    exec_all(&mut sess, "SET ROLE bp").await?;
    assert_eq!(
      cell_str(&mut sess, "SELECT count(*) FROM rls_t")
        .await?
        .as_deref(),
      Some("3")
    );
    exec_all(&mut sess, "RESET ROLE").await?;
    assert_eq!(
      cell_str(&mut sess, "SELECT count(*) FROM rls_t")
        .await?
        .as_deref(),
      Some("2"),
      "RESET ROLE must fall back to the login role's BYPASSRLS privilege"
    );
    Ok(())
  })
}

#[test]
fn set_local_role_rollback_restores_show_role() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let (_engine, mut admin, _auth) = build().await?;
    exec_all(&mut admin, "CREATE ROLE local_r NOLOGIN").await?;
    exec_all(&mut admin, "BEGIN").await?;
    exec_all(&mut admin, "SET LOCAL ROLE local_r").await?;
    assert_eq!(
      cell_str(&mut admin, "SHOW role").await?.as_deref(),
      Some("local_r")
    );
    exec_all(&mut admin, "ROLLBACK").await?;
    assert_eq!(
      cell_str(&mut admin, "SHOW role").await?.as_deref(),
      Some(""),
      "ROLLBACK must restore the previous SHOW role value"
    );
    assert_eq!(
      cell_str(&mut admin, "SELECT current_user")
        .await?
        .as_deref(),
      Some("admin")
    );
    Ok(())
  })
}
