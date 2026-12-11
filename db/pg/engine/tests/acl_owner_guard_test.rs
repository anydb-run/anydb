//! Ownership enforcement for relation renames, schema moves, policies and
//! triggers: a non-owner must receive `42501`.

#[path = "support/pl_sql.rs"]
mod pl_sql;
mod support;

use std::rc::Rc;

use anydb_base::{EngineKind, TimeoutBudget, TimeoutCeiling};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, PgTenantAuth};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use pl_sql::{exec_all, exec_err};

type TestResult = Result<(), String>;

const _: () = {
  let _ = pl_sql::cell_str;
  let _ = pl_sql::sql::<()>;
};

const TENANT: &str = "rev07f3e3_owner_guard";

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

#[test]
fn non_owner_relation_policy_and_trigger_changes_are_rejected() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
    let (tenant, db, ..) = engine
      .seed(TENANT, "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| e.to_string())?;
    let auth = PgTenantAuth::new(Rc::clone(&engine), 0, Some(TENANT)).map_err(|e| e.to_string())?;
    let admin_id = login(&auth, "admin").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id);
    exec_all(
      &mut admin,
      r#"
      CREATE SCHEMA alt;
      CREATE ROLE owner_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE ROLE other_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT, CREATE ON DATABASE main_db TO owner_u, other_u;
      GRANT USAGE, CREATE ON SCHEMA public TO owner_u, other_u;
      CREATE FUNCTION trg_fn() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$;
      "#,
    )
    .await?;
    let _ = (tenant, db);

    let owner_id = login(&auth, "owner_u").await?;
    let mut owner = EmbedSqlSession::new(Rc::clone(&engine), owner_id);
    exec_all(
      &mut owner,
      r#"
      CREATE TABLE own_t (id int8 PRIMARY KEY, v text);
      CREATE VIEW own_v AS SELECT id FROM own_t;
      CREATE POLICY pol ON own_t USING (id > 0);
      CREATE TRIGGER own_trg BEFORE INSERT ON own_t
        FOR EACH ROW EXECUTE FUNCTION trg_fn();
      "#,
    )
    .await?;

    let other_id = login(&auth, "other_u").await?;
    let mut other = EmbedSqlSession::new(Rc::clone(&engine), other_id);
    for stmt in [
      "ALTER TABLE own_t RENAME TO own_t2",
      "ALTER TABLE own_t SET SCHEMA alt",
      "ALTER VIEW own_v RENAME TO own_v2",
      "DROP POLICY pol ON own_t",
      "DROP TRIGGER own_trg ON own_t",
    ] {
      assert_eq!(exec_err(&mut other, stmt).await?, "42501", "{stmt}");
    }

    // The owner keeps the capability the non-owner was denied.
    exec_all(&mut owner, "ALTER TABLE own_t RENAME TO own_t3").await?;
    Ok(())
  })
}
