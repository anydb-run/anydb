//! Ownership enforcement for relation renames, schema moves, policies and
//! triggers: a non-owner must receive `42501`.

#[path = "support/pl_sql.rs"]
mod pl_sql;
mod support;

use std::rc::Rc;

use anydb_base::{EngineKind, SchemaId, TimeoutBudget, TimeoutCeiling};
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

#[test]
fn drop_policy_and_trigger_resolve_a_schema_qualified_table() -> TestResult {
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
      CREATE SCHEMA policy_s;
      CREATE FUNCTION q_trg() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$;
      CREATE TABLE qt (id int8);
      CREATE POLICY q_pol ON qt USING (id > 0);
      CREATE TRIGGER q_trg_t BEFORE INSERT ON qt
        FOR EACH ROW EXECUTE FUNCTION q_trg();
      CREATE TABLE policy_s.qt (id int8);
      CREATE POLICY q_pol ON policy_s.qt USING (id > 0);
      CREATE TRIGGER q_trg_t BEFORE INSERT ON policy_s.qt
        FOR EACH ROW EXECUTE FUNCTION q_trg();
      "#,
    )
    .await?;

    // `public.qt` shadows the unqualified name, so only a schema-aware lookup
    // reaches the policy and trigger of `policy_s.qt`.
    exec_all(&mut admin, "DROP POLICY q_pol ON policy_s.qt").await?;
    {
      let dir = engine.probe().dir.borrow();
      let schema_id = dir
        .schema(tenant.tenant_id, db.db_id, "policy_s")
        .ok_or("policy_s missing")?
        .schema_id;
      let target = dir
        .table_in(tenant.tenant_id, db.db_id, schema_id, "qt")
        .ok_or("policy_s.qt missing")?;
      assert!(
        target.policy_li.is_empty(),
        "the schema-qualified DROP POLICY must remove the targeted policy"
      );
      let shadowed = dir
        .table_in(tenant.tenant_id, db.db_id, SchemaId::new(1), "qt")
        .ok_or("public.qt missing")?;
      assert_eq!(
        shadowed.policy_li.len(),
        1,
        "the same-named policy of public.qt must survive"
      );
    }
    exec_all(&mut admin, "DROP TRIGGER q_trg_t ON policy_s.qt").await?;
    assert_eq!(
      exec_err(&mut admin, "DROP TRIGGER q_trg_t ON policy_s.qt").await?,
      "42704",
      "the schema-qualified DROP TRIGGER must remove the targeted trigger"
    );
    assert_eq!(
      exec_err(&mut admin, "DROP POLICY q_pol ON policy_s.missing").await?,
      "42P01",
      "a missing policy table must be reported as an undefined table"
    );
    exec_all(
      &mut admin,
      "DROP POLICY IF EXISTS q_pol ON policy_s.missing",
    )
    .await?;
    // The shadowed trigger of `public.qt` is still live and drops on its own.
    exec_all(&mut admin, "DROP TRIGGER q_trg_t ON qt").await?;
    Ok(())
  })
}
