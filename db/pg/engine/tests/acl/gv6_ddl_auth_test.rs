//! Regression tests for P0 DDL authorization hardening (GV6_65/66/67/85/102/103).

use std::rc::Rc;

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgOrgAuth};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;
use pl_sql::exec_all;

use crate::{
  auth::login,
  statement as pl_sql,
  support::{self, MockEngine, MockSession},
};

type TestResult = Result<(), String>;

async fn setup_engine(
  org_name: &str,
  db_name: &str,
) -> Result<
  (
    Rc<MockEngine>,
    MockSession,
    PgOrgAuth<anydb_mock_kv::spi::ScopedMemKvStore, support::TestPlane>,
  ),
  String,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  let _seeded = engine
    .seed(org_name, db_name, "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let org_auth = PgOrgAuth::new(Rc::clone(&engine), Some(org_name));
  let admin = EmbedSqlSession::new(
    Rc::clone(&engine),
    login(&org_auth, org_name, "admin", db_name).await?,
  );
  Ok((engine, admin, org_auth))
}

async fn err_sqlstate(session: &mut MockSession, sql: &str) -> Result<String, String> {
  let abort = AbortSource::new();
  let token = abort.token();
  match session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await
  {
    Ok(_) => Err(format!("expected SQL error for: {sql}")),
    Err(diag) => Ok(diag.sqlstate.to_string()),
  }
}

#[test]
fn non_superuser_cannot_create_c_function_or_manage_extensions() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (engine, mut admin, org_auth) = setup_engine("gv6_c_ext_org", "main_db").await?;
    exec_all(
      &mut admin,
      "CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER;\
       CREATE SCHEMA alice_s AUTHORIZATION alice;\
       GRANT CONNECT, CREATE ON DATABASE main_db TO alice;\
       CREATE EXTENSION anydb_pgext SCHEMA alice_s;",
    )
    .await?;

    let mut alice = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&org_auth, "gv6_c_ext_org", "alice", "main_db").await?,
    );
    assert_eq!(
      err_sqlstate(
        &mut alice,
        "CREATE FUNCTION alice_s.evil(int) RETURNS int AS 'libc.so.6', 'getpid' LANGUAGE C",
      )
      .await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(&mut alice, "CREATE EXTENSION anydb_pgext SCHEMA alice_s").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(&mut alice, "ALTER EXTENSION anydb_pgext SET SCHEMA public").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(&mut alice, "ALTER EXTENSION anydb_pgext UPDATE TO '1.0'").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(&mut alice, "DROP EXTENSION anydb_pgext CASCADE").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(&mut alice, "DROP SCHEMA alice_s CASCADE").await?,
      "42501"
    );

    exec_all(&mut admin, "DROP EXTENSION anydb_pgext").await?;
    Ok(())
  }))
}

#[test]
fn create_database_enforces_template_and_owner_privileges() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (engine, mut admin, org_auth) = setup_engine("gv6_db_org", "ctl_db").await?;
    exec_all(
      &mut admin,
      "CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER CREATEDB;\
       CREATE ROLE target_grp NOLOGIN;\
       CREATE DATABASE secret_db;\
       CREATE DATABASE tpl_db IS_TEMPLATE true;",
    )
    .await?;

    let mut alice = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&org_auth, "gv6_db_org", "alice", "ctl_db").await?,
    );
    assert_eq!(
      err_sqlstate(&mut alice, "CREATE DATABASE stolen TEMPLATE secret_db").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(&mut alice, "CREATE DATABASE gift OWNER admin").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(&mut alice, "CREATE DATABASE gift_grp OWNER target_grp").await?,
      "42501"
    );
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .database(OrgId::new(admin.identity().tenant_id.get()), "stolen")
        .is_none()
    );

    exec_all(&mut alice, "CREATE DATABASE ok_from_tpl TEMPLATE tpl_db").await?;
    exec_all(&mut admin, "GRANT target_grp TO alice").await?;
    exec_all(&mut alice, "CREATE DATABASE ok_owned OWNER target_grp").await?;
    Ok(())
  }))
}

#[test]
fn pubsub_ddl_enforces_db_table_and_superuser_privileges() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (engine, mut admin, org_auth) = setup_engine("gv6_pub_org", "pub_db").await?;
    exec_all(
      &mut admin,
      "CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER;\
       CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER;\
       CREATE SCHEMA alice_s AUTHORIZATION alice;\
       CREATE SCHEMA bob_s AUTHORIZATION bob;\
       GRANT CONNECT ON DATABASE pub_db TO alice, bob;\
       CREATE TABLE bob_s.secret (id int PRIMARY KEY);\
       CREATE TABLE alice_s.own_t (id int PRIMARY KEY);\
       CREATE TABLE alice_s.own_t2 (id int PRIMARY KEY);\
       CREATE PUBLICATION bob_pub FOR TABLE bob_s.secret;\
       CREATE PUBLICATION all_pub FOR ALL TABLES;\
       CREATE SUBSCRIPTION admin_sub CONNECTION 'host=127.0.0.1 port=1 dbname=x' PUBLICATION all_pub WITH (enabled = false, connect = false, create_slot = false);",
    )
    .await?;

    let mut alice = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&org_auth, "gv6_pub_org", "alice", "pub_db").await?,
    );
    assert_eq!(
      err_sqlstate(&mut alice, "CREATE PUBLICATION p_all FOR ALL TABLES").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(&mut alice, "CREATE PUBLICATION p_own FOR TABLE alice_s.own_t").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(
        &mut alice,
        "CREATE SUBSCRIPTION s_evil CONNECTION 'host=127.0.0.1 port=1 dbname=x' PUBLICATION all_pub WITH (enabled = false, connect = false, create_slot = false)",
      )
      .await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(&mut alice, "ALTER SUBSCRIPTION admin_sub DISABLE").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(
        &mut alice,
        "ALTER SUBSCRIPTION admin_sub REFRESH PUBLICATION",
      )
      .await?,
      "42501"
    );

    exec_all(&mut admin, "GRANT CREATE ON DATABASE pub_db TO alice").await?;
    assert_eq!(
      err_sqlstate(&mut alice, "CREATE PUBLICATION p_steal FOR TABLE bob_s.secret").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(&mut alice, "ALTER PUBLICATION bob_pub ADD TABLE alice_s.own_t").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(&mut alice, "ALTER PUBLICATION all_pub RENAME TO all_pub2").await?,
      "42501"
    );

    exec_all(
      &mut alice,
      "CREATE PUBLICATION p_alice FOR TABLE alice_s.own_t;\
       ALTER PUBLICATION p_alice ADD TABLE alice_s.own_t2;",
    )
    .await?;
    Ok(())
  }))
}

#[test]
fn index_partition_like_reindex_and_matview_enforce_ownership() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (engine, mut admin, org_auth) = setup_engine("gv6_obj_org", "obj_db").await?;
    exec_all(
      &mut admin,
      "CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER;\
       CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER;\
       CREATE SCHEMA alice_s AUTHORIZATION alice;\
       CREATE SCHEMA bob_s AUTHORIZATION bob;\
       GRANT CONNECT ON DATABASE obj_db TO alice, bob;\
       CREATE TABLE bob_s.t (id int PRIMARY KEY, v text);\
       CREATE TABLE bob_s.pt (id int) PARTITION BY RANGE (id);\
       CREATE MATERIALIZED VIEW bob_s.mv AS SELECT id FROM bob_s.t;",
    )
    .await?;

    let mut alice = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&org_auth, "gv6_obj_org", "alice", "obj_db").await?,
    );
    assert_eq!(
      err_sqlstate(&mut alice, "CREATE INDEX evil_idx ON bob_s.t (v)").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(
        &mut alice,
        "CREATE TABLE alice_s.evil_p PARTITION OF bob_s.pt FOR VALUES FROM (0) TO (10)",
      )
      .await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(
        &mut alice,
        "CREATE TABLE alice_s.evil_copy (LIKE bob_s.t INCLUDING ALL)",
      )
      .await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(&mut alice, "REINDEX SCHEMA bob_s").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(&mut alice, "REINDEX DATABASE obj_db").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(&mut alice, "REINDEX SYSTEM obj_db").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(&mut alice, "REFRESH MATERIALIZED VIEW bob_s.mv").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(
        &mut alice,
        "REFRESH MATERIALIZED VIEW bob_s.mv WITH NO DATA",
      )
      .await?,
      "42501"
    );

    exec_all(
      &mut admin,
      "GRANT USAGE ON SCHEMA bob_s TO alice;\
       GRANT SELECT ON bob_s.t TO alice;\
       ALTER SCHEMA bob_s OWNER TO bob;\
       ALTER TABLE bob_s.t OWNER TO bob;\
       ALTER TABLE bob_s.pt OWNER TO bob;\
       ALTER TABLE bob_s.mv OWNER TO bob;",
    )
    .await?;
    exec_all(&mut alice, "CREATE TABLE alice_s.ok_copy (LIKE bob_s.t)").await?;

    let mut bob = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&org_auth, "gv6_obj_org", "bob", "obj_db").await?,
    );
    exec_all(
      &mut bob,
      "CREATE INDEX ok_idx ON bob_s.t (v);\
       CREATE TABLE bob_s.ok_p PARTITION OF bob_s.pt FOR VALUES FROM (0) TO (10);\
       REINDEX SCHEMA bob_s;\
       REFRESH MATERIALIZED VIEW bob_s.mv;",
    )
    .await?;
    Ok(())
  }))
}
