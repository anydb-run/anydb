//! Regression tests for P0 DDL authorization hardening (GV6_65/66/67/85/102/103).

use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgOrgAuth};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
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
    PgOrgAuth<ScopedMemKvStore, support::TestPlane>,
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
       GRANT anydb_tenant_admin TO alice;\
       GRANT CONNECT ON DATABASE ctl_db TO alice;\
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
        .database(OrgId::new(admin.auth().tenant_id.get()), "stolen")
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
       CREATE PUBLICATION bob_pub FOR TABLE bob_s.secret;\
       CREATE PUBLICATION all_pub FOR ALL TABLES;\
       CREATE SUBSCRIPTION admin_sub CONNECTION 'host=127.0.0.1 port=1 dbname=x' PUBLICATION all_pub WITH (enabled = false, connect = false, create_slot = false);",
    )
    .await?;

    let mut alice = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&org_auth, "gv6_pub_org", "alice", "pub_db").await?,
    );
    exec_all(
      &mut alice,
      "CREATE TABLE alice_s.own_t (id int PRIMARY KEY);\
       CREATE TABLE alice_s.own_t2 (id int PRIMARY KEY);",
    )
    .await?;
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

async fn query_rows(session: &mut MockSession, sql: &str) -> Result<Vec<Vec<String>>, String> {
  let abort = AbortSource::new();
  let token = abort.token();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let mut rows = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        rows.push(
          row
            .iter()
            .map(|c| {
              c.as_deref()
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .unwrap_or_default()
            })
            .collect(),
        );
      }
    }
  }
  Ok(rows)
}

#[test]
fn gv6_09_databases_predefined_roles_and_routines_use_monotonic_and_static_oids() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (_engine, mut admin, _org_auth) = setup_engine("gv6_oid_org", "main_db").await?;

    let role_rows = query_rows(
      &mut admin,
      "SELECT rolname, oid::int8 FROM pg_roles \
       WHERE rolname IN ('anydb_cluster_admin', 'anydb_tenant_admin') \
       ORDER BY rolname",
    )
    .await?;
    assert_eq!(role_rows.len(), 2);
    let cluster_oid: u32 = role_rows[0][1].parse().map_err(|e| format!("{e}"))?;
    let tenant_oid: u32 = role_rows[1][1].parse().map_err(|e| format!("{e}"))?;
    assert!(cluster_oid < 16_384 && tenant_oid < 16_384);
    assert_ne!(cluster_oid, tenant_oid);

    exec_all(
      &mut admin,
      "CREATE DATABASE oid_db_one;\
       CREATE DATABASE oid_db_two;",
    )
    .await?;
    let db_rows = query_rows(
      &mut admin,
      "SELECT datname, oid::int8 FROM pg_database \
       WHERE datname IN ('oid_db_one', 'oid_db_two') \
       ORDER BY datname",
    )
    .await?;
    assert_eq!(db_rows.len(), 2);
    let oid_one: u32 = db_rows[0][1].parse().map_err(|e| format!("{e}"))?;
    let oid_two: u32 = db_rows[1][1].parse().map_err(|e| format!("{e}"))?;
    assert!(oid_one >= 16_384);
    assert!(
      oid_two > oid_one,
      "database OIDs must allocate monotonically"
    );

    exec_all(
      &mut admin,
      "CREATE TABLE trg_t (id int8 PRIMARY KEY);\
       CREATE FUNCTION fn_sql(x int4) RETURNS int4 AS 'SELECT x + 1' LANGUAGE SQL;\
       CREATE FUNCTION fn_trg() RETURNS trigger AS $$ BEGIN RETURN NEW; END; $$ LANGUAGE plpgsql;\
       CREATE TRIGGER t_bi BEFORE INSERT ON trg_t FOR EACH ROW EXECUTE FUNCTION fn_trg();",
    )
    .await?;
    let proc_rows = query_rows(
      &mut admin,
      "SELECT proname, oid::int8 FROM pg_proc \
       WHERE proname IN ('fn_sql', 'fn_trg') \
       ORDER BY proname",
    )
    .await?;
    assert_eq!(proc_rows.len(), 2);
    let fn_sql_oid: u32 = proc_rows[0][1].parse().map_err(|e| format!("{e}"))?;
    let fn_trg_oid: u32 = proc_rows[1][1].parse().map_err(|e| format!("{e}"))?;
    assert!(fn_sql_oid >= 16_384 && fn_trg_oid >= 16_384 && fn_sql_oid != fn_trg_oid);

    let trg_rows = query_rows(
      &mut admin,
      "SELECT tgfoid::int8 FROM pg_trigger WHERE tgname = 't_bi'",
    )
    .await?;
    assert_eq!(trg_rows.len(), 1);
    let tgfoid: u32 = trg_rows[0][0].parse().map_err(|e| format!("{e}"))?;
    assert_eq!(tgfoid, fn_trg_oid);
    Ok(())
  }))
}

#[test]
fn gv6_106_alter_role_nosuperuser_clears_cap_mask_and_tenant_grant() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (engine, mut admin, org_auth) = setup_engine("gv6_106_org", "main_db").await?;
    exec_all(
      &mut admin,
      "CREATE ROLE ops SUPERUSER LOGIN PASSWORD 'p';\
       CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER CREATEDB;\
       CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER;\
       GRANT CONNECT ON DATABASE main_db TO ops, bob;\
       GRANT anydb_tenant_admin TO bob;\
       ALTER ROLE bob WITH CONNECTION LIMIT 5;\
       ALTER ROLE ops NOSUPERUSER;",
    )
    .await?;

    let mut ops = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&org_auth, "gv6_106_org", "ops", "main_db").await?,
    );
    assert_eq!(
      err_sqlstate(&mut ops, "CREATE DATABASE ops_evil_db").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(&mut ops, "CREATE ROLE ops_evil_role").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(&mut ops, "GRANT anydb_tenant_admin TO alice").await?,
      "42501"
    );

    // Explicit predefined tenant_admin grant on bob survives non-superuser ALTER ROLE.
    let mut bob = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&org_auth, "gv6_106_org", "bob", "main_db").await?,
    );
    exec_all(&mut bob, "CREATE DATABASE bob_admin_db").await?;
    Ok(())
  }))
}

#[test]
fn gv6_107_alter_owner_to_requires_new_owner_schema_and_db_create() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (engine, mut admin, org_auth) = setup_engine("gv6_107_org", "main_db").await?;
    exec_all(
      &mut admin,
      "CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER;\
       CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER;\
       GRANT bob TO alice;\
       CREATE SCHEMA alice_s AUTHORIZATION alice;\
       GRANT CONNECT ON DATABASE main_db TO alice, bob;",
    )
    .await?;

    let mut alice = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&org_auth, "gv6_107_org", "alice", "main_db").await?,
    );
    exec_all(
      &mut alice,
      "CREATE TABLE alice_s.t (id int8);\
       CREATE VIEW alice_s.v AS SELECT id FROM alice_s.t;\
       CREATE SEQUENCE alice_s.seq;\
       CREATE FUNCTION alice_s.fn(x int4) RETURNS int4 AS 'SELECT x' LANGUAGE SQL;",
    )
    .await?;
    for sql in [
      "ALTER TABLE alice_s.t OWNER TO bob",
      "ALTER VIEW alice_s.v OWNER TO bob",
      "ALTER SEQUENCE alice_s.seq OWNER TO bob",
      "ALTER FUNCTION alice_s.fn(int4) OWNER TO bob",
      "ALTER SCHEMA alice_s OWNER TO bob",
    ] {
      assert_eq!(err_sqlstate(&mut alice, sql).await?, "42501", "{sql}");
    }

    exec_all(
      &mut admin,
      "GRANT CREATE ON SCHEMA alice_s TO bob;\
       GRANT CREATE ON DATABASE main_db TO bob;",
    )
    .await?;
    exec_all(
      &mut alice,
      "ALTER TABLE alice_s.t OWNER TO bob;\
       ALTER VIEW alice_s.v OWNER TO bob;\
       ALTER SEQUENCE alice_s.seq OWNER TO bob;\
       ALTER FUNCTION alice_s.fn(int4) OWNER TO bob;\
       ALTER SCHEMA alice_s OWNER TO bob;",
    )
    .await?;
    Ok(())
  }))
}

#[test]
fn gv6_123_create_or_replace_view_checks_live_owner_on_stale_dir_and_rejects_matview() -> TestResult
{
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (engine, mut admin, org_auth) = setup_engine("gv6_123_org", "main_db").await?;
    exec_all(
      &mut admin,
      "CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER;\
       CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER;\
       CREATE SCHEMA s AUTHORIZATION alice;\
       GRANT CONNECT ON DATABASE main_db TO alice, bob;\
       GRANT USAGE, CREATE ON SCHEMA s TO bob;",
    )
    .await?;

    let mut alice = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&org_auth, "gv6_123_org", "alice", "main_db").await?,
    );
    exec_all(
      &mut alice,
      "CREATE VIEW s.v AS SELECT 1 AS x;\
       CREATE MATERIALIZED VIEW s.mv AS SELECT 10 AS x;",
    )
    .await?;

    // Evict local directory entries to simulate a stale peer node cache.
    let auth_a = login(&org_auth, "gv6_123_org", "alice", "main_db").await?;
    let org_id = OrgId::new(auth_a.tenant_id.get());
    let db_id = DatabaseId::new(auth_a.db_id.get());
    let sid = engine
      .probe()
      .dir
      .borrow()
      .schema(org_id, db_id, "s")
      .ok_or("missing s schema")?
      .schema_id;
    let _ = engine
      .probe()
      .dir
      .borrow_mut()
      .drop_view_in(org_id, db_id, sid, "v");
    let _ = engine
      .probe()
      .dir
      .borrow_mut()
      .drop_view_in(org_id, db_id, sid, "mv");

    let mut bob = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&org_auth, "gv6_123_org", "bob", "main_db").await?,
    );
    assert_eq!(
      err_sqlstate(&mut bob, "CREATE OR REPLACE VIEW s.v AS SELECT 2 AS x").await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(&mut alice, "CREATE OR REPLACE VIEW s.mv AS SELECT 2 AS x").await?,
      "42809"
    );

    // Owner alice still succeeds on stale cache without overwriting owner.
    exec_all(&mut alice, "CREATE OR REPLACE VIEW s.v AS SELECT 3 AS x").await?;
    let rows = query_rows(&mut alice, "SELECT x FROM s.v").await?;
    assert_eq!(rows, vec![vec![String::from("3")]]);
    let owner_rows = query_rows(
      &mut alice,
      "SELECT viewowner FROM pg_views WHERE schemaname = 's' AND viewname = 'v'",
    )
    .await?;
    assert_eq!(owner_rows, vec![vec![String::from("alice")]]);
    Ok(())
  }))
}

#[test]
fn gv6_108_drop_owned_by_and_cascade_schema_enforce_child_ownership() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (engine, mut admin, org_auth) = setup_engine("gv6_108_org", "main_db").await?;
    exec_all(
      &mut admin,
      "CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER;\
       CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER;\
       CREATE SCHEMA s_alice AUTHORIZATION alice;\
       CREATE SCHEMA s_bob AUTHORIZATION bob;\
       GRANT CONNECT, CREATE ON DATABASE main_db TO alice, bob;\
       GRANT USAGE ON SCHEMA s_alice TO bob;\
       GRANT USAGE ON SCHEMA s_bob TO alice;\
       CREATE TABLE s_alice.p (id int) PARTITION BY RANGE (id);\
       CREATE TABLE s_bob.c_bob PARTITION OF s_alice.p FOR VALUES FROM (0) TO (10);\
       ALTER TABLE s_alice.p OWNER TO alice;\
       ALTER TABLE s_bob.c_bob OWNER TO bob;\
       CREATE TYPE s_alice.bob_enum AS ENUM ('a', 'b');\
       ALTER TYPE s_alice.bob_enum OWNER TO bob;\
       CREATE TABLE s_alice.alice_tbl (id int);\
       ALTER TABLE s_alice.alice_tbl OWNER TO alice;",
    )
    .await?;

    let mut alice = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&org_auth, "gv6_108_org", "alice", "main_db").await?,
    );
    // DROP SCHEMA s_alice CASCADE must refuse because s_alice.p has cross-schema child s_bob.c_bob owned by bob,
    // and must also refuse because s_alice contains bob's enum.
    assert_eq!(
      err_sqlstate(&mut alice, "DROP SCHEMA s_alice CASCADE").await?,
      "42501"
    );
    // DROP OWNED BY alice must fail on s_alice.p whose child is owned by bob and preserve s_bob.c_bob and bob_enum.
    assert_eq!(
      err_sqlstate(&mut admin, "DROP OWNED BY alice").await?,
      "42501"
    );
    assert_eq!(
      query_rows(&mut admin, "SELECT count(*) FROM s_bob.c_bob").await?,
      vec![vec![String::from("0")]]
    );
    assert_eq!(
      query_rows(
        &mut admin,
        "SELECT enumlabel FROM pg_enum e JOIN pg_type t ON e.enumtypid = t.oid WHERE t.typname = 'bob_enum' ORDER BY enumsortorder",
      )
      .await?,
      vec![vec![String::from("a")], vec![String::from("b")]]
    );
    Ok(())
  }))
}

#[test]
fn gv6_124_alter_view_rejects_missing_and_unsupported_actions() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (_engine, mut admin, _org_auth) = setup_engine("gv6_124_org", "main_db").await?;
    exec_all(&mut admin, "CREATE VIEW v1 AS SELECT 1 AS x").await?;
    assert_eq!(
      err_sqlstate(&mut admin, "ALTER VIEW missing_v RENAME TO v2").await?,
      "42P01"
    );
    assert_eq!(
      err_sqlstate(&mut admin, "ALTER VIEW v1 RENAME COLUMN x TO y").await?,
      "0A000"
    );
    assert_eq!(
      err_sqlstate(&mut admin, "ALTER VIEW v1 ALTER COLUMN x SET DEFAULT 2").await?,
      "0A000"
    );
    assert_eq!(
      query_rows(&mut admin, "SELECT x FROM v1").await?,
      vec![vec![String::from("1")]]
    );
    Ok(())
  }))
}

#[test]
fn gv7_80_96_and_6_119_routine_overload_dotted_schema_and_alter_seq_as() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (_engine, mut admin, _org_auth) = setup_engine("gv7_80_96_org", "main_db").await?;
    exec_all(
      &mut admin,
      "CREATE TYPE enum_a AS ENUM ('a');\
       CREATE TYPE enum_b AS ENUM ('b');\
       CREATE FUNCTION ov_enum(x enum_a) RETURNS text LANGUAGE sql AS $$ SELECT 'is_a' $$;\
       CREATE FUNCTION ov_enum(x enum_b) RETURNS text LANGUAGE sql AS $$ SELECT 'is_b' $$;\
       DROP FUNCTION ov_enum(enum_a);",
    )
    .await?;
    // `ov_enum(enum_b)` must survive `DROP FUNCTION ov_enum(enum_a)`.
    assert_eq!(
      query_rows(
        &mut admin,
        "SELECT proname FROM pg_proc WHERE proname = 'ov_enum'",
      )
      .await?,
      vec![vec![String::from("ov_enum")]]
    );

    // GV7_96: dotted schema name `"a.b"` keeps its exact schema boundary.
    exec_all(
      &mut admin,
      "CREATE SCHEMA \"a.b\";\
       CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER;\
       GRANT USAGE, CREATE ON SCHEMA \"a.b\" TO bob;\
       CREATE FUNCTION \"a.b\".dotted_fn() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 42; END $$;",
    )
    .await?;
    assert_eq!(
      query_rows(
        &mut admin,
        "SELECT n.nspname FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE p.proname = 'dotted_fn'",
      )
      .await?,
      vec![vec![String::from("a.b")]]
    );
    exec_all(&mut admin, "ALTER FUNCTION \"a.b\".dotted_fn() OWNER TO bob").await?;
    exec_all(&mut admin, "DROP FUNCTION \"a.b\".dotted_fn()").await?;

    // GV6_119: `ALTER SEQUENCE ... AS <type>` explicitly returns 0A000.
    exec_all(&mut admin, "CREATE SEQUENCE seq_as_t").await?;
    assert_eq!(
      err_sqlstate(&mut admin, "ALTER SEQUENCE seq_as_t AS smallint").await?,
      "0A000"
    );
    Ok(())
  }))
}
