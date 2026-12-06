//! Two independent `EngineCtx` nodes sharing one `MockCluster`.
//!
//! Each node owns its own catalog cache, Tier-2 state and transaction
//! coordinator; the only shared resource is the storage cluster. The tests
//! exercise distributed DDL convergence and rollback across that boundary.

use std::{collections::BTreeSet, error, rc::Rc, thread::Builder, time::Instant};

use anydb::{AnyDbConfig, EmbedSqlSession, EngineCtx, QueryOutcome, auth::auth_lookup, own_output};
use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_err::PgDiag;
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Stack size for the SQL execution chain in debug builds.
const TEST_STACK: usize = 16 * 1024 * 1024;

fn on_test_stack<F>(body: F) -> TestResult
where
  F: FnOnce() -> Result<(), String> + Send + 'static,
{
  Builder::new()
    .stack_size(TEST_STACK)
    .spawn(body)?
    .join()
    .map_err(|_| String::from("test thread panicked"))?
    .map_err(Into::into)
}

async fn try_exec(session: &mut EmbedSqlSession, query: &str) -> Result<QueryOutcome, Box<PgDiag>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let budget = session.budget_at(Instant::now());
  let out_li = session.execute_simple(query, budget, &token).await?;
  Ok(
    out_li
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, own_output),
  )
}

async fn exec(
  session: &mut EmbedSqlSession,
  query: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  try_exec(session, query)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn scalar(res: &QueryOutcome) -> String {
  res
    .row_li
    .first()
    .and_then(|row| row.first())
    .and_then(|cell| cell.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

fn row_text(res: &QueryOutcome) -> Vec<String> {
  res
    .row_li
    .first()
    .map(|row| {
      row
        .iter()
        .map(|cell| {
          cell
            .as_deref()
            .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
        })
        .collect()
    })
    .unwrap_or_default()
}

#[test]
fn two_nodes_converge_on_ddl_and_respect_rollback() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("multi_t", "multi_db", "multi_u", TimeoutCeiling::default())
        .await?;
      // A second independent node over the same MockCluster.
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      assert_ne!(node_a.node_id, node_b.node_id, "node ids must be unique");
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);

      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(
        &mut sess_a,
        "CREATE TABLE shared_rows (id int8 PRIMARY KEY, label text)",
      )
      .await?;
      // The other node only learns about the DDL through the catalog snapshot.
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);

      exec(
        &mut sess_b,
        "INSERT INTO shared_rows (id, label) VALUES (1, 'from-b')",
      )
      .await?;
      let cnt = scalar(&exec(&mut sess_a, "SELECT count(*) FROM shared_rows").await?);
      assert_eq!(cnt, "1");

      // An aborted transaction on node B leaves no row visible on node A.
      exec(&mut sess_b, "BEGIN").await?;
      exec(
        &mut sess_b,
        "INSERT INTO shared_rows (id, label) VALUES (2, 'rolled-back')",
      )
      .await?;
      exec(&mut sess_b, "ROLLBACK").await?;
      let cnt = scalar(&exec(&mut sess_a, "SELECT count(*) FROM shared_rows").await?);
      assert_eq!(cnt, "1");

      // A committed row becomes visible to the other node.
      exec(&mut sess_b, "BEGIN").await?;
      exec(
        &mut sess_b,
        "INSERT INTO shared_rows (id, label) VALUES (3, 'committed')",
      )
      .await?;
      exec(&mut sess_b, "COMMIT").await?;
      let cnt = scalar(&exec(&mut sess_a, "SELECT count(*) FROM shared_rows").await?);
      assert_eq!(cnt, "2");

      // Node A creates another table; node B converges and writes into it.
      exec(
        &mut sess_a,
        "CREATE TABLE converged (id int8 PRIMARY KEY, v text)",
      )
      .await?;
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);
      exec(
        &mut sess_b,
        "INSERT INTO converged (id, v) VALUES (7, 'ok')",
      )
      .await?;
      let cnt = scalar(&exec(&mut sess_a, "SELECT count(*) FROM converged").await?);
      assert_eq!(cnt, "1");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn two_node_concurrent_ddl_and_autoid_disjoint() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("conc_t", "conc_db", "conc_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      assert_ne!(node_a.node_id, node_b.node_id, "node ids must be unique");
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);

      let auth = auth_lookup(tenant, db, role).identity.clone();
      let tenant_id = auth.tenant_id;
      let db_id = auth.db_id;
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(
        &mut sess_a,
        "CREATE TABLE shared_nopk (node text, seq_no int8)",
      )
      .await?;
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);

      // Node A creates its full set of objects before Node B reloads.
      exec(&mut sess_a, "CREATE SCHEMA sa").await?;
      exec(
        &mut sess_a,
        "CREATE TABLE sa.tbl_a (id int8 PRIMARY KEY, val text)",
      )
      .await?;
      exec(&mut sess_a, "CREATE TABLE sa.nopk_a (tag text)").await?;
      exec(&mut sess_a, "CREATE VIEW sa.view_a AS SELECT 10 AS v").await?;
      exec(&mut sess_a, "CREATE SEQUENCE sa.seq_a START 100").await?;
      exec(&mut sess_a, "CREATE TYPE sa.enum_a AS ENUM ('alpha', 'beta')").await?;
      exec(&mut sess_a, "ALTER TABLE sa.tbl_a ENABLE ROW LEVEL SECURITY").await?;
      exec(
        &mut sess_a,
        "CREATE POLICY pol_a ON sa.tbl_a FOR SELECT USING (id > 0)",
      )
      .await?;
      exec(
        &mut sess_a,
        "CREATE FUNCTION fn_sql_a(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x + 1'",
      )
      .await?;
      exec(
        &mut sess_a,
        "CREATE FUNCTION trg_fn_a() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO sa.nopk_a (tag) VALUES ('from_a'); RETURN NEW; END $$",
      )
      .await?;
      exec(
        &mut sess_a,
        "CREATE TRIGGER trig_a AFTER INSERT ON sa.tbl_a FOR EACH STATEMENT EXECUTE FUNCTION trg_fn_a()",
      )
      .await?;

      // Node B concurrently creates distinct objects without reloading first.
      exec(&mut sess_b, "CREATE SCHEMA sb").await?;
      exec(
        &mut sess_b,
        "CREATE TABLE sb.tbl_b (id int8 PRIMARY KEY, val text)",
      )
      .await?;
      exec(&mut sess_b, "CREATE TABLE sb.nopk_b (tag text)").await?;
      exec(&mut sess_b, "CREATE VIEW sb.view_b AS SELECT 20 AS v").await?;
      exec(&mut sess_b, "CREATE SEQUENCE sb.seq_b START 200").await?;
      exec(&mut sess_b, "CREATE TYPE sb.enum_b AS ENUM ('gamma', 'delta')").await?;
      exec(&mut sess_b, "ALTER TABLE sb.tbl_b ENABLE ROW LEVEL SECURITY").await?;
      exec(
        &mut sess_b,
        "CREATE POLICY pol_b ON sb.tbl_b FOR SELECT USING (id > 0)",
      )
      .await?;
      exec(
        &mut sess_b,
        "CREATE FUNCTION fn_sql_b(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x + 2'",
      )
      .await?;
      exec(
        &mut sess_b,
        "CREATE FUNCTION trg_fn_b() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO sb.nopk_b (tag) VALUES ('from_b'); RETURN NEW; END $$",
      )
      .await?;
      exec(
        &mut sess_b,
        "CREATE TRIGGER trig_b AFTER INSERT ON sb.tbl_b FOR EACH STATEMENT EXECUTE FUNCTION trg_fn_b()",
      )
      .await?;

      // Both nodes reload from shared catalog tables and must see every object.
      assert!(node_a.reload_catalog(TimeoutBudget::empty()).await?);
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);

      {
        let dir_a = node_a.dir.borrow();
        let dir_b = node_b.dir.borrow();
        let sa_a = dir_a.schema(tenant_id, db_id, "sa").expect("sa on node_a");
        let sb_a = dir_a.schema(tenant_id, db_id, "sb").expect("sb on node_a");
        let sa_b = dir_b.schema(tenant_id, db_id, "sa").expect("sa on node_b");
        let sb_b = dir_b.schema(tenant_id, db_id, "sb").expect("sb on node_b");
        assert_eq!(sa_a.schema_id, sa_b.schema_id);
        assert_eq!(sb_a.schema_id, sb_b.schema_id);
        assert_ne!(sa_a.schema_id, sb_a.schema_id);

        let ta = dir_a
          .table_in(tenant_id, db_id, sa_a.schema_id, "tbl_a")
          .expect("tbl_a on node_a");
        let tb = dir_a
          .table_in(tenant_id, db_id, sb_a.schema_id, "tbl_b")
          .expect("tbl_b on node_a");
        assert!(dir_b.table_in(tenant_id, db_id, sa_a.schema_id, "tbl_a").is_some());
        assert!(dir_b.table_in(tenant_id, db_id, sb_a.schema_id, "tbl_b").is_some());
        assert_ne!(ta.meta.table_id, tb.meta.table_id);
        assert_ne!(ta.meta.phys_table_id, tb.meta.phys_table_id);
        assert_ne!(ta.meta.pg_oid, tb.meta.pg_oid);

        let np_a = dir_a
          .table_in(tenant_id, db_id, sa_a.schema_id, "nopk_a")
          .expect("nopk_a on node_a");
        let np_b = dir_a
          .table_in(tenant_id, db_id, sb_a.schema_id, "nopk_b")
          .expect("nopk_b on node_a");
        assert_ne!(np_a.meta.table_id, np_b.meta.table_id);
        assert_ne!(np_a.meta.phys_table_id, np_b.meta.phys_table_id);
        assert_ne!(np_a.meta.pg_oid, np_b.meta.pg_oid);

        let va = dir_a
          .view_in(tenant_id, db_id, sa_a.schema_id, "view_a")
          .expect("view_a on node_a");
        let vb = dir_a
          .view_in(tenant_id, db_id, sb_a.schema_id, "view_b")
          .expect("view_b on node_a");
        assert!(dir_b.view_in(tenant_id, db_id, sa_a.schema_id, "view_a").is_some());
        assert!(dir_b.view_in(tenant_id, db_id, sb_a.schema_id, "view_b").is_some());
        assert_ne!(va.meta.view_id, vb.meta.view_id);

        let seq_a = dir_a
          .sequence_in(tenant_id, db_id, sa_a.schema_id, "seq_a")
          .expect("seq_a on node_a");
        let seq_b = dir_a
          .sequence_in(tenant_id, db_id, sb_a.schema_id, "seq_b")
          .expect("seq_b on node_a");
        assert!(dir_b.sequence_in(tenant_id, db_id, sa_a.schema_id, "seq_a").is_some());
        assert!(dir_b.sequence_in(tenant_id, db_id, sb_a.schema_id, "seq_b").is_some());
        assert_ne!(seq_a.meta.pg_oid, seq_b.meta.pg_oid);

        let enum_a = dir_a
          .enum_in(tenant_id, db_id, sa_a.schema_id, "enum_a")
          .expect("enum_a on node_a");
        let enum_b = dir_a
          .enum_in(tenant_id, db_id, sb_a.schema_id, "enum_b")
          .expect("enum_b on node_a");
        assert!(dir_b.enum_in(tenant_id, db_id, sa_a.schema_id, "enum_a").is_some());
        assert!(dir_b.enum_in(tenant_id, db_id, sb_a.schema_id, "enum_b").is_some());
        assert_ne!(enum_a.pg_oid, enum_b.pg_oid);

        assert_eq!(ta.policy_li.len(), 1);
        assert_eq!(tb.policy_li.len(), 1);
      }

      // Cross-node query checks for views, SQL functions, and triggers/PL/pgSQL.
      assert_eq!(scalar(&exec(&mut sess_a, "SELECT v FROM sb.view_b").await?), "20");
      assert_eq!(scalar(&exec(&mut sess_b, "SELECT v FROM sa.view_a").await?), "10");
      assert_eq!(scalar(&exec(&mut sess_a, "SELECT fn_sql_b(40)").await?), "42");
      assert_eq!(scalar(&exec(&mut sess_b, "SELECT fn_sql_a(40)").await?), "41");

      exec(
        &mut sess_b,
        "INSERT INTO sa.tbl_a (id, val) VALUES (1, 'hit_a')",
      )
      .await?;
      exec(
        &mut sess_a,
        "INSERT INTO sb.tbl_b (id, val) VALUES (2, 'hit_b')",
      )
      .await?;
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT count(*) FROM sa.nopk_a").await?),
        "1"
      );
      assert_eq!(
        scalar(&exec(&mut sess_b, "SELECT count(*) FROM sb.nopk_b").await?),
        "1"
      );

      // Concurrent PK-less inserts from both nodes produce disjoint synthetic row IDs.
      for i in 1..=5 {
        exec(
          &mut sess_a,
          &format!("INSERT INTO shared_nopk (node, seq_no) VALUES ('a', {i})"),
        )
        .await?;
        exec(
          &mut sess_b,
          &format!("INSERT INTO shared_nopk (node, seq_no) VALUES ('b', {i})"),
        )
        .await?;
      }
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT count(*) FROM shared_nopk").await?),
        "10"
      );
      assert_eq!(
        scalar(&exec(&mut sess_b, "SELECT count(*) FROM shared_nopk").await?),
        "10"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn routines_round_trip_into_non_public_schema() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("rout_t", "rout_db", "rout_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(&mut sess_a, "CREATE SCHEMA s1").await?;
      exec(&mut sess_a, "SET search_path TO s1, public").await?;
      exec(
        &mut sess_a,
        "CREATE FUNCTION fn_local(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x + 10'",
      )
      .await?;
      exec(
        &mut sess_a,
        "CREATE FUNCTION pl_local() RETURNS int8 LANGUAGE plpgsql AS $$ BEGIN RETURN 7; END $$",
      )
      .await?;
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);
      assert_eq!(
        scalar(&exec(&mut sess_b, "SELECT s1.fn_local(1)").await?),
        "11"
      );
      assert_eq!(
        scalar(&exec(&mut sess_b, "SELECT s1.pl_local()").await?),
        "7"
      );
      // The restored SQL routine must not leak into `public`.
      let missing = try_exec(&mut sess_b, "SELECT public.fn_local(1)").await;
      assert!(missing.is_err(), "unqualified routine leaked into public");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn concurrent_serial_inserts_produce_disjoint_ids() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("ser_t", "ser_db", "ser_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);
      exec(
        &mut sess_a,
        "CREATE TABLE serial_t (id bigserial PRIMARY KEY, node text)",
      )
      .await?;
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);
      for _ in 0..5 {
        exec(&mut sess_a, "INSERT INTO serial_t (node) VALUES ('a')").await?;
        exec(&mut sess_b, "INSERT INTO serial_t (node) VALUES ('b')").await?;
      }
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT count(*) FROM serial_t").await?),
        "10"
      );
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT count(DISTINCT id) FROM serial_t").await?),
        "10"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn concurrent_same_name_ddl_is_rejected() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("dup_t", "dup_db", "dup_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);
      exec(&mut sess_a, "CREATE TABLE dup_t (id int8)").await?;
      // Node B has not reloaded; the live catalog scan must still reject it.
      let err = try_exec(&mut sess_b, "CREATE TABLE dup_t (id int8)")
        .await
        .expect_err("duplicate table must be rejected");
      assert_eq!(err.sqlstate, "42P07");
      exec(&mut sess_a, "CREATE SCHEMA dup_s").await?;
      let err = try_exec(&mut sess_b, "CREATE SCHEMA dup_s")
        .await
        .expect_err("duplicate schema must be rejected");
      assert_eq!(err.sqlstate, "42P06");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn alter_table_set_schema_moves_policies_and_triggers() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("move_t", "move_db", "move_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      let auth = auth_lookup(tenant, db, role).identity.clone();
      let tenant_id = auth.tenant_id;
      let db_id = auth.db_id;
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);
      exec(&mut sess_a, "CREATE SCHEMA moved").await?;
      exec(&mut sess_a, "CREATE TABLE mv_src (id int8 PRIMARY KEY, v text)").await?;
      exec(&mut sess_a, "CREATE TABLE audit_mv (msg text)").await?;
      exec(
        &mut sess_a,
        "CREATE FUNCTION mv_trg() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit_mv (msg) VALUES (NEW.v); RETURN NEW; END $$",
      )
      .await?;
      exec(
        &mut sess_a,
        "CREATE TRIGGER mv_t AFTER INSERT ON mv_src FOR EACH ROW EXECUTE FUNCTION mv_trg()",
      )
      .await?;
      exec(&mut sess_a, "ALTER TABLE mv_src ENABLE ROW LEVEL SECURITY").await?;
      exec(
        &mut sess_a,
        "CREATE POLICY mv_p ON mv_src FOR SELECT USING (id > 0)",
      )
      .await?;
      exec(&mut sess_a, "ALTER TABLE mv_src SET SCHEMA moved").await?;
      let moved_id = node_a
        .dir
        .borrow()
        .schema(tenant_id, db_id, "moved")
        .expect("moved schema")
        .schema_id;
      assert_eq!(
        node_a
          .dir
          .borrow()
          .table_in(tenant_id, db_id, moved_id, "mv_src")
          .expect("moved table")
          .policy_li
          .len(),
        1
      );
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);
      assert_eq!(
        node_b
          .dir
          .borrow()
          .table_in(tenant_id, db_id, moved_id, "mv_src")
          .expect("moved table on node_b")
          .policy_li
          .len(),
        1
      );
      exec(
        &mut sess_b,
        "INSERT INTO moved.mv_src (id, v) VALUES (1, 'moved')",
      )
      .await?;
      assert_eq!(
        scalar(&exec(&mut sess_b, "SELECT count(*) FROM audit_mv").await?),
        "1"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn drop_schema_rejects_public_and_cascades_routines_and_partitions() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("drop_t", "drop_db", "drop_u", TimeoutCeiling::default())
        .await?;
      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut sess = EmbedSqlSession::new(Rc::clone(&node_a), auth);
      let err = try_exec(&mut sess, "DROP SCHEMA public")
        .await
        .expect_err("public must not be droppable");
      assert_eq!(err.sqlstate, "42501");
      exec(&mut sess, "CREATE SCHEMA gone").await?;
      exec(
        &mut sess,
        "CREATE FUNCTION gone.gone_fn(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x'",
      )
      .await?;
      exec(
        &mut sess,
        "CREATE TABLE gone.parts (id int) PARTITION BY HASH (id) PARTITIONS 4",
      )
      .await?;
      exec(&mut sess, "DROP SCHEMA gone CASCADE").await?;
      // Recreating the same names proves the old routines and partition
      // schemes were evicted rather than shadowing the new objects.
      exec(&mut sess, "CREATE SCHEMA gone").await?;
      exec(
        &mut sess,
        "CREATE FUNCTION gone.gone_fn(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x + 1'",
      )
      .await?;
      exec(
        &mut sess,
        "CREATE TABLE gone.parts (id int) PARTITION BY HASH (id) PARTITIONS 4",
      )
      .await?;
      assert_eq!(
        scalar(&exec(&mut sess, "SELECT gone.gone_fn(1)").await?),
        "2"
      );
      exec(&mut sess, "INSERT INTO gone.parts (id) VALUES (3)").await?;
      assert_eq!(
        scalar(&exec(&mut sess, "SELECT count(*) FROM gone.parts").await?),
        "1"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn distributed_nextval_sequence_round_trip() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("seq_t", "seq_db", "seq_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      // A custom increment must be honoured across nodes.
      exec(&mut sess_a, "CREATE SEQUENCE inc_seq INCREMENT BY 3").await?;
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT nextval('inc_seq'::regclass)").await?),
        "1"
      );
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT nextval('inc_seq'::regclass)").await?),
        "4"
      );
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);
      // The second node reserves its own disjoint window, so the exact
      // successor may skip values; it must still advance past the first node.
      let from_b = scalar(&exec(&mut sess_b, "SELECT nextval('inc_seq'::regclass)").await?);
      assert!(
        from_b.parse::<i64>().is_ok_and(|value| value > 4),
        "cross-node increment regressed: {from_b}"
      );

      // ALTER SEQUENCE ... RESTART WITH rebases the durable watermark.
      exec(&mut sess_a, "CREATE SEQUENCE plain_seq").await?;
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT nextval('plain_seq'::regclass)").await?),
        "1"
      );
      exec(&mut sess_a, "ALTER SEQUENCE plain_seq RESTART WITH 50").await?;
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT nextval('plain_seq'::regclass)").await?),
        "50"
      );
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);
      // Node A already reserved its own window past 50, so the next node
      // continues above it without ever reusing a value.
      let from_b = scalar(&exec(&mut sess_b, "SELECT nextval('plain_seq'::regclass)").await?);
      assert!(
        from_b.parse::<i64>().is_ok_and(|value| value > 50),
        "restart watermark did not advance: {from_b}"
      );

      // A SERIAL column shares one distributed watermark with explicit
      // `nextval`, so inserts on two nodes never collide.
      exec(
        &mut sess_a,
        "CREATE TABLE seq_rows (id serial PRIMARY KEY, v text)",
      )
      .await?;
      exec(&mut sess_a, "INSERT INTO seq_rows (v) VALUES ('a')").await?;
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);
      exec(&mut sess_b, "INSERT INTO seq_rows (v) VALUES ('b')").await?;
      exec(&mut sess_a, "INSERT INTO seq_rows (v) VALUES ('c')").await?;
      let mut id_li = Vec::new();
      for idx in 0..3 {
        let out = exec(
          &mut sess_a,
          &format!("SELECT id FROM seq_rows ORDER BY id LIMIT 1 OFFSET {idx}"),
        )
        .await?;
        id_li.push(scalar(&out));
      }
      let unique: BTreeSet<&String> = id_li.iter().collect();
      assert_eq!(unique.len(), 3, "serial ids collided: {id_li:?}");

      exec(
        &mut sess_a,
        "ALTER SEQUENCE seq_rows_id_seq RESTART WITH 100",
      )
      .await?;
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);
      assert_eq!(
        scalar(&exec(&mut sess_b, "SELECT nextval('seq_rows_id_seq'::regclass)").await?),
        "100"
      );
      let from_a = scalar(&exec(&mut sess_a, "SELECT nextval('seq_rows_id_seq'::regclass)").await?);
      assert!(
        from_a.parse::<i64>().is_ok_and(|value| value > 100),
        "serial restart watermark regressed: {from_a}"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn multi_database_isolation_for_extensions_and_indexes() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("iso_t", "iso_db", "iso_u", TimeoutCeiling::default())
        .await?;
      let db2 = node_a
        .create_database(tenant.tenant_id, "iso_db2", role.role_id)
        .await?;
      let auth1 = auth_lookup(tenant.clone(), db.clone(), role.clone()).identity;
      let auth2 = auth_lookup(tenant, db2, role).identity;
      let mut sess1 = EmbedSqlSession::new(Rc::clone(&node_a), auth1.clone());
      let mut sess2 = EmbedSqlSession::new(Rc::clone(&node_a), auth2.clone());

      // The same extension installs independently in two databases.
      exec(&mut sess1, "CREATE EXTENSION vector").await?;
      exec(&mut sess2, "CREATE EXTENSION vector").await?;
      assert_eq!(
        scalar(&exec(&mut sess1, "SELECT count(*) FROM pg_extension").await?),
        "1"
      );
      assert_eq!(
        scalar(&exec(&mut sess2, "SELECT count(*) FROM pg_extension").await?),
        "1"
      );

      // Same-named SQL routines stay in their own database.
      exec(
        &mut sess1,
        "CREATE FUNCTION iso_fn(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x + 1'",
      )
      .await?;
      exec(
        &mut sess2,
        "CREATE FUNCTION iso_fn(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x + 2'",
      )
      .await?;
      assert_eq!(scalar(&exec(&mut sess1, "SELECT iso_fn(1)").await?), "2");
      assert_eq!(scalar(&exec(&mut sess2, "SELECT iso_fn(1)").await?), "3");

      // GIN and HNSW indexes of one database are invisible to DROP INDEX in
      // another database, even when the names match.
      for sess in [&mut sess1, &mut sess2] {
        exec(
          sess,
          "CREATE TABLE iso_docs (id int4 PRIMARY KEY, body text)",
        )
        .await?;
        exec(
          sess,
          "CREATE INDEX iso_gin ON iso_docs USING gin (to_tsvector('simple', body))",
        )
        .await?;
        exec(
          sess,
          "CREATE TABLE iso_vec (id int4 PRIMARY KEY, emb vector(3))",
        )
        .await?;
        exec(
          sess,
          "CREATE INDEX iso_hnsw ON iso_vec USING hnsw (emb vector_l2_ops)",
        )
        .await?;
      }
      let table_id = |db_id| {
        node_a
          .dir
          .borrow()
          .table(auth1.tenant_id, db_id, "iso_docs")
          .map(|embed| embed.meta.table_id.get())
      };
      let t1 = table_id(auth1.db_id).ok_or("missing iso_docs in db1")?;
      let t2 = table_id(auth2.db_id).ok_or("missing iso_docs in db2")?;
      assert!(node_a.tier2.has_gin(t1) && node_a.tier2.has_gin(t2));
      exec(&mut sess1, "DROP INDEX iso_gin").await?;
      assert!(!node_a.tier2.has_gin(t1));
      assert!(node_a.tier2.has_gin(t2));

      let vec_id = |db_id| {
        node_a
          .dir
          .borrow()
          .table(auth1.tenant_id, db_id, "iso_vec")
          .map(|embed| embed.meta.table_id.get())
      };
      let v1 = vec_id(auth1.db_id).ok_or("missing iso_vec in db1")?;
      let v2 = vec_id(auth2.db_id).ok_or("missing iso_vec in db2")?;
      assert!(node_a.tier2.has_hnsw(v1) && node_a.tier2.has_hnsw(v2));
      exec(&mut sess1, "DROP INDEX iso_hnsw").await?;
      assert!(!node_a.tier2.has_hnsw(v1));
      assert!(node_a.tier2.has_hnsw(v2));

      // Dropping in one database leaves the other installation intact.
      exec(&mut sess1, "DROP EXTENSION vector").await?;
      assert_eq!(
        scalar(&exec(&mut sess1, "SELECT count(*) FROM pg_extension").await?),
        "0"
      );
      assert_eq!(
        scalar(&exec(&mut sess2, "SELECT count(*) FROM pg_extension").await?),
        "1"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn cross_node_same_name_objects_conflict_and_replace() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("dup_t", "dup_db", "dup_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(&mut sess_a, "CREATE TABLE dup_t (id int4 PRIMARY KEY)").await?;
      exec(
        &mut sess_a,
        "CREATE FUNCTION dup_trg() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
      )
      .await?;
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);

      // Policy: node B has no local memory of node A's policy yet.
      exec(
        &mut sess_a,
        "CREATE POLICY dup_policy ON dup_t USING (true)",
      )
      .await?;
      let conflict = try_exec(
        &mut sess_b,
        "CREATE POLICY dup_policy ON dup_t USING (true)",
      )
      .await;
      assert!(
        conflict
          .as_ref()
          .err()
          .is_some_and(|diag| diag.sqlstate == "42710"),
        "cross-node policy conflict not detected: {conflict:?}"
      );
      exec(
        &mut sess_b,
        "CREATE OR REPLACE POLICY dup_policy ON dup_t USING (true)",
      )
      .await?;
      assert!(node_a.reload_catalog(TimeoutBudget::empty()).await?);
      assert_eq!(
        scalar(
          &exec(
            &mut sess_a,
            "SELECT count(*) FROM pg_policy WHERE polname = 'dup_policy'"
          )
          .await?
        ),
        "1"
      );

      // Trigger: duplicate names must conflict across nodes.
      exec(
        &mut sess_a,
        "CREATE TRIGGER dup_trigger AFTER INSERT ON dup_t FOR EACH ROW EXECUTE FUNCTION dup_trg()",
      )
      .await?;
      let conflict = try_exec(
        &mut sess_b,
        "CREATE TRIGGER dup_trigger AFTER INSERT ON dup_t FOR EACH ROW EXECUTE FUNCTION dup_trg()",
      )
      .await;
      assert!(
        conflict
          .as_ref()
          .err()
          .is_some_and(|diag| diag.sqlstate == "42710"),
        "cross-node trigger conflict not detected: {conflict:?}"
      );
      exec(
        &mut sess_b,
        "CREATE OR REPLACE TRIGGER dup_trigger AFTER INSERT ON dup_t FOR EACH ROW EXECUTE FUNCTION dup_trg()",
      )
      .await?;
      assert!(node_a.reload_catalog(TimeoutBudget::empty()).await?);
      assert_eq!(
        scalar(
          &exec(
            &mut sess_a,
            "SELECT count(*) FROM pg_trigger WHERE tgname = 'dup_trigger'"
          )
          .await?
        ),
        "1"
      );

      // Function: duplicate signatures conflict, OR REPLACE reuses the row.
      exec(
        &mut sess_a,
        "CREATE FUNCTION dup_fn(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x'",
      )
      .await?;
      let conflict = try_exec(
        &mut sess_b,
        "CREATE FUNCTION dup_fn(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x'",
      )
      .await;
      assert!(
        conflict
          .as_ref()
          .err()
          .is_some_and(|diag| diag.sqlstate == "42723"),
        "cross-node function conflict not detected: {conflict:?}"
      );
      exec(
        &mut sess_b,
        "CREATE OR REPLACE FUNCTION dup_fn(x int8) RETURNS int8 LANGUAGE sql AS 'SELECT x + 1'",
      )
      .await?;
      assert!(node_a.reload_catalog(TimeoutBudget::empty()).await?);
      assert_eq!(
        scalar(
          &exec(
            &mut sess_a,
            "SELECT count(*) FROM pg_proc WHERE proname = 'dup_fn'"
          )
          .await?
        ),
        "1"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn repeated_nextval_in_one_expression_advances_each_call() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node
        .seed("rep_t", "rep_db", "rep_u", TimeoutCeiling::default())
        .await?;
      let auth = auth_lookup(tenant, db, role).identity;
      let mut sess = EmbedSqlSession::new(Rc::clone(&node), auth);

      exec(&mut sess, "CREATE SEQUENCE pair_seq").await?;
      // Two calls inside one expression must consume two distinct values.
      assert_eq!(
        scalar(&exec(&mut sess, "SELECT nextval('pair_seq'::regclass) + nextval('pair_seq'::regclass)").await?),
        "3"
      );
      assert_eq!(
        row_text(&exec(&mut sess, "SELECT nextval('pair_seq'::regclass), nextval('pair_seq'::regclass)").await?),
        vec![String::from("3"), String::from("4")]
      );

      exec(&mut sess, "CREATE TABLE pair_rows (a int8, b int8)").await?;
      exec(
        &mut sess,
        "INSERT INTO pair_rows VALUES (nextval('pair_seq'::regclass), nextval('pair_seq'::regclass))",
      )
      .await?;
      assert_eq!(
        row_text(&exec(&mut sess, "SELECT a, b FROM pair_rows").await?),
        vec![String::from("5"), String::from("6")]
      );

      exec(
        &mut sess,
        "CREATE TABLE pair_sum (id int8, a int8 DEFAULT (nextval('pair_seq'::regclass) + nextval('pair_seq'::regclass)))",
      )
      .await?;
      exec(&mut sess, "INSERT INTO pair_sum (id) VALUES (1)").await?;
      assert_eq!(
        scalar(&exec(&mut sess, "SELECT a FROM pair_sum").await?),
        "15"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn plpgsql_nextval_function_refills_across_nodes() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("plseq_t", "plseq_db", "plseq_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(&mut sess_a, "CREATE SEQUENCE my_seq").await?;
      exec(
        &mut sess_a,
        "CREATE FUNCTION next_fn() RETURNS int8 LANGUAGE plpgsql \
         AS $$ BEGIN RETURN nextval('my_seq'::regclass); END $$",
      )
      .await?;
      // A synchronous `nextval` inside PL/pgSQL must cooperatively reserve a
      // value and rerun the function instead of surfacing a 22000 error.
      assert_eq!(scalar(&exec(&mut sess_a, "SELECT next_fn()").await?), "1");
      assert_eq!(scalar(&exec(&mut sess_a, "SELECT next_fn()").await?), "2");

      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);
      let from_b = scalar(&exec(&mut sess_b, "SELECT next_fn()").await?);
      let from_b_value = from_b.parse::<i64>()?;
      assert!(
        from_b_value > 2,
        "cross-node PL/pgSQL nextval did not advance: {from_b}"
      );
      let from_a = scalar(&exec(&mut sess_a, "SELECT next_fn()").await?);
      let from_a_value = from_a.parse::<i64>()?;
      assert!(
        from_a_value > 2,
        "node A did not continue its own sequence: {from_a}"
      );
      // Each node reserves a disjoint window, so a later allocation on one
      // node may start above the other's pending values. Convergence means
      // every observed value is unique, never that calls interleave in order.
      let unique: BTreeSet<i64> = [1, 2, from_b_value, from_a_value].into_iter().collect();
      assert_eq!(
        unique.len(),
        4,
        "cross-node PL/pgSQL nextval reused a value: {from_b}, {from_a}"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn trigger_nextval_refills_without_duplicating_writes() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node
        .seed(
          "trgseq_t",
          "trgseq_db",
          "trgseq_u",
          TimeoutCeiling::default(),
        )
        .await?;
      let auth = auth_lookup(tenant, db, role).identity;
      let mut sess = EmbedSqlSession::new(Rc::clone(&node), auth);

      exec(&mut sess, "CREATE SEQUENCE trig_seq").await?;
      exec(&mut sess, "CREATE TABLE trig_t (id int8, val int8)").await?;
      exec(&mut sess, "CREATE TABLE trig_log (id int8)").await?;
      exec(
        &mut sess,
        "CREATE FUNCTION trig_seq_fn() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
           INSERT INTO trig_log VALUES (NEW.id); \
           NEW.val := nextval('trig_seq'::regclass); \
           RETURN NEW; \
         END $$",
      )
      .await?;
      exec(
        &mut sess,
        "CREATE TRIGGER trig_seq_trg BEFORE INSERT ON trig_t \
         FOR EACH ROW EXECUTE FUNCTION trig_seq_fn()",
      )
      .await?;

      exec(&mut sess, "INSERT INTO trig_t (id) VALUES (1)").await?;
      exec(&mut sess, "INSERT INTO trig_t (id) VALUES (2)").await?;

      // Refilling rewinds the in-memory trigger side effects, so the audit
      // insert written before `nextval` must land exactly once per row.
      assert_eq!(
        scalar(&exec(&mut sess, "SELECT count(*) FROM trig_log").await?),
        "2"
      );
      assert_eq!(
        scalar(&exec(&mut sess, "SELECT count(*) FROM trig_t").await?),
        "2"
      );
      assert_eq!(
        scalar(&exec(&mut sess, "SELECT val FROM trig_t WHERE id = 1").await?),
        "1"
      );
      assert_eq!(
        scalar(&exec(&mut sess, "SELECT val FROM trig_t WHERE id = 2").await?),
        "2"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn extension_names_are_unique_per_database_across_schemas() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("xdb_t", "xdb_db", "xdb_u", TimeoutCeiling::default())
        .await?;
      let db2 = node_a
        .create_database(tenant.tenant_id, "xdb_db2", role.role_id)
        .await?;
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      let auth1 = auth_lookup(tenant.clone(), db.clone(), role.clone()).identity;
      let auth2 = auth_lookup(tenant, db2, role).identity;
      let mut sess1 = EmbedSqlSession::new(Rc::clone(&node_a), auth1.clone());
      let mut sess2 = EmbedSqlSession::new(Rc::clone(&node_a), auth2);
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth1.clone());

      exec(&mut sess1, "CREATE SCHEMA s1").await?;
      exec(&mut sess1, "CREATE SCHEMA s2").await?;
      // Node B learns the schemas but not the extension installed afterwards.
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);
      exec(&mut sess1, "CREATE EXTENSION vector SCHEMA s1").await?;

      // Extension names are unique per database: the target schema differs
      // but the live scan across every schema must still report a conflict.
      let conflict = try_exec(&mut sess_b, "CREATE EXTENSION vector SCHEMA s2").await;
      assert!(
        conflict
          .as_ref()
          .err()
          .is_some_and(|diag| diag.sqlstate == "42710"),
        "cross-schema extension conflict not detected: {conflict:?}"
      );

      // Another database never installed the extension, so both ALTER forms
      // must fail instead of touching the global registry entry.
      let set_schema = try_exec(&mut sess2, "ALTER EXTENSION vector SET SCHEMA public").await;
      assert!(
        set_schema
          .as_ref()
          .err()
          .is_some_and(|diag| diag.sqlstate == "42704"),
        "alter set schema in another database was not rejected: {set_schema:?}"
      );
      let update = try_exec(&mut sess2, "ALTER EXTENSION vector UPDATE").await;
      assert!(
        update
          .as_ref()
          .err()
          .is_some_and(|diag| diag.sqlstate == "42704"),
        "alter update in another database was not rejected: {update:?}"
      );

      // No stray row was written into the rejected target schema.
      let schema_id = |name: &str| {
        node_a
          .dir
          .borrow()
          .schema(auth1.tenant_id, auth1.db_id, name)
          .map(|schema| schema.schema_id)
      };
      let s1_id = schema_id("s1").ok_or("missing schema s1")?;
      let s2_id = schema_id("s2").ok_or("missing schema s2")?;
      let s1_cnt = node_a
        .catalog
        .list_extension_li(auth1.tenant_id, auth1.db_id, s1_id, TimeoutBudget::empty())
        .await
        .map_err(|err| err.to_string())?
        .len();
      let s2_cnt = node_a
        .catalog
        .list_extension_li(auth1.tenant_id, auth1.db_id, s2_id, TimeoutBudget::empty())
        .await
        .map_err(|err| err.to_string())?
        .len();
      assert_eq!(s1_cnt, 1);
      assert_eq!(s2_cnt, 0);
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn failed_builtin_extension_install_leaves_no_row() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node
        .seed(
          "ext_fail_t",
          "ext_fail_db",
          "ext_fail_u",
          TimeoutCeiling::default(),
        )
        .await?;
      let auth = auth_lookup(tenant, db, role).identity;
      let mut sess = EmbedSqlSession::new(Rc::clone(&node), auth.clone());

      let bad = try_exec(&mut sess, "CREATE EXTENSION hstore VERSION 'bogus'").await;
      assert!(
        bad
          .as_ref()
          .err()
          .is_some_and(|diag| diag.sqlstate == "22000"),
        "invalid builtin version was not rejected: {bad:?}"
      );
      assert!(
        !node.plugin_reg.borrow().is_installed("hstore"),
        "failed install left the registry entry behind"
      );
      let schema_id = node
        .dir
        .borrow()
        .schema(auth.tenant_id, auth.db_id, "public")
        .map(|schema| schema.schema_id)
        .ok_or("missing public schema")?;
      let ext_cnt = node
        .catalog
        .list_extension_li(
          auth.tenant_id,
          auth.db_id,
          schema_id,
          TimeoutBudget::empty(),
        )
        .await
        .map_err(|err| err.to_string())?
        .len();
      assert_eq!(ext_cnt, 0, "failed install wrote a SYS_META_EXT row");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn cross_node_plpgsql_function_conflict_and_replace() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("plx_t", "plx_db", "plx_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth.clone());

      exec(
        &mut sess_a,
        "CREATE FUNCTION plx_fn() RETURNS int8 LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$",
      )
      .await?;
      let schema_id = node_a
        .dir
        .borrow()
        .schema(auth.tenant_id, auth.db_id, "public")
        .map(|schema| schema.schema_id)
        .ok_or("missing public schema")?;
      let before = node_a
        .catalog
        .list_extension_li(
          auth.tenant_id,
          auth.db_id,
          schema_id,
          TimeoutBudget::empty(),
        )
        .await
        .map_err(|err| err.to_string())?
        .into_iter()
        .filter(|obj| obj.name.as_str().contains("plx_fn"))
        .map(|obj| obj.object_id)
        .collect::<Vec<_>>();
      assert_eq!(before.len(), 1, "node A did not persist the routine row");

      // Node B never reloaded, so the conflict is detected through the live
      // `SYS_META_EXT` scan only.
      let conflict = try_exec(
        &mut sess_b,
        "CREATE FUNCTION plx_fn() RETURNS int8 LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$",
      )
      .await;
      assert!(
        conflict
          .as_ref()
          .err()
          .is_some_and(|diag| diag.sqlstate == "42723"),
        "cross-node PL/pgSQL conflict not detected: {conflict:?}"
      );

      exec(
        &mut sess_b,
        "CREATE OR REPLACE FUNCTION plx_fn() RETURNS int8 LANGUAGE plpgsql AS $$ BEGIN RETURN 2; END $$",
      )
      .await?;
      let after = node_a
        .catalog
        .list_extension_li(
          auth.tenant_id,
          auth.db_id,
          schema_id,
          TimeoutBudget::empty(),
        )
        .await
        .map_err(|err| err.to_string())?
        .into_iter()
        .filter(|obj| obj.name.as_str().contains("plx_fn"))
        .map(|obj| obj.object_id)
        .collect::<Vec<_>>();
      assert_eq!(after.len(), 1, "OR REPLACE duplicated the routine row");
      assert_eq!(
        after.first(),
        before.first(),
        "OR REPLACE allocated a new object id"
      );
      assert_eq!(
        scalar(&exec(&mut sess_b, "SELECT plx_fn()").await?),
        "2"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn drop_database_evicts_extension_and_routine_state() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node
        .seed("evict_t", "evict_db", "evict_u", TimeoutCeiling::default())
        .await?;
      let db2 = node
        .create_database(tenant.tenant_id, "evict_db2", role.role_id)
        .await?;
      let tid = tenant.tenant_id;
      let auth1 = auth_lookup(tenant.clone(), db.clone(), role.clone()).identity;
      let auth2 = auth_lookup(tenant, db2, role).identity;
      let mut sess1 = EmbedSqlSession::new(Rc::clone(&node), auth1.clone());
      let mut sess2 = EmbedSqlSession::new(Rc::clone(&node), auth2.clone());

      exec(&mut sess1, "CREATE EXTENSION vector").await?;
      exec(&mut sess2, "CREATE EXTENSION vector").await?;
      exec(
        &mut sess2,
        "CREATE FUNCTION evict_fn() RETURNS int8 LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$",
      )
      .await?;
      exec(&mut sess2, "CREATE SEQUENCE evict_seq").await?;
      exec(&mut sess2, "SELECT nextval('evict_seq'::regclass)").await?;
      let db2_schema = node
        .dir
        .borrow()
        .schema(tid, auth2.db_id, "public")
        .map(|schema| schema.schema_id)
        .ok_or("missing db2 public schema")?;
      assert!(
        !node.tier2.pl_function_li(tid, auth2.db_id).is_empty(),
        "db2 routine was not registered"
      );
      assert!(
        node
          .sequence
          .borrow()
          .last_val(tid, auth2.db_id, db2_schema, "evict_seq")
          .is_some(),
        "db2 sequence state was not registered"
      );

      exec(&mut sess1, "DROP DATABASE evict_db2").await?;
      assert!(
        node.tier2.pl_function_li(tid, auth2.db_id).is_empty(),
        "DROP DATABASE left compiled routines behind"
      );
      assert!(
        node
          .sequence
          .borrow()
          .last_val(tid, auth2.db_id, db2_schema, "evict_seq")
          .is_none(),
        "DROP DATABASE left sequence counters behind"
      );
      // db1 still references the extension, so the shared registry keeps it.
      assert!(node.plugin_reg.borrow().is_installed("vector"));

      exec(&mut sess1, "DROP EXTENSION vector").await?;
      assert!(
        !node.plugin_reg.borrow().is_installed("vector"),
        "the last database drop did not unload the shared extension"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn hnsw_index_survives_catalog_reload() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("vec_t", "vec_db", "vec_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth.clone());

      exec(&mut sess_a, "CREATE EXTENSION vector").await?;
      exec(
        &mut sess_a,
        "CREATE TABLE vec_docs (id int4 PRIMARY KEY, emb vector(3))",
      )
      .await?;
      exec(
        &mut sess_a,
        "CREATE INDEX vec_docs_hnsw ON vec_docs USING hnsw (emb vector_l2_ops)",
      )
      .await?;
      let table_id = node_a
        .dir
        .borrow()
        .table(auth.tenant_id, auth.db_id, "vec_docs")
        .map(|embed| embed.meta.table_id.get())
        .ok_or("missing vec_docs")?;
      assert!(node_a.tier2.has_hnsw(table_id));
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);
      assert!(
        node_b.tier2.has_hnsw(table_id),
        "HNSW definition did not survive reload_catalog"
      );
      exec(&mut sess_a, "DROP INDEX vec_docs_hnsw").await?;
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);
      assert!(
        !node_b.tier2.has_hnsw(table_id),
        "dropped HNSW definition still restored after reload_catalog"
      );
      assert_eq!(
        scalar(&exec(&mut sess_b, "SELECT count(*) FROM vec_docs").await?),
        "0"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}
