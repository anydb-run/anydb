//! Two independent `EngineCtx` nodes sharing one `MockCluster`.
//!
//! Each node owns its own catalog cache, Tier-2 state and transaction
//! coordinator; the only shared resource is the storage cluster. The tests
//! exercise distributed DDL convergence and rollback across that boundary.

use std::{error, rc::Rc, thread::Builder, time::Instant};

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
