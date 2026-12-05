//! Two independent `EngineCtx` nodes sharing one `MockCluster`.
//!
//! Each node owns its own catalog cache, Tier-2 state and transaction
//! coordinator; the only shared resource is the storage cluster. The tests
//! exercise distributed DDL convergence and rollback across that boundary.

use std::{error, rc::Rc, thread::Builder, time::Instant};

use anydb::{AnyDbConfig, EmbedSqlSession, EngineCtx, QueryOutcome, auth::auth_lookup, own_output};
use anydb_base::TimeoutCeiling;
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
      assert!(node_b.reload_embed_meta().await?);

      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(
        &mut sess_a,
        "CREATE TABLE shared_rows (id int8 PRIMARY KEY, label text)",
      )
      .await?;
      // The other node only learns about the DDL through the catalog snapshot.
      assert!(node_b.reload_embed_meta().await?);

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
      assert!(node_b.reload_embed_meta().await?);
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
