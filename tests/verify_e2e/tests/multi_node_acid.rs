//! Multi-node ACID verification: two independent engines over one storage
//! cluster with zero node-to-node communication.

use std::{error, rc::Rc, thread::Builder, time::Instant};

use anydb::{AnyDbConfig, EmbedSqlSession, EngineCtx, QueryOutcome, auth::auth_lookup, own_output};
use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_proto::SqlSessionSpi;
use hio::{MockRuntime, sync::AbortSource};

type TestResult = Result<(), Box<dyn error::Error>>;

const TEST_STACK: usize = 32 * 1024 * 1024;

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

async fn exec(
  session: &mut EmbedSqlSession,
  query: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let budget = session.budget_at(Instant::now());
  let out_li = session
    .execute_simple(query, budget, &token)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(
    out_li
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, own_output),
  )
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
fn two_nodes_share_storage_without_talking() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("acid_t", "acid_db", "acid_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      assert_ne!(node_a.node_id, node_b.node_id);
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);

      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(
        &mut sess_a,
        "CREATE TABLE acid_rows (id int8 PRIMARY KEY, v text)",
      )
      .await?;
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);

      exec(&mut sess_b, "INSERT INTO acid_rows (id, v) VALUES (1, 'b')").await?;
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT count(*) FROM acid_rows").await?),
        "1"
      );

      exec(&mut sess_b, "BEGIN").await?;
      exec(
        &mut sess_b,
        "INSERT INTO acid_rows (id, v) VALUES (2, 'gone')",
      )
      .await?;
      exec(&mut sess_b, "ROLLBACK").await?;
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT count(*) FROM acid_rows").await?),
        "1"
      );

      exec(&mut sess_b, "BEGIN").await?;
      exec(
        &mut sess_b,
        "INSERT INTO acid_rows (id, v) VALUES (3, 'kept')",
      )
      .await?;
      exec(&mut sess_b, "COMMIT").await?;
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT count(*) FROM acid_rows").await?),
        "2"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}
