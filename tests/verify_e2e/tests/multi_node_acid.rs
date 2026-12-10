//! Multi-node ACID verification: two independent engines over one storage
//! cluster with zero node-to-node communication.

mod support;

use std::{rc::Rc, thread::Builder, time::Instant};

use anydb::{AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::auth_lookup, own_output};
use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_proto::SqlSessionSpi;
use anydb_verify_e2e::{TestResult, VerifyError, message, mock_runtime, pg_error};
use hio::sync::AbortSource;

const TEST_STACK: usize = 32 * 1024 * 1024;

fn on_test_stack<F>(body: F) -> TestResult
where
  F: FnOnce() -> TestResult + Send + 'static,
{
  Builder::new()
    .stack_size(TEST_STACK)
    .spawn(body)
    .map_err(|err| message(err.to_string()))?
    .join()
    .map_err(|_| message("test thread panicked"))?
}

async fn exec(
  session: &mut support::MockSession,
  query: &str,
) -> Result<QueryOutcome, VerifyError> {
  let abort = AbortSource::new();
  let token = abort.token();
  let budget = session.budget_at(Instant::now());
  let out_li = session
    .execute_simple(query, budget, &token)
    .await
    .map_err(pg_error)?;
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
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("acid_t", "acid_db", "acid_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(support::clone_engine(&node_a, &cfg)?);
      assert_ne!(node_a.node_id, node_b.node_id);
      node_b.mark_db_stale(tenant.tenant_id, db.db_id, 0, None);
      assert!(
        node_b
          .ensure_db_loaded(tenant.tenant_id, db.db_id, TimeoutBudget::empty())
          .await?
      );

      let auth = auth_lookup(tenant.clone(), db.clone(), role)
        .identity
        .clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(
        &mut sess_a,
        "CREATE TABLE acid_rows (id int8 PRIMARY KEY, v text)",
      )
      .await?;
      node_b.mark_db_stale(tenant.tenant_id, db.db_id, 0, None);
      assert!(
        node_b
          .ensure_db_loaded(tenant.tenant_id, db.db_id, TimeoutBudget::empty())
          .await?
      );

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
      Ok::<(), VerifyError>(())
    }))
  })
}
