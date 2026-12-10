//! Session GUC isolation, `SET LOCAL`, `RESET ALL` and `DISCARD ALL`.

mod support;
use std::{error, rc::Rc, thread::Builder, time::Instant};

use anydb_base::TimeoutCeiling;
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, QueryOutcome, auth::auth_lookup, own_output};
use anydb_pg_err::PgDiag;
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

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

async fn try_exec(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  query: &str,
) -> Result<QueryOutcome, Box<PgDiag>> {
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
  session: &mut EmbedSqlSession<MockTiKvClient>,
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
fn custom_gucs_are_session_scoped_and_local_changes_roll_back() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
      let (tenant, db, role) = engine
        .seed("guc_t", "guc_db", "guc_u", TimeoutCeiling::default())
        .await?;
      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut a = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
      let mut b = EmbedSqlSession::new(engine, auth);

      // A dotted custom GUC must never leak into another session on the same
      // core (multi-tenant RLS depends on this isolation).
      exec(&mut a, "SET app.tenant_id = 'alice'").await?;
      assert_eq!(scalar(&exec(&mut a, "SHOW app.tenant_id").await?), "alice");
      assert_eq!(scalar(&exec(&mut b, "SHOW app.tenant_id").await?), "");

      // `SET LOCAL` applies until the transaction ends.
      exec(&mut b, "SET app.mode = 'session'").await?;
      exec(&mut b, "BEGIN").await?;
      exec(&mut b, "SET LOCAL app.mode = 'local'").await?;
      assert_eq!(scalar(&exec(&mut b, "SHOW app.mode").await?), "local");
      exec(&mut b, "COMMIT").await?;
      assert_eq!(scalar(&exec(&mut b, "SHOW app.mode").await?), "session");

      // An aborted transaction also reverts its local assignment.
      exec(&mut b, "BEGIN").await?;
      exec(&mut b, "SET LOCAL app.mode = 'rolled'").await?;
      exec(&mut b, "ROLLBACK").await?;
      assert_eq!(scalar(&exec(&mut b, "SHOW app.mode").await?), "session");

      // `RESET ALL` and `DISCARD ALL` drop every session-level value.
      exec(&mut a, "RESET ALL").await?;
      assert_eq!(scalar(&exec(&mut a, "SHOW app.tenant_id").await?), "");
      exec(&mut b, "DISCARD ALL").await?;
      assert_eq!(scalar(&exec(&mut b, "SHOW app.mode").await?), "");

      // A read-only transaction rejects writes with SQLSTATE 25006.
      exec(&mut b, "BEGIN").await?;
      exec(&mut b, "SET TRANSACTION READ ONLY").await?;
      let err = exec(&mut b, "CREATE TABLE nope (id int8)").await;
      assert!(err.is_err());
      exec(&mut b, "ROLLBACK").await?;
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}
