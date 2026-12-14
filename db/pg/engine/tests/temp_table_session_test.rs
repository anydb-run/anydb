//! Session isolation and reclamation of `CREATE TEMP TABLE`.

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

fn cell(res: &QueryOutcome, row: usize, col: usize) -> String {
  res.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |raw| String::from_utf8_lossy(raw).into_owned(),
  )
}

#[test]
fn temporary_table_is_private_and_reclaimed_on_disconnect() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
        let (tenant, db, role) = engine
          .seed(
            "temp_tenant",
            "temp_db",
            "temp_user",
            TimeoutCeiling::default(),
          )
          .await?;
        let auth = auth_lookup(tenant.clone(), db.clone(), role)
          .identity
          .clone();
        let mut owner = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
        let mut peer = EmbedSqlSession::new(Rc::clone(&engine), auth);

        exec(
          &mut owner,
          "CREATE TEMP TABLE scratch (id int8 PRIMARY KEY, body text)",
        )
        .await?;
        exec(&mut owner, "INSERT INTO scratch VALUES (1, 'mine')").await?;
        let res = exec(&mut owner, "SELECT count(*) FROM scratch").await?;
        assert_eq!(cell(&res, 0, 0), "1");

        let denied = try_exec(&mut peer, "SELECT count(*) FROM scratch").await;
        let diag = denied.expect_err("another session must not resolve the temp table");
        assert_eq!(diag.sqlstate, "42P01");

        // A peer may reuse the same name in its own temporary namespace.
        exec(
          &mut peer,
          "CREATE TEMP TABLE scratch (id int8 PRIMARY KEY, body text)",
        )
        .await?;
        exec(&mut peer, "INSERT INTO scratch VALUES (1, 'theirs')").await?;
        let res = exec(&mut peer, "SELECT body FROM scratch").await?;
        assert_eq!(cell(&res, 0, 0), "theirs");

        drop(owner);
        // The disconnect cleanup runs on the local reactor.
        let mut live_temp = 2;
        for _ in 0..512 {
          hio::yield_now().await;
          live_temp = engine
            .probe()
            .dir
            .borrow()
            .table_li(tenant.tenant_id, db.db_id)
            .filter(|(_, table)| table.temp_owner.is_some())
            .count();
          if live_temp == 1 {
            break;
          }
        }
        // Only the peer's temp table survives.
        assert_eq!(live_temp, 1);
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}
