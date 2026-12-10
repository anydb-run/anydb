//! Two independent `EngineCtx<MockTiKvClient>` nodes sharing one `MockCluster`.
//!
//! Each node owns its own catalog cache, Tier-2 state and transaction
//! coordinator; the only shared resource is the storage cluster. The tests
//! exercise distributed DDL convergence and rollback across that boundary.

use std::{collections::BTreeSet, error, rc::Rc, thread::Builder, time::Instant};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, QueryOutcome, auth::auth_lookup, own_output};
use anydb_pg_err::PgDiag;
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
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

mod ddl_convergence;
mod extension;
mod index;
mod schema_objects;
mod sequence;
