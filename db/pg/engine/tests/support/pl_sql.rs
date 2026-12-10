//! SQL execution helpers shared by the PL and ACL regression suites.

use core::str::from_utf8;

use anydb_base::TimeoutBudget;
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::EmbedSqlSession;
use anydb_pg_proto::{ExecOutput, PgResult, SqlSessionSpi};
use hio_sync::AbortSource;

/// Unwraps one statement result into a test error.
pub fn sql<T>(out: PgResult<T>) -> Result<T, String> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}

/// Runs one statement batch on `session`.
pub async fn exec_all(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  batch: &str,
) -> Result<(), String> {
  let abort = AbortSource::new();
  let token = abort.token();
  let _ = sql(
    session
      .execute_simple(batch, TimeoutBudget::empty(), &token)
      .await,
  )?;
  Ok(())
}

/// Runs one statement expected to fail and returns its `SQLSTATE`.
pub async fn exec_err(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  text: &str,
) -> Result<String, String> {
  let abort = AbortSource::new();
  let token = abort.token();
  match session
    .execute_simple(text, TimeoutBudget::empty(), &token)
    .await
  {
    Ok(_) => Err(format!("expected failure: {text}")),
    Err(diag) => Ok(diag.sqlstate.to_owned()),
  }
}

/// Returns the first cell of one query as UTF-8.
pub async fn cell_str(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  query: &str,
) -> Result<Option<String>, String> {
  let abort = AbortSource::new();
  let token = abort.token();
  let mut out = sql(
    session
      .execute_simple(query, TimeoutBudget::empty(), &token)
      .await,
  )?;
  let Some(ExecOutput::RowSet(batch)) = out.pop() else {
    return Ok(None);
  };
  Ok(
    batch
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_ref())
      .and_then(|raw| from_utf8(raw).ok())
      .map(str::to_owned),
  )
}
