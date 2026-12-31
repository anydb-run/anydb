use std::error;

use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{QueryOutcome, SessionHandle};

use crate::support::TestPlane;

pub(super) async fn run(
  session: &mut SessionHandle<ScopedMemKvStore, TestPlane>,
  statement: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  session
    .execute(statement)
    .await
    .map_err(|diag| format!("{statement}: {} ({})", diag.message, diag.sqlstate).into())
}

pub(super) fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|line| line.get(col))
    .and_then(Option::as_deref)
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}
