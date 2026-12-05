//! Tier-1 PostgreSQL 19 differential oracle and self-diff helper library.
//!
//! The integration tests in `tests/` drive [`anydb::EmbedSqlSession`] through
//! the canonical Tier-1 SQL families and compare the observed rows, completion
//! tags and five-character SQLSTATE diagnostics with the PostgreSQL 19 fixture
//! oracle. [`pg_regress_case`] is the runtime case table emitted by
//! `tool/pgRustGen.js`, so the generated fixture data is consumed by a real
//! Rust gate instead of only the parser test.
//!
//! The host `/usr/bin/psql` client is exercised separately by
//! `tests/live_psql.rs` against an in-process loopback server.
//!
//! Regenerate `pg_regress_case.rs` with
//! `bun tool/pgRustGen.js --suite insert_conflict --out-dir <tmp> --write` and
//! copy the case artifact here; the parser gate is refreshed in place under
//! `db/pg/parser/tests/`.

pub mod pg_regress_case;

use std::error::Error as StdError;

use anydb::{EmbedSqlSession, QueryOutcome, own_output};
use anydb_base::TimeoutBudget;
use anydb_pg_err::PgDiag;
use anydb_pg_proto::{ExecOutput, PgResult, SqlSessionSpi};
use hio::sync::AbortSource;

/// Version string the embedded engine reports through `SHOW server_version`.
pub const PG19_SERVER_VERSION: &str = "19.0";

/// One nullable byte cell of a result row.
pub type Cell = Option<Vec<u8>>;

/// One result row.
pub type Row = Vec<Cell>;

/// One result row rendered as text.
pub type TextRow = Vec<String>;

/// Result alias used by the differential tests.
pub type TestResult = Result<(), Box<dyn StdError>>;

/// Converts one diagnostic into a boxed error carrying its SQLSTATE.
#[must_use]
pub fn diag_error(diag: Box<PgDiag>) -> Box<dyn StdError> {
  format!("{} ({})", diag.message, diag.sqlstate).into()
}

/// Unwraps a successful engine result or forwards the PostgreSQL diagnostic.
///
/// # Errors
///
/// Returns the diagnostic of the failed statement.
pub fn value<T>(out: PgResult<T>) -> Result<T, Box<dyn StdError>> {
  out.map_err(diag_error)
}

/// Requires the statement to fail and returns its diagnostic.
///
/// # Errors
///
/// Returns an error when the statement unexpectedly succeeded.
pub fn fail<T>(out: PgResult<T>) -> Result<PgDiag, Box<dyn StdError>> {
  match out {
    Ok(_) => Err("the statement must fail with a PostgreSQL diagnostic".into()),
    Err(diag) => Ok(*diag),
  }
}

/// Clones the result column names.
#[must_use]
pub fn column_li(out: &QueryOutcome) -> Vec<String> {
  out.col_li.clone()
}

/// Renders every result row as text, using `NULL` for SQL null.
#[must_use]
pub fn text_row_li(out: &QueryOutcome) -> Vec<Vec<String>> {
  text_row_li_of(&out.row_li)
}

/// Renders a borrowed row set as text, using `NULL` for SQL null.
#[must_use]
pub fn text_row_li_of(row_li: &[Row]) -> Vec<TextRow> {
  row_li
    .iter()
    .map(|row| {
      row
        .iter()
        .map(|cell| {
          cell.as_deref().map_or_else(
            || String::from("NULL"),
            |raw| String::from_utf8_lossy(raw).into_owned(),
          )
        })
        .collect()
    })
    .collect()
}

/// Executes one simple statement and owns its first output.
///
/// # Errors
///
/// Returns the PostgreSQL diagnostic of the failed statement.
pub async fn execute(session: &mut EmbedSqlSession, sql: &str) -> PgResult<QueryOutcome> {
  let abort = AbortSource::new();
  let token = abort.token();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await?;
  match out_li.into_iter().next() {
    Some(ExecOutput::CopyOut(start)) => {
      let binary = start.binary;
      let tag = start.cmd_tag.into_owned();
      let mut row_li = Vec::new();
      loop {
        let Some(mut chunk) = session
          .next_copy_out(TimeoutBudget::empty(), &token)
          .await?
        else {
          break;
        };
        if !binary && chunk.last() == Some(&b'\n') {
          chunk.pop();
        }
        row_li.push(vec![Some(chunk)]);
      }
      Ok(QueryOutcome {
        col_li: vec![String::from("COPY")],
        row_li,
        tag,
        suspended: false,
      })
    }
    other => Ok(other.map_or_else(QueryOutcome::default, own_output)),
  }
}
