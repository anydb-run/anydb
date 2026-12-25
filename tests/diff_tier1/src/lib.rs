//! Tier-1 PostgreSQL 19 differential oracle and self-diff helper library.
//!
//! The integration tests in `tests/` drive [`anydb_pg_engine::EmbedSqlSession`] through
//! the canonical Tier-1 SQL families and compare the observed rows, completion
//! tags and five-character SQLSTATE diagnostics with the PostgreSQL 19 fixture
//! oracle. [`pg_regress_case`] is the runtime case table emitted by
//! `tool/pgRustGen.js`, so the generated fixture data is consumed by a real
//! Rust gate instead of only the parser test.
//!
//! The host `/usr/bin/psql` client is exercised separately by
//! `tests/live_psql.rs` against an in-process loopback server.
//!
//! Regenerate the case entries with
//! `bun tool/pgRustGen.js --suite insert_conflict --out-dir <tmp> --write` and
//! re-split them across the `pg_regress_case/` topic modules in source order;
//! the parser gate is refreshed in place under `db/pg/parser/tests/`.

pub mod pg_regress_case;

use std::{
  error::Error,
  fmt::{self, Display, Formatter},
};

use anydb_base::{PgDiag, TimeoutBudget};
use anydb_pg_engine::{EmbedSqlSession, QueryOutcome, own_output};
use anydb_pg_proto::{CopyOutStep, ExecOutput, PgResult, SqlSessionSpi};
use anydb_spi_kv::KvStore;
use hio_sync::AbortSource;

/// Version string the embedded engine reports through `SHOW server_version`.
pub const PG19_SERVER_VERSION: &str = "19.0";

/// One nullable byte cell of a result row.
pub type Cell = Option<Vec<u8>>;

/// One result row.
pub type Row = Vec<Cell>;

/// One result row rendered as text.
pub type TextRow = Vec<String>;

/// Failure raised by a differential-test helper.
#[derive(Debug)]
pub enum TestError {
  /// A PostgreSQL diagnostic carrying its five-character SQLSTATE.
  Diag(Box<PgDiag>),
  /// A helper-contract violation.
  Message(&'static str),
}

impl Display for TestError {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    match self {
      Self::Diag(diag) => write!(f, "{} ({})", diag.message, diag.sqlstate),
      Self::Message(message) => f.write_str(message),
    }
  }
}

impl Error for TestError {}

/// Result alias used by the differential tests.
pub type TestResult = Result<(), TestError>;

/// Converts one diagnostic into a typed error carrying its SQLSTATE.
#[must_use]
pub fn diag_error(diag: Box<PgDiag>) -> TestError {
  TestError::Diag(diag)
}

/// Unwraps a successful engine result or forwards the PostgreSQL diagnostic.
///
/// # Errors
///
/// Returns the diagnostic of the failed statement.
pub fn value<T>(out: PgResult<T>) -> Result<T, TestError> {
  out.map_err(diag_error)
}

/// Requires the statement to fail and returns its diagnostic.
///
/// # Errors
///
/// Returns an error when the statement unexpectedly succeeded.
pub fn fail<T>(out: PgResult<T>) -> Result<PgDiag, TestError> {
  match out {
    Ok(_) => Err(TestError::Message(
      "the statement must fail with a PostgreSQL diagnostic",
    )),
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
pub async fn execute<B: KvStore + Clone + 'static>(
  session: &mut EmbedSqlSession<B>,
  sql: &str,
) -> PgResult<QueryOutcome> {
  let abort = AbortSource::new();
  let token = abort.token();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await?;
  match out_li.into_iter().next() {
    Some(ExecOutput::CopyOut(start)) => {
      let binary = start.binary;
      let mut row_li = Vec::new();
      let tag = loop {
        match session
          .next_copy_out(TimeoutBudget::empty(), &token)
          .await?
        {
          CopyOutStep::Chunk(mut chunk) => {
            if !binary && chunk.last() == Some(&b'\n') {
              chunk.pop();
            }
            row_li.push(vec![Some(chunk)]);
          }
          CopyOutStep::Done(tag) => break tag,
        }
      };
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
