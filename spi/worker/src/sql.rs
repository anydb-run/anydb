//! Cloudflare D1-style in-process SQL binding value and statement types.

use anydb_spi_type::{Datum, OwnedDatum, SqlType, TenantId};

use crate::error::WorkerResult;
/// Metadata describing one database binding injected into `env.<BINDING>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbBindingSpec {
  /// Environment variable name (for example `OPS`).
  pub binding: Box<str>,
  /// Target tenant identifier.
  pub tenant_id: TenantId,
  /// Logical database name inside the tenant namespace.
  pub db_name: Box<str>,
  /// Restricts queries to read-only operations when `true`.
  pub read_only: bool,
}

/// Execution metadata returned alongside D1-style query results.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SqlMeta {
  /// Number of rows inserted, updated, or deleted.
  pub changes: u64,
  /// Optional rowid or synthetic sequence identifier of the last insert.
  pub last_row_id: Option<i64>,
  /// Execution duration in microseconds.
  pub duration_us: u64,
}

/// Result envelope for D1-style `all()` / `raw()` / `run()` calls.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct SqlRes {
  /// Column names in projection order.
  pub col_li: Vec<Box<str>>,
  /// Returned rows.
  pub row_li: Vec<Vec<OwnedDatum>>,
  /// Statement execution metadata.
  pub meta: SqlMeta,
}

/// Prepared SQL statement supporting both `$1..$N` and `?` placeholders.
#[derive(Debug, Clone, PartialEq)]
pub struct SqlStmt {
  /// SQL query text.
  pub sql: Box<str>,
  /// Bound positional parameters.
  pub param_li: Vec<OwnedDatum>,
}

impl SqlStmt {
  /// Constructs a statement without parameters.
  pub fn new(sql: impl Into<Box<str>>) -> Self {
    Self {
      sql: sql.into(),
      param_li: Vec::new(),
    }
  }

  /// Attaches positional bound parameters.
  pub fn with_param_li(mut self, param_li: Vec<OwnedDatum>) -> Self {
    self.param_li = param_li;
    self
  }
}

/// Column descriptor delivered to [`SqlRowSink::on_columns`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SqlColInfo<'a> {
  /// Column name.
  pub name: &'a str,
  /// PostgreSQL type OID (`0` when unspecified).
  pub type_oid: u32,
}

/// Zero-copy streaming receiver for [`crate::SqlHost::query_into`] and [`crate::SqlHost::batch_into`].
pub trait SqlRowSink {
  /// Receives column metadata before any row of the current statement arrives.
  fn on_columns(&mut self, col_li: &[SqlColInfo<'_>]) -> WorkerResult<()>;

  /// Receives one row of typed [`OwnedDatum`] values.
  fn on_row(&mut self, row: &[OwnedDatum]) -> WorkerResult<()>;

  /// Receives one raw PG text/binary row directly from a flat row buffer.
  fn on_raw_row(&mut self, _col_oid_li: &[u32], _cell_li: &[Option<&[u8]>]) -> WorkerResult<()> {
    Ok(())
  }

  /// Receives execution metadata after all rows of the current statement finish.
  fn on_meta(&mut self, meta: SqlMeta) -> WorkerResult<()>;
}

/// Borrowed SQL statement reference for zero-copy in-process dispatch.
#[derive(Debug, Clone, Copy)]
pub struct SqlStmtRef<'a> {
  /// SQL query text.
  pub sql: &'a str,
  /// Bound positional parameters as borrowed datums.
  pub param_li: &'a [Datum<'a>],
}

/// Direct flat-rowset receiver avoiding intermediate `OwnedDatum` materialization.
pub trait SqlFlatSink {
  /// Starts a statement result with column names and SQL types.
  fn begin_stmt(&mut self, col_li: &[(&str, SqlType)]) -> WorkerResult<()>;

  /// Receives one flat row via `(offset, len)` spans into `buf`; `u32::MAX` denotes SQL NULL.
  fn push_flat_row(
    &mut self,
    buf: &[u8],
    span_li: &[(u32, u32)],
    col_ty_li: &[SqlType],
  ) -> WorkerResult<()>;

  /// Receives one row as optional pre-encoded cell slices.
  fn push_slice_row(
    &mut self,
    cell_li: &[Option<&[u8]>],
    col_ty_li: &[SqlType],
  ) -> WorkerResult<()>;

  /// Receives one fallback row of borrowed datums.
  fn push_datum_row(&mut self, row: &[Datum<'_>]) -> WorkerResult<()>;

  /// Completes the current statement result with execution metadata.
  fn end_stmt(&mut self, meta: SqlMeta) -> WorkerResult<()>;
}
