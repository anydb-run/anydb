//! Cloudflare D1-style in-process SQL binding value and statement types.

use anydb_spi_type::{OwnedDatum, TenantId};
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
