//! Internal SQL execution result payloads returned through `PluginHost`.

use anydb_base::{OwnedDatum, SqlType};

/// Result row yielded by [`crate::plugin::PluginHost::exec_sql`].
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PluginSqlRow {
  /// Column values in select-list order.
  pub value_li: Vec<OwnedDatum>,
}

/// Result set returned by internal SQL execution via SPI.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PluginSqlResult {
  /// Column names.
  pub col_name_li: Vec<String>,
  /// Column SQL types.
  pub col_ty_li: Vec<SqlType>,
  /// Rows returned (empty for DDL/DML without `RETURNING`).
  pub row_li: Vec<PluginSqlRow>,
  /// Command row count reported via `SPI_processed`.
  pub affected_row_cnt: u64,
}
