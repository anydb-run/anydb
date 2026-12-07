//! Transactional in-memory table working copy for PL/pgSQL.

use super::*;

/// In-memory transactional working copy of one table during PL/pgSQL or trigger execution.
#[derive(Debug, Clone)]
pub(crate) struct PlMemTable {
  /// Catalog descriptor.
  pub meta: TableMeta,
  /// Live row list in table-column ordinal layout (`meta.column_li`).
  pub row_li: Vec<DataRow>,
}
