//! Statistics catalog contract and its in-memory carrier.
//!
//! `ANALYZE` publishes one row per table and column into `SYS_STATS`. The
//! optimizer never reads the storage table directly; an engine adapter decodes
//! those rows into a [`StatsCatalog`] and hands it to the
//! [`crate::opt::OptimizerPipeline`] through [`StatsCatalogSpi`].

use anydb_base::TableId;
use ihash::HashMap;

use crate::opt::{
  pipeline::{DEFAULT_POINT_SELECTIVITY, DEFAULT_ROW_CNT},
  stat::TableStat,
};

/// Read-only statistics source used by the cost-based optimizer.
pub trait StatsCatalogSpi {
  /// Statistics of one table, or `None` when no `ANALYZE` row exists.
  fn table_stat(&self, table_id: TableId) -> Option<&TableStat>;

  /// Point equality selectivity of one column.
  ///
  /// A missing table or column keeps [`DEFAULT_POINT_SELECTIVITY`].
  fn point_selectivity(&self, table_id: TableId, col: usize, value: f64) -> f64 {
    self
      .table_stat(table_id)
      .and_then(|stat| stat.column(col))
      .map_or(DEFAULT_POINT_SELECTIVITY, |column| {
        column.selectivity_eq(value)
      })
  }

  /// Estimated rows after one point equality predicate.
  ///
  /// A table without an `ANALYZE` row keeps [`DEFAULT_ROW_CNT`].
  fn point_row_cnt(&self, table_id: TableId, col: usize, value: f64) -> f64 {
    self
      .table_stat(table_id)
      .map_or(DEFAULT_ROW_CNT, |stat| stat.row_cnt as f64)
      * self.point_selectivity(table_id, col, value)
  }
}

/// Empty statistics source for a catalog without `SYS_STATS` rows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoStatsCatalog;

impl StatsCatalogSpi for NoStatsCatalog {
  #[inline]
  fn table_stat(&self, _table_id: TableId) -> Option<&TableStat> {
    None
  }
}

/// In-memory statistics catalog keyed by logical table id.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StatsCatalog {
  stat_li: HashMap<TableId, TableStat>,
}

impl StatsCatalog {
  /// Builds an empty catalog.
  pub fn new() -> Self {
    Self::default()
  }

  /// Stores the statistics of one table, returning the previous row.
  pub fn insert(&mut self, table_id: TableId, stat: TableStat) -> Option<TableStat> {
    self.stat_li.insert(table_id, stat)
  }

  /// Removes one table's statistics.
  pub fn remove(&mut self, table_id: TableId) -> Option<TableStat> {
    self.stat_li.remove(&table_id)
  }

  /// Whether no table has statistics.
  pub fn is_empty(&self) -> bool {
    self.stat_li.is_empty()
  }

  /// Number of tables with statistics.
  pub fn len(&self) -> usize {
    self.stat_li.len()
  }
}

impl StatsCatalogSpi for StatsCatalog {
  #[inline]
  fn table_stat(&self, table_id: TableId) -> Option<&TableStat> {
    self.stat_li.get(&table_id)
  }
}
