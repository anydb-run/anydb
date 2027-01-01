//! Statistics catalog contract and its in-memory carrier.
//!
//! `ANALYZE` publishes one row per table and column into `SYS_STATS`. The
//! optimizer never reads the storage table directly; an engine adapter decodes
//! those rows into a [`StatsCatalog`] and hands it to the
//! [`crate::opt::OptimizerPipeline`] through [`StatsCatalogSpi`].

use core::num::NonZeroUsize;

use anydb_base::{ColId, TableId};
use anydb_catalog::{ColumnMeta, ConstraintKind, IndexKind, TableMeta};
use anydb_spi_type::SqlType;
use ihash::{HashMap, HashMapExt};
use ord_histogram::Histogram as KeyHistogram;

use crate::{
  Error, Result,
  opt::{
    pipeline::{DEFAULT_POINT_SELECTIVITY, DEFAULT_ROW_CNT},
    stat::{ColumnStat, TOP_N_K, TableStat, TopN},
  },
  stats::{AnalyzeColumnResp, Distribution, TableSample},
};

/// Read-only statistics source used by the cost-based optimizer.
pub trait StatsCatalogSpi {
  /// Statistics of one table, or `None` when no `ANALYZE` row exists.
  fn table_stat(&self, table_id: TableId) -> Option<&TableStat>;

  /// Column statistics by catalog column identifier.
  ///
  /// Implementations without an explicit column-id map fall back to the
  /// 1-based catalog position.
  fn col_stat(&self, table_id: TableId, col_id: ColId) -> Option<&ColumnStat> {
    let idx = usize::try_from(col_id.get().checked_sub(1)?).ok()?;
    self.table_stat(table_id)?.column(idx)
  }

  /// Estimated row count of `table_id`, falling back to [`DEFAULT_ROW_CNT`].
  fn table_row_cnt(&self, table_id: TableId) -> f64 {
    self
      .table_stat(table_id)
      .map_or(DEFAULT_ROW_CNT, |stat| (stat.row_cnt as f64).max(1.0))
  }

  /// Primary-key and unique-index column sets of one table.
  ///
  /// Missing metadata yields an empty slice so callers fall back to
  /// single-column estimates.
  fn unique_key_li(&self, _table_id: TableId) -> &[Vec<ColId>] {
    &[]
  }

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
  col_index_li: HashMap<TableId, HashMap<ColId, usize>>,
  unique_key_map: HashMap<TableId, Vec<Vec<ColId>>>,
}

impl StatsCatalog {
  /// Builds an empty catalog.
  pub fn new() -> Self {
    Self::default()
  }

  /// Approximate decoded column storage for byte-budgeted catalog caches.
  pub fn column_bytes(&self) -> usize {
    self
      .stat_li
      .values()
      .map(|table| {
        table.col_li.capacity() * size_of::<ColumnStat>()
          + table
            .col_li
            .iter()
            .map(ColumnStat::heap_bytes)
            .sum::<usize>()
      })
      .sum()
  }

  /// Stores the statistics of one table, returning the previous row.
  pub fn insert(&mut self, table_id: TableId, stat: TableStat) -> Option<TableStat> {
    self.col_index_li.remove(&table_id);
    self.unique_key_map.remove(&table_id);
    self.stat_li.insert(table_id, stat)
  }

  /// Stores table statistics along with an explicit `ColId` position map.
  pub fn insert_with_col_li(
    &mut self,
    table_id: TableId,
    col_id_li: &[ColId],
    stat: TableStat,
  ) -> Option<TableStat> {
    let mut index_map = HashMap::with_capacity(col_id_li.len());
    for (pos, &col_id) in col_id_li.iter().enumerate() {
      index_map.insert(col_id, pos);
    }
    self.col_index_li.insert(table_id, index_map);
    self.unique_key_map.remove(&table_id);
    self.stat_li.insert(table_id, stat)
  }

  /// Publish a complete sample under its logical table ID.
  pub fn insert_sample(
    &mut self,
    table_id: TableId,
    meta: Option<&TableMeta>,
    sample: TableSample,
  ) -> Result<()> {
    let TableSample {
      table_id: physical,
      row_cnt,
      mut columns,
      order,
    } = sample;
    if meta.is_some_and(|m| m.phys_table_id != physical) {
      return Err(Error::InvalidPlan("SYS_STATS physical table mismatch"));
    }
    let lead_pk = meta
      .map(TableMeta::pk_col_li)
      .transpose()?
      .flatten()
      .and_then(|pk| pk.first().copied());

    // Order columns according to catalog active columns when `meta` is known,
    // appending any extra analyzed column ids in decode order.
    let mut ordered_id_li: Vec<ColId> = Vec::with_capacity(columns.len());
    let mut stat_col_li: Vec<ColumnStat> = Vec::with_capacity(columns.len());
    if let Some(m) = meta {
      for col_meta in m.column_li.iter().filter(|c| !c.dropped) {
        if let Some(decoded_col) = columns.remove(&col_meta.col_id) {
          ordered_id_li.push(col_meta.col_id);
          stat_col_li.push(build_column_stat(
            decoded_col,
            Some(col_meta),
            lead_pk == Some(col_meta.col_id),
          )?);
        }
      }
    }
    for col_id in order {
      if let Some(decoded_col) = columns.remove(&col_id) {
        if let Some(m) = meta {
          let col_meta = m.column(col_id).ok_or(Error::InvalidPlan(
            "SYS_STATS column missing from table metadata",
          ))?;
          if col_meta.dropped {
            continue;
          }
          ordered_id_li.push(col_id);
          stat_col_li.push(build_column_stat(
            decoded_col,
            Some(col_meta),
            lead_pk == Some(col_id),
          )?);
        } else {
          ordered_id_li.push(col_id);
          stat_col_li.push(build_column_stat(
            decoded_col,
            None,
            lead_pk == Some(col_id),
          )?);
        }
      }
    }

    let table_stat = TableStat::new(row_cnt, stat_col_li);
    self.insert_with_col_li(table_id, &ordered_id_li, table_stat);
    if let Some(meta) = meta {
      let unique_key_li = unique_key_li_from_meta(meta);
      if !unique_key_li.is_empty() {
        self.unique_key_map.insert(table_id, unique_key_li);
      }
    }
    Ok(())
  }

  /// Removes one table's statistics.
  pub fn remove(&mut self, table_id: TableId) -> Option<TableStat> {
    self.col_index_li.remove(&table_id);
    self.unique_key_map.remove(&table_id);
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

  #[inline]
  fn col_stat(&self, table_id: TableId, col_id: ColId) -> Option<&ColumnStat> {
    let idx = match self.col_index_li.get(&table_id) {
      Some(columns) => *columns.get(&col_id)?,
      None => usize::try_from(col_id.get().checked_sub(1)?).ok()?,
    };
    self.stat_li.get(&table_id)?.column(idx)
  }

  #[inline]
  fn unique_key_li(&self, table_id: TableId) -> &[Vec<ColId>] {
    self
      .unique_key_map
      .get(&table_id)
      .map_or(&[], Vec::as_slice)
  }
}

fn unique_key_li_from_meta(meta: &TableMeta) -> Vec<Vec<ColId>> {
  let is_active = |col_id: ColId| meta.column(col_id).is_some_and(|column| !column.dropped);
  let mut out = Vec::new();
  let mut push = |key: &[ColId]| {
    if !key.is_empty() && key.iter().all(|&col_id| is_active(col_id)) {
      out.push(key.to_vec());
    }
  };
  for constraint in &meta.constraint_li {
    if matches!(
      constraint.kind,
      ConstraintKind::PrimaryKey | ConstraintKind::Unique
    ) {
      push(&constraint.col_li);
    }
  }
  for index in &meta.index_li {
    if index.unique
      && index.state.is_public()
      && matches!(index.kind, IndexKind::BTree)
      && index.expr_raw.is_none()
      && index.pred_raw.is_none()
    {
      push(&index.key_col_li);
    }
  }
  out
}

fn build_column_stat(
  col: AnalyzeColumnResp,
  col_meta: Option<&ColumnMeta>,
  is_lead_pk: bool,
) -> Result<ColumnStat> {
  let kind = col_meta.map_or(SqlType::Unknown, |meta| meta.pg_type);
  let (numeric_prec, numeric_scale) = if kind == SqlType::Numeric {
    col_meta
      .and_then(|meta| super::numeric_bounds(meta.typmod))
      .unzip()
  } else {
    (None, None)
  };
  let denom = col.row_cnt;
  let null_frac = if denom > 0 {
    col.null_cnt as f64 / denom as f64
  } else {
    0.0
  };
  let (sketch, byte_histogram, range_only) = match col.distribution {
    Distribution::None => (None, None, false),
    Distribution::Numeric(freq) => (Some(freq), None, false),
    Distribution::Ordered { counts, error } => {
      let limit = NonZeroUsize::MAX;
      (None, KeyHistogram::from_counts(&counts, limit), error != 0)
    }
  };
  let non_null = col
    .row_cnt
    .checked_sub(col.null_cnt)
    .ok_or(Error::InvalidPlan("invalid SYS_STATS row counts"))?;
  let top_n = if col.mcv_li.is_empty() && !range_only {
    None
  } else {
    let mut top = TopN::from_count_li(col.mcv_li, TOP_N_K, non_null);
    top.range_only = range_only;
    Some(top)
  };
  Ok(ColumnStat {
    kind,
    numeric_prec,
    numeric_scale,
    ndv: col.ndv,
    null_frac,
    histogram: col.histogram,
    byte_histogram,
    top_n,
    correlation: if is_lead_pk { 1.0 } else { 0.0 },
    sketch,
  })
}
