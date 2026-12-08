//! Unified cost-based optimizer pipeline.
//!
//! The pipeline is the single place where `SYS_STATS` cardinalities become
//! [`RelStat`] inputs for [`crate::opt::join::reorder`]. Enumerating the join
//! order, flipping build and probe sides and emitting a [`RuntimeFilterHint`]
//! stay in `opt/join.rs`; the pipeline only decides which statistics feed it.

use core::marker::PhantomData;

use anydb_base::{ColId, ScopeId, TableId};
use anydb_catalog::TableMeta;
use anydb_expr::ExprId;
use anydb_sql_dialect::SqlDialect;

use crate::{
  Result,
  catalog::StatsCatalogSpi,
  ir::PlanRef,
  opt::{
    index::{IndexChoice, IndexPredicate, IndexProbe, pk_point_col_li, select_index},
    join::{JoinEdge, JoinPlan, RelStat, reorder},
    keyrange::{PruneResult, prune_scan},
    stat::TableStat,
  },
};

/// Estimated row count used when a table has no `ANALYZE` row.
pub const DEFAULT_ROW_CNT: f64 = 1_000.0;

/// Estimated distinct count used when a table has no column statistics.
pub const DEFAULT_NDV: u64 = 100;

/// Equality selectivity used when a column has no statistics.
pub const DEFAULT_POINT_SELECTIVITY: f64 = 0.1;

/// One join input: the table, its join-key column and its ordering.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JoinRel {
  /// Logical table identifier.
  pub table_id: TableId,
  /// Position of the join key in catalog column order.
  pub key_col: usize,
  /// Whether the input arrives sorted on the join key.
  pub ordered: bool,
}

impl JoinRel {
  /// Builds one unsorted join input.
  pub const fn new(table_id: TableId, key_col: usize) -> Self {
    Self {
      table_id,
      key_col,
      ordered: false,
    }
  }

  /// Marks the input as sorted on its join key.
  #[must_use]
  pub const fn with_ordered(mut self, ordered: bool) -> Self {
    self.ordered = ordered;
    self
  }
}

/// Statistics-driven optimizer over dialect `D`.
#[derive(Debug, Clone, Copy)]
pub struct OptimizerPipeline<'a, S: StatsCatalogSpi, D: SqlDialect> {
  stat_catalog: &'a S,
  dialect: PhantomData<D>,
}

impl<'a, S: StatsCatalogSpi, D: SqlDialect> OptimizerPipeline<'a, S, D> {
  /// Builds a pipeline over one statistics source.
  pub const fn new(stat_catalog: &'a S) -> Self {
    Self {
      stat_catalog,
      dialect: PhantomData,
    }
  }

  /// Statistics of one table through the provider.
  #[inline]
  pub fn table_stat(&self, table_id: TableId) -> Option<&'a TableStat> {
    self.stat_catalog.table_stat(table_id)
  }

  /// Relation estimate of one join input.
  ///
  /// The join-key distinct count comes from the column statistics; a table
  /// without an `ANALYZE` row falls back to [`DEFAULT_ROW_CNT`] and
  /// [`DEFAULT_NDV`] so the enumerator still runs.
  pub fn rel_stat(&self, rel: JoinRel) -> RelStat {
    match self.stat_catalog.table_stat(rel.table_id) {
      Some(stat) => RelStat::new(
        stat.row_cnt as f64,
        stat
          .column(rel.key_col)
          .map_or(DEFAULT_NDV, |column| column.ndv.max(1)),
        rel.ordered,
      ),
      None => RelStat::new(DEFAULT_ROW_CNT, DEFAULT_NDV, rel.ordered),
    }
  }

  /// Enumerates a join order over `rel_li`.
  ///
  /// `edge_li` must index into `rel_li`; the enumerator drops out-of-range
  /// edges. The returned tree carries the build/probe choice and, for a hash
  /// join, the build-side [`crate::opt::RuntimeFilterHint`].
  pub fn plan_join(&self, rel_li: &[JoinRel], edge_li: &[JoinEdge]) -> Option<JoinPlan> {
    let stat_li: Vec<RelStat> = rel_li.iter().map(|rel| self.rel_stat(*rel)).collect();
    // `SYS_STATS` knows both join-key histograms, so an equi-edge selectivity
    // derived from the distinct counts replaces the caller's hard-coded value.
    // A table without an `ANALYZE` row keeps the caller's estimate.
    let edge_li: Vec<JoinEdge> = edge_li
      .iter()
      .map(|edge| {
        let mut edge = *edge;
        if edge.equi
          && let (Some(left_rel), Some(right_rel)) = (rel_li.get(edge.left), rel_li.get(edge.right))
          && let (Some(left_stat), Some(right_stat)) = (
            self.table_stat(left_rel.table_id),
            self.table_stat(right_rel.table_id),
          )
        {
          edge.selectivity =
            left_stat.join_selectivity(left_rel.key_col, right_rel.key_col, right_stat);
        }
        edge
      })
      .collect();
    reorder(&stat_li, &edge_li)
  }

  /// Point equality selectivity of one column.
  pub fn point_selectivity(&self, table_id: TableId, col: usize, value: f64) -> f64 {
    self
      .stat_catalog
      .table_stat(table_id)
      .and_then(|stat| stat.column(col))
      .map_or(DEFAULT_POINT_SELECTIVITY, |column| {
        column.selectivity_eq(value)
      })
  }

  /// Estimated rows after one point equality predicate.
  pub fn point_row_cnt(&self, table_id: TableId, col: usize, value: f64) -> f64 {
    let selectivity = self.point_selectivity(table_id, col, value);
    self
      .stat_catalog
      .table_stat(table_id)
      .map_or(DEFAULT_ROW_CNT, |stat| stat.row_cnt as f64)
      * selectivity
  }

  /// Extracts the SARGable key ranges of one scan filter.
  ///
  /// The caller passes the slot of the primary-key column inside the scan row.
  /// Ranges are sorted, merged and clamped to the Mode A scope. This is the
  /// static entry point the embedding executor bridge uses in place of its own
  /// range matcher.
  pub fn scan_range(
    plan: &PlanRef<'_>,
    filter: Option<ExprId>,
    key_slot: u32,
    scope_id: Option<ScopeId>,
  ) -> Result<PruneResult> {
    prune_scan(plan, filter, key_slot, scope_id)
  }

  /// Recognizes a composite primary-key point lookup.
  ///
  /// Returns the primary-key columns when every one of them is pinned by an
  /// equality predicate, which lets the executor issue point gets instead of a
  /// range scan.
  pub fn pk_point_col_li<'m>(
    meta: &'m TableMeta,
    pred_li: &[IndexPredicate],
  ) -> Option<&'m [ColId]> {
    pk_point_col_li(meta, pred_li)
  }

  /// Chooses the cheapest usable secondary index for one scan.
  pub fn select_index<'m>(meta: &'m TableMeta, probe: &IndexProbe<'_>) -> Option<IndexChoice<'m>> {
    select_index(meta, probe)
  }
}
