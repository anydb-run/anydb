//! Shared optimizer entry points for the embedding executor bridge.
//!
//! The path helpers below are stateless: they decide key ranges, primary-key
//! point lookups and secondary-index choice from catalog metadata alone. Cost
//! and selectivity estimates that consume `SYS_STATS` live on
//! [`crate::catalog::StatsCatalogSpi`], so no caller has to pass a placeholder
//! statistics source just to reach the stateless rules.

use anydb_base::{ColId, ScopeId};
use anydb_catalog::TableMeta;
use anydb_expr::ExprId;

use crate::{
  Result,
  ir::PlanRef,
  opt::{
    index::{IndexChoice, IndexPredicate, IndexProbe, pk_point_col_li, select_index},
    keyrange::{PruneResult, prune_scan},
  },
};

/// Estimated row count used when a table has no `ANALYZE` row.
pub const DEFAULT_ROW_CNT: f64 = 1_000.0;

/// Equality selectivity used when a column has no statistics.
pub const DEFAULT_POINT_SELECTIVITY: f64 = 0.1;

/// Catalog-only optimizer rules shared by every dialect.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OptimizerPipeline;

impl OptimizerPipeline {
  /// Extracts the SARGable key ranges of one scan filter.
  ///
  /// The caller passes the slot of the primary-key column inside the scan row.
  /// Ranges are sorted, merged and clamped to the Mode A scope. This is the
  /// entry point the embedding executor bridge uses in place of its own range
  /// matcher.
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
