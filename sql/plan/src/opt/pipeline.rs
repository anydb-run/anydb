//! Shared optimizer entry points for the embedding executor bridge.
//!
//! The path helpers below are stateless: they decide key ranges, primary-key
//! point lookups and secondary-index choice from catalog metadata alone. Cost
//! and selectivity estimates that consume `SYS_STATS` live on
//! [`crate::catalog::StatsCatalogSpi`], so no caller has to pass a placeholder
//! statistics source just to reach the stateless rules.

use anydb_base::{ColId, ScopeId};
use anydb_catalog::TableMeta;
use anydb_expr::{EvalPolicy, ExprId};
use ihash::HashMap;

use crate::{
  Result,
  catalog::StatsCatalogSpi,
  ir::{PlanId, PlanIr, PlanRef},
  opt::{
    decorrelate::decorrelate_subqueries,
    factor_or_predicates, fold,
    index::{
      AccessChoice, IndexChoice, IndexPredicate, IndexProbe, pk_point_col_li, select_index,
      select_scan_access, select_scan_access_with_limit,
    },
    index_merge::{TableMetaLookup, plan_index_merge},
    join::JoinKindPlan,
    keyrange::{PruneResult, prune_scan},
    limit_pushdown, predicate_pushdown,
    reorder::{ReorderReport, estimate_plan_cost, reorder_join},
    splitter::PlanCost,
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

  /// Chooses the dominating usable secondary index for one scan.
  pub fn select_index<'m>(meta: &'m TableMeta, probe: &IndexProbe<'_>) -> Option<IndexChoice<'m>> {
    select_index(meta, probe)
  }

  /// Chooses the dominating access path across the primary-key and secondary
  /// index candidates.
  pub fn select_scan_access<'m>(
    meta: &'m TableMeta,
    probe: &IndexProbe<'_>,
  ) -> Option<AccessChoice<'m>> {
    select_scan_access(meta, probe)
  }

  /// Chooses the dominating access path with an explicit scan limit bound.
  pub fn select_scan_access_with_limit<'m>(
    meta: &'m TableMeta,
    probe: &IndexProbe<'_>,
    limit: Option<u64>,
  ) -> Option<AccessChoice<'m>> {
    select_scan_access_with_limit(meta, probe, limit)
  }

  /// Reorders inner/cross join components in `plan` using `SYS_STATS` statistics.
  pub fn reorder_join(plan: &mut PlanIr, stats: &dyn StatsCatalogSpi) -> ReorderReport {
    reorder_join(plan, stats)
  }

  /// Factors deterministic conjuncts shared by every branch of a disjunction.
  pub fn factor_or(plan: &mut PlanIr) -> bool {
    factor_or_predicates(plan)
  }

  /// Folds deterministic constant expression subtrees under PostgreSQL rules.
  pub fn fold_constants(plan: &mut PlanIr) -> bool {
    fold::fold_constants(plan)
  }

  /// Folds deterministic constant expression subtrees under `policy`.
  pub fn fold_constants_with_policy(plan: &mut PlanIr, policy: EvalPolicy) -> bool {
    fold::fold_constants_with_policy(plan, policy)
  }

  /// Normalizes `ANY`/`ALL` subquery expressions for single-pass hash decorrelation.
  pub fn decorrelate(plan: &mut PlanIr) -> bool {
    decorrelate_subqueries(plan)
  }

  /// Pushes `Limit` and bounded `Top-N` into `UNION ALL` branches and
  /// order-preserving projections, keeping the global `Sort`/`Limit` intact.
  pub fn push_limit_down(plan: &mut PlanIr) -> bool {
    limit_pushdown::push_limit_down(plan)
  }

  /// Pushes safe conjunctive filters through `Project`, `Aggregate`, `Window`
  /// and `UNION ALL` nodes.
  pub fn push_predicate_down(plan: &mut PlanIr) -> bool {
    predicate_pushdown::push_predicate_down(plan)
  }

  /// Plans disjunctive `OR` multi-index `IndexMerge` scans when cheaper than `TableScan`.
  pub fn plan_index_merge(
    plan: &mut PlanIr,
    catalog: &impl TableMetaLookup,
    stats: &dyn StatsCatalogSpi,
  ) -> bool {
    plan_index_merge(plan, catalog, stats)
  }

  /// Estimates cost and row counts for every plan node using `stats`.
  pub fn estimate_cost(
    plan: &PlanRef<'_>,
    root: PlanId,
    stats: &dyn StatsCatalogSpi,
    join_kind_map: Option<&HashMap<PlanId, JoinKindPlan>>,
  ) -> HashMap<PlanId, PlanCost> {
    estimate_plan_cost(plan, root, stats, join_kind_map)
  }
}
