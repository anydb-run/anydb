//! Shared optimizer entry points for the embedding executor bridge.
//!
//! The path helpers below are stateless: they decide key ranges, primary-key
//! point lookups and secondary-index choice from catalog metadata alone. Cost
//! and selectivity estimates that consume `SYS_STATS` live on
//! [`crate::catalog::StatsCatalogSpi`], so no caller has to pass a placeholder
//! statistics source just to reach the stateless rules.

use anydb_base::ColId;
use anydb_catalog::TableMeta;
use anydb_expr::{EvalPolicy, ExprId, ExprNode, FuncId};
use anydb_spi_type::SqlType;
use anydb_sql_ir::SetOpKind;
use ihash::HashMap;

use crate::{
  Result,
  catalog::StatsCatalogSpi,
  ir::{PlanId, PlanIr, PlanNode, PlanRef, Slot, StmtKind, SubqueryKind},
  opt::{
    cost::PlanCost,
    decorrelate::decorrelate_subqueries,
    factor_or_predicates, fold,
    hnsw::{plan_hnsw_ann, try_plan_hnsw_ann},
    index::{
      AccessChoice, IndexChoice, IndexPredicate, IndexProbe, pk_point_col_li, select_index,
      select_scan_access, select_scan_access_with_limit, try_pk_point_col_li, try_select_index,
      try_select_scan_access, try_select_scan_access_with_limit,
    },
    index_merge::{TableMetaLookup, plan_index_merge},
    join::JoinKindPlan,
    keyrange::{PruneResult, prune_scan},
    limit_pushdown, predicate_pushdown,
    prune::prune_columns,
    reorder::{ReorderReport, estimate_plan_cost, reorder_join, try_estimate_plan_cost},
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
  /// Returns whether `ty` has exact equality aligned with binary scan order.
  ///
  /// Excludes floating-point types (`-0.0`/`+0.0`/`NaN`) and `Text` (whose
  /// collation semantics may diverge from byte ordering).
  #[must_use]
  pub const fn is_exact_key_ty(ty: SqlType) -> bool {
    matches!(
      ty,
      SqlType::Bool
        | SqlType::Int1
        | SqlType::Uint1
        | SqlType::Int2
        | SqlType::Uint2
        | SqlType::Int4
        | SqlType::Uint4
        | SqlType::Int8
        | SqlType::Uint8
        | SqlType::Int128
        | SqlType::Uint128
        | SqlType::Date
        | SqlType::Time
        | SqlType::Timestamp
        | SqlType::Oid
        | SqlType::Uuid
        | SqlType::Hash16
        | SqlType::Hash32
        | SqlType::Bytea
        | SqlType::Numeric
    )
  }

  /// Extracts the SARGable key ranges of one scan filter.
  ///
  /// The caller passes the slot of the primary-key column inside the scan row.
  /// Ranges are sorted and merged. This is the entry point the embedding
  /// executor bridge uses in place of its own range matcher.
  pub fn scan_range(
    plan: &PlanRef<'_>,
    filter: Option<ExprId>,
    key_slot: u32,
  ) -> Result<PruneResult> {
    prune_scan(plan, filter, key_slot)
  }

  /// Recognizes a composite primary-key point lookup, propagating malformed
  /// primary-key descriptor errors.
  pub fn try_pk_point_col_li<'m>(
    meta: &'m TableMeta,
    pred_li: &[IndexPredicate],
  ) -> Result<Option<&'m [ColId]>> {
    try_pk_point_col_li(meta, pred_li)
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

  /// Chooses the dominating usable secondary index for one scan, propagating
  /// corrupt index metadata errors.
  pub fn try_select_index<'m>(
    meta: &'m TableMeta,
    probe: &IndexProbe<'_>,
  ) -> Result<Option<IndexChoice<'m>>> {
    try_select_index(meta, probe)
  }

  /// Chooses the dominating usable secondary index for one scan.
  pub fn select_index<'m>(meta: &'m TableMeta, probe: &IndexProbe<'_>) -> Option<IndexChoice<'m>> {
    select_index(meta, probe)
  }

  /// Chooses the dominating access path across the primary-key and secondary
  /// index candidates, propagating corrupt metadata errors.
  pub fn try_select_scan_access<'m>(
    meta: &'m TableMeta,
    probe: &IndexProbe<'_>,
  ) -> Result<Option<AccessChoice<'m>>> {
    try_select_scan_access(meta, probe)
  }

  /// Chooses the dominating access path across the primary-key and secondary
  /// index candidates.
  pub fn select_scan_access<'m>(
    meta: &'m TableMeta,
    probe: &IndexProbe<'_>,
  ) -> Option<AccessChoice<'m>> {
    select_scan_access(meta, probe)
  }

  /// Chooses the dominating access path with an explicit scan limit bound,
  /// propagating corrupt metadata errors.
  pub fn try_select_scan_access_with_limit<'m>(
    meta: &'m TableMeta,
    probe: &IndexProbe<'_>,
    limit: Option<u64>,
  ) -> Result<Option<AccessChoice<'m>>> {
    try_select_scan_access_with_limit(meta, probe, limit)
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
  pub fn reorder_join<S: StatsCatalogSpi + ?Sized>(plan: &mut PlanIr, stats: &S) -> ReorderReport {
    reorder_join(plan, stats)
  }

  /// Factors deterministic conjuncts shared by every branch of a disjunction.
  pub fn factor_or(plan: &mut PlanIr) -> bool {
    factor_or_predicates(plan)
  }

  /// Folds deterministic constant expression subtrees under PostgreSQL rules,
  /// propagating corrupt literal metadata.
  pub fn try_fold_constants(plan: &mut PlanIr) -> Result<bool> {
    fold::try_fold_constants(plan)
  }

  /// Folds deterministic constant expression subtrees under PostgreSQL rules.
  pub fn fold_constants(plan: &mut PlanIr) -> bool {
    fold::fold_constants(plan)
  }

  /// Folds deterministic constant expression subtrees under `policy`,
  /// propagating corrupt literal metadata.
  pub fn try_fold_constants_with_policy(plan: &mut PlanIr, policy: EvalPolicy) -> Result<bool> {
    fold::try_fold_constants_with_policy(plan, policy)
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
  pub fn plan_index_merge<S: StatsCatalogSpi + ?Sized>(
    plan: &mut PlanIr,
    catalog: &impl TableMetaLookup,
    stats: &S,
  ) -> bool {
    plan_index_merge(plan, catalog, stats)
  }

  /// Rewrites matching `ORDER BY vector_distance(col, query) LIMIT k` scans into
  /// HNSW index scans, propagating corrupt HNSW metadata.
  pub fn try_plan_hnsw_ann(plan: &mut PlanIr, catalog: &impl TableMetaLookup) -> Result<bool> {
    try_plan_hnsw_ann(plan, catalog)
  }

  /// Estimates cost and row counts for every plan node using `stats`,
  /// propagating out-of-bounds IR range errors.
  pub fn try_estimate_cost<S: StatsCatalogSpi + ?Sized>(
    plan: &PlanRef<'_>,
    root: PlanId,
    stats: &S,
    join_kind_map: Option<&HashMap<PlanId, JoinKindPlan>>,
  ) -> Result<HashMap<PlanId, PlanCost>> {
    try_estimate_plan_cost(plan, root, stats, join_kind_map)
  }

  /// Estimates cost and row counts for every plan node using `stats`.
  pub fn estimate_cost<S: StatsCatalogSpi + ?Sized>(
    plan: &PlanRef<'_>,
    root: PlanId,
    stats: &S,
    join_kind_map: Option<&HashMap<PlanId, JoinKindPlan>>,
  ) -> HashMap<PlanId, PlanCost> {
    estimate_plan_cost(plan, root, stats, join_kind_map)
  }

  /// Cheap structural check for whether any catalog-free logical rule might
  /// rewrite `plan`.
  pub fn needs_logical_opt(plan: &PlanIr) -> bool {
    if plan.node_li.is_empty() {
      return false;
    }
    let has_join = plan
      .node_li
      .iter()
      .any(|node| matches!(node, PlanNode::Join(_)));
    let has_or = plan
      .expr_node_li
      .iter()
      .any(|node| matches!(node, ExprNode::Or(..)));
    let has_quantified_array = plan.expr_node_li.iter().any(|node| {
      matches!(
        node,
        ExprNode::FuncCall {
          id: FuncId::ArrayAnyOp | FuncId::ArrayAllOp,
          ..
        }
      )
    }) && plan.slot_li.iter().any(|slot| {
      matches!(
        slot,
        Slot::Subquery(reference) if reference.kind == SubqueryKind::Array
      )
    });
    let has_decorr_subquery = plan.slot_li.iter().any(|slot| {
      matches!(
        slot,
        Slot::Subquery(reference)
          if matches!(reference.kind, SubqueryKind::Exists | SubqueryKind::Scalar)
      )
    });
    let has_filter_target = plan.node_li.iter().any(|node| {
      let PlanNode::Filter { input, .. } = node else {
        return false;
      };
      matches!(
        plan.node(*input),
        Some(
          PlanNode::Project { .. }
            | PlanNode::Aggregate(_)
            | PlanNode::Window(_)
            | PlanNode::SetOp {
              op: SetOpKind::Union,
              all: true,
              ..
            }
        )
      )
    });
    has_join
      || has_or
      || has_quantified_array
      || has_decorr_subquery
      || has_filter_target
      || limit_pushdown::has_pushdown_candidate(plan)
  }

  /// Runs the ordered catalog-free logical optimization sequence over the main
  /// root and all reachable subquery and CTE roots.
  ///
  /// Order follows the logical rewrite pipeline:
  /// 1. `prune_columns`
  /// 2. `fold_constants_with_policy`
  /// 3. `decorrelate_subqueries`
  /// 4. `factor_or_predicates`
  /// 5. `push_predicate_down` (main root, reachable `Slot::Subquery` roots, CTE bodies)
  /// 6. `push_limit_down` (scans all `Limit` nodes across main/subquery/CTE roots)
  pub fn optimize_logical(plan: &mut PlanIr, policy: EvalPolicy) -> bool {
    if plan.node_li.is_empty() {
      return false;
    }
    let mut changed = false;
    changed |= prune_columns(plan);
    changed |= fold::fold_constants_with_policy(plan, policy);
    changed |= decorrelate_subqueries(plan);
    changed |= factor_or_predicates(plan);
    changed |= push_predicate_down_all_roots(plan);
    changed |= limit_pushdown::push_limit_down(plan);
    changed
  }

  /// Runs the full logical and statistics-aware optimization sequence.
  ///
  /// Unlike earlier callers that gated optimization behind `has_join`, single-table
  /// queries also run `decorrelate`, `factor_or`, `push_predicate_down`,
  /// `push_limit_down`, and optional `plan_index_merge`.
  pub fn optimize_full<S: StatsCatalogSpi + ?Sized>(
    plan: &mut PlanIr,
    policy: EvalPolicy,
    stats: &S,
    catalog: Option<&impl TableMetaLookup>,
  ) -> ReorderReport {
    if plan.node_li.is_empty() {
      return ReorderReport::default();
    }
    let _ = Self::optimize_logical(plan, policy);
    let report = if plan.stmt_kind == StmtKind::Select {
      reorder_join(plan, stats)
    } else {
      ReorderReport::default()
    };
    if report.changed {
      let _ = push_predicate_down_all_roots(plan);
      let _ = limit_pushdown::push_limit_down(plan);
    }
    if let Some(catalog) = catalog
      && plan.stmt_kind == StmtKind::Select
    {
      let _ = plan_index_merge(plan, catalog, stats);
      let _ = plan_hnsw_ann(plan, catalog);
    }
    report
  }
}

/// Runs [`predicate_pushdown::push_predicate_down`] over `target` by
/// temporarily swapping `plan.root`, returning the rewritten root id and
/// whether any change occurred.
fn push_predicate_down_at(plan: &mut PlanIr, target: PlanId) -> (PlanId, bool) {
  let saved = plan.root;
  plan.root = target;
  let changed = predicate_pushdown::push_predicate_down(plan);
  let new_target = plan.root;
  plan.root = saved;
  (new_target, changed)
}

/// Runs predicate pushdown over the main root, all `Slot::Subquery` roots, and
/// the child subtrees of all CTE / DML-CTE roots.
fn push_predicate_down_all_roots(plan: &mut PlanIr) -> bool {
  let mut changed = predicate_pushdown::push_predicate_down(plan);

  // Optimize every non-side-table `Slot::Subquery` root, updating all slots
  // that share the rewritten root id.
  let mut sub_roots: Vec<PlanId> = Vec::new();
  for (sub_plan, _) in super::expr_util::collect_reachable_subquery_li(&plan.as_ref()) {
    if sub_plan != plan.root
      && sub_plan.index() < plan.node_li.len()
      && !predicate_pushdown::is_side_table_root(plan, sub_plan)
      && !sub_roots.contains(&sub_plan)
    {
      sub_roots.push(sub_plan);
    }
  }
  for sub_root in sub_roots {
    let (new_root, did_change) = push_predicate_down_at(plan, sub_root);
    if did_change {
      changed = true;
    }
    if new_root != sub_root {
      for slot in &mut plan.slot_li {
        if let Slot::Subquery(reference) = slot
          && reference.plan == sub_root
        {
          reference.plan = new_root;
        }
      }
    }
  }

  // Keep CTE and DML-CTE root `PlanId`s intact so `cte_of` / `CteRef` /
  // `dml_cte_li` remain valid, while still pushing predicates inside their
  // child subtrees.
  let mut body_roots: Vec<PlanId> = Vec::with_capacity(plan.cte_li.len() + plan.dml_cte_li.len());
  for cte in &plan.cte_li {
    if !body_roots.contains(&cte.body) {
      body_roots.push(cte.body);
    }
  }
  for &(dml_root, _) in &plan.dml_cte_li {
    if !body_roots.contains(&dml_root) {
      body_roots.push(dml_root);
    }
  }
  for body_root in body_roots {
    if plan.recursive_cte_ref(body_root).is_some() {
      continue;
    }
    let child_li: Vec<PlanId> = match plan.node(body_root) {
      Some(
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Lateral { input, .. }
        | PlanNode::CteRef(input),
      ) => vec![*input],
      Some(PlanNode::Aggregate(agg)) => vec![agg.input],
      Some(PlanNode::Window(win)) => vec![win.input],
      Some(PlanNode::Join(join)) => vec![join.left, join.right],
      Some(PlanNode::SetOp { left, right, .. }) => vec![*left, *right],
      _ => Vec::new(),
    };
    let mut new_child_li = Vec::with_capacity(child_li.len());
    let mut body_changed = false;
    for child in child_li {
      if predicate_pushdown::is_side_table_root(plan, child) {
        new_child_li.push(child);
        continue;
      }
      let (new_child, did_change) = push_predicate_down_at(plan, child);
      if did_change {
        changed = true;
        body_changed = true;
      }
      new_child_li.push(new_child);
    }
    if !body_changed {
      continue;
    }
    match plan.node_mut(body_root) {
      Some(
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Lateral { input, .. }
        | PlanNode::CteRef(input),
      ) => {
        if let Some(&first) = new_child_li.first() {
          *input = first;
        }
      }
      Some(PlanNode::Aggregate(agg)) => {
        if let Some(&first) = new_child_li.first() {
          agg.input = first;
        }
      }
      Some(PlanNode::Window(win)) => {
        if let Some(&first) = new_child_li.first() {
          win.input = first;
        }
      }
      Some(PlanNode::Join(join)) => {
        if let (Some(&left), Some(&right)) = (new_child_li.first(), new_child_li.get(1)) {
          join.left = left;
          join.right = right;
        }
      }
      Some(PlanNode::SetOp { left, right, .. }) => {
        if let (Some(&l), Some(&r)) = (new_child_li.first(), new_child_li.get(1)) {
          *left = l;
          *right = r;
        }
      }
      _ => {}
    }
  }

  changed
}
