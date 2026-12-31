//! Disjunctive `OR` multi-index union (`IndexMerge`) path planning.
//!
//! Recognizes disjunctive `OR` predicates over a base-table scan where every
//! branch matches a usable secondary index or primary-key range, estimates the
//! `IndexMerge` cost (multi-branch index scan, handle sort/dedup, and sorted
//! `batch_get` lookup) against `TableScan` and single-index paths, and attaches
//! an [`IndexMergePlan`] side-table entry onto the carrier [`ScanNode`].

use anydb_base::{ColId, HandleKind, KeyBound, KeyRange, OwnedDatum, TableId};
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_expr::{BinaryOp, EvalCtx, ExprId, ExprNode, UnaryOp, cast_datum};
use anydb_index::{IndexKeyBuf, encode_key_col_into, index_prefix};
use anydb_spi_type::SqlType;
use ihash::HashMap;
use ordkey::{encode_i64_arr, prefix_end};

use crate::{
  catalog::{CatalogView, SchemaSnapshot, StatsCatalogSpi, TableSnapshot},
  ir::{IndexMergeBranch, IndexMergePlan, PlanId, PlanIr, PlanNode, PlanRef, ScanNode},
  opt::{
    index::{
      AccessPath, AccessProbe, IndexMergeBranchChoice, IndexPredicate, IndexProbe, OrBranchProbe,
      PredClass, primary_key_col_li, select_access_path, select_index_merge_path,
    },
    pipeline::DEFAULT_POINT_SELECTIVITY,
  },
};

/// Default selectivity assumed for a range predicate when column statistics are absent.
const DEFAULT_RANGE_SELECTIVITY: f64 = 0.25;
/// Maximum disjunctive arms considered in one `OR` predicate.
const MAX_OR_BRANCH_CNT: usize = 32;

/// Catalog lookup interface used by [`plan_index_merge`].
pub trait TableMetaLookup {
  /// Returns catalog metadata for `table_id`, if available.
  fn table_meta(&self, table_id: TableId) -> Option<&TableMeta>;
}

impl TableMetaLookup for HashMap<TableId, TableMeta> {
  #[inline]
  fn table_meta(&self, table_id: TableId) -> Option<&TableMeta> {
    self.get(&table_id)
  }
}

impl TableMetaLookup for SchemaSnapshot {
  #[inline]
  fn table_meta(&self, table_id: TableId) -> Option<&TableMeta> {
    self.table_by_id(table_id).map(|snap| &snap.meta)
  }
}

impl TableMetaLookup for TableSnapshot {
  #[inline]
  fn table_meta(&self, table_id: TableId) -> Option<&TableMeta> {
    (self.meta.table_id == table_id).then_some(&self.meta)
  }
}

impl TableMetaLookup for [TableSnapshot] {
  fn table_meta(&self, table_id: TableId) -> Option<&TableMeta> {
    self
      .iter()
      .find(|snap| snap.meta.table_id == table_id)
      .map(|snap| &snap.meta)
  }
}

impl TableMetaLookup for Vec<TableSnapshot> {
  fn table_meta(&self, table_id: TableId) -> Option<&TableMeta> {
    self.as_slice().table_meta(table_id)
  }
}

impl TableMetaLookup for [TableMeta] {
  fn table_meta(&self, table_id: TableId) -> Option<&TableMeta> {
    self.iter().find(|meta| meta.table_id == table_id)
  }
}

impl TableMetaLookup for Vec<TableMeta> {
  fn table_meta(&self, table_id: TableId) -> Option<&TableMeta> {
    self.as_slice().table_meta(table_id)
  }
}

#[derive(Clone)]
struct ColPred {
  col_id: ColId,
  col_ty: SqlType,
  op: BinaryOp,
  lit_expr: ExprId,
  class: PredClass,
  selectivity: f64,
  correlation: f64,
}

/// Plans `IndexMerge` multi-index `OR` union paths across `plan`.
///
/// Scans base-table `ScanNode`s (and any `Filter` chain directly above them)
/// for disjunctive `OR` predicates where each branch matches an index or
/// primary-key range and the combined `IndexMerge` cost beats `TableScan` and
/// single-index alternatives.
///
/// Returns `true` when at least one `ScanNode` receives an [`IndexMergePlan`].
pub fn plan_index_merge<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  catalog: &impl TableMetaLookup,
  stats: &S,
) -> bool {
  if plan.node_li.is_empty() {
    return false;
  }

  // Map each scan node to the chain of single-consumer `Filter` predicates above it.
  let node_cnt = plan.node_li.len();
  let mut parent_li: Vec<Vec<PlanId>> = vec![Vec::new(); node_cnt];
  for (idx, node) in plan.node_li.iter().enumerate() {
    let Ok(parent_id) = u32::try_from(idx).map(PlanId) else {
      continue;
    };
    match node {
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => {
        if let Some(slot) = parent_li.get_mut(input.index()) {
          slot.push(parent_id);
        }
      }
      PlanNode::Aggregate(agg) => {
        if let Some(slot) = parent_li.get_mut(agg.input.index()) {
          slot.push(parent_id);
        }
      }
      PlanNode::Window(win) => {
        if let Some(slot) = parent_li.get_mut(win.input.index()) {
          slot.push(parent_id);
        }
      }
      PlanNode::Join(join) => {
        if let Some(slot) = parent_li.get_mut(join.left.index()) {
          slot.push(parent_id);
        }
        if let Some(slot) = parent_li.get_mut(join.right.index()) {
          slot.push(parent_id);
        }
      }
      PlanNode::SetOp { left, right, .. } => {
        if let Some(slot) = parent_li.get_mut(left.index()) {
          slot.push(parent_id);
        }
        if let Some(slot) = parent_li.get_mut(right.index()) {
          slot.push(parent_id);
        }
      }
      _ => {}
    }
  }

  let mut chosen_li: Vec<(PlanId, IndexMergePlan)> = Vec::new();
  {
    let plan_ref = plan.as_ref();
    for (idx, node) in plan_ref.node_li.iter().enumerate() {
      let Ok(scan_id) = u32::try_from(idx).map(PlanId) else {
        continue;
      };
      let PlanNode::Scan(scan) = node else {
        continue;
      };
      if plan_ref.index_merge_of(scan_id).is_some()
        || plan_ref.is_rls_scan(scan_id)
        || !scan.sys_col_li.is_empty()
        || plan_ref.lock_li.iter().any(|lock| lock.plan == scan_id)
      {
        continue;
      }
      let Some(meta) = catalog.table_meta(scan.table_id) else {
        continue;
      };
      let mut root_pred_li = Vec::new();
      if let Some(filter) = scan.filter {
        root_pred_li.push(filter);
      }
      let mut cur = scan_id;
      while let Some(consumers) = parent_li.get(cur.index()) {
        let [next_id] = consumers.as_slice() else {
          break;
        };
        let Some(PlanNode::Filter { pred, .. }) = plan_ref.node(*next_id) else {
          break;
        };
        root_pred_li.push(*pred);
        cur = *next_id;
      }
      if root_pred_li.is_empty() {
        continue;
      }
      if let Some(merge_plan) =
        try_plan_scan_index_merge(&plan_ref, scan, meta, stats, &root_pred_li)
      {
        chosen_li.push((scan_id, merge_plan));
      }
    }
  }

  let changed = !chosen_li.is_empty();
  for (scan_id, merge_plan) in chosen_li {
    plan.push_index_merge(scan_id, merge_plan);
  }
  changed
}

fn try_plan_scan_index_merge<S: StatsCatalogSpi + ?Sized>(
  plan: &PlanRef<'_>,
  scan: &ScanNode,
  meta: &TableMeta,
  stats: &S,
  root_pred_li: &[ExprId],
) -> Option<IndexMergePlan> {
  let scan_col_li = plan
    .col_ref_li
    .get(scan.col_li.start as usize..scan.col_li.end as usize)?;
  let mut conjunct_li = Vec::new();
  for &pred in root_pred_li {
    collect_and_conjuncts(plan, pred, &mut conjunct_li);
  }
  if conjunct_li.is_empty() {
    return None;
  }

  let table_row_cnt = stats.table_row_cnt(scan.table_id);
  let row_width = estimate_row_width(meta, scan_col_li);

  // Compute the best single-index cost from any top-level non-OR conjuncts so
  // `IndexMerge` is never chosen over an already cheaper single index scan.
  let mut single_pred_li = Vec::new();
  let mut single_sel = 1.0_f64;
  let mut single_corr = 0.0_f64;
  let mut has_single_corr = false;
  for &expr in &conjunct_li {
    if !matches!(plan.expr.node(expr), Some(ExprNode::Or(_, _)))
      && let Some(cp) = extract_col_pred(plan, expr, scan_col_li, meta, stats)
    {
      single_sel *= cp.selectivity;
      if !has_single_corr {
        single_corr = cp.correlation;
        has_single_corr = true;
      }
      single_pred_li.push(IndexPredicate {
        col_id: cp.col_id,
        class: cp.class,
      });
    }
  }
  let best_single_cost = if single_pred_li.is_empty() {
    None
  } else {
    let (path, _, cost) = select_access_path(
      meta,
      &AccessProbe {
        probe: IndexProbe {
          pred_li: &single_pred_li,
          projection_li: scan_col_li,
          order_col_li: &[],
          ..IndexProbe::default()
        },
        table_row_cnt,
        selectivity: single_sel.clamp(0.0, 1.0),
        correlation: single_corr,
        row_width,
      },
    );
    (path != AccessPath::TableScan).then_some(cost.total_cost)
  };

  let mut best_plan: Option<IndexMergePlan> = None;
  for &expr in &conjunct_li {
    if !matches!(plan.expr.node(expr), Some(ExprNode::Or(_, _))) {
      continue;
    }
    let or_ctx = OrPlanCtx {
      plan,
      scan,
      scan_col_li,
      meta,
      stats,
      table_row_cnt,
      row_width,
    };
    let Some(candidate) = try_plan_or_expr(&or_ctx, expr) else {
      continue;
    };
    if let Some(single_cost) = best_single_cost
      && candidate.estimated_cost >= single_cost
    {
      continue;
    }
    if best_plan
      .as_ref()
      .is_none_or(|cur| candidate.estimated_cost < cur.estimated_cost)
    {
      best_plan = Some(candidate);
    }
  }
  best_plan
}

mod branch;
mod predicate;

use branch::{OrPlanCtx, try_plan_or_expr};
use predicate::{collect_and_conjuncts, extract_col_pred};

fn estimate_row_width(meta: &TableMeta, scan_col_li: &[ColId]) -> f64 {
  let mut width = 0.0_f64;
  for &col_id in scan_col_li {
    let ty = meta.column(col_id).map_or(SqlType::Int8, |c| c.pg_type);
    width += match ty {
      SqlType::Bool | SqlType::Int1 | SqlType::Uint1 => 1.0,
      SqlType::Int2 | SqlType::Uint2 => 2.0,
      SqlType::Int4 | SqlType::Uint4 | SqlType::Float4 | SqlType::Date | SqlType::Oid => 4.0,
      SqlType::MacAddr => 6.0,
      SqlType::Int8
      | SqlType::Uint8
      | SqlType::Float8
      | SqlType::Timestamp
      | SqlType::TimestampTz
      | SqlType::Time
      | SqlType::MacAddr8 => 8.0,
      SqlType::Int128 | SqlType::Uint128 | SqlType::Uuid | SqlType::Hash16 => 16.0,
      SqlType::Hash32 => 32.0,
      _ => 32.0,
    };
  }
  width.max(8.0)
}
