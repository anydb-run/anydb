//! Bounded reuse of identical `Scan` and `Aggregate` subplans.
//!
//! When two structurally identical leaves appear in one query, the second one
//! is redirected to the first and the shared body is declared as a materialized
//! CTE so the executor scans it once and replays the rows. Reuse is limited to
//! small estimated inputs so the materialized buffer stays bounded and cannot
//! regress peak memory on fact-table scans.

use core::ops::Range;

use anydb_expr::{ExprId, ExprNode};
use anydb_spi_type::SqlType;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{ReorderContext, agg_push_helper::agg_out_ty, cost::estimate_subtree_row_cnt};
use crate::{
  catalog::StatsCatalogSpi,
  ir::{AggregateNode, CtePlan, PlanId, PlanIr, PlanNode, PlanRef, ScanNode},
  opt::predicate_pushdown::is_pushdown_safe_expr,
};

/// Largest estimated shared subplan allowed to materialize in memory.
const COMMON_SUBPLAN_MAX_ROWS: f64 = 16_384.0;

/// Deduplicates identical small scan and aggregate subplans reachable from `root`.
///
/// Returns `true` when at least one node was shared and a materialized CTE was
/// registered.
pub(super) fn reuse_common_subplan<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  root: PlanId,
  ctx: &ReorderContext<'_, S>,
) -> bool {
  let mut changed = false;
  changed |= reuse_scans(plan, root, ctx);
  changed |= reuse_aggregates(plan, root, ctx);
  changed
}

fn reuse_scans<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  root: PlanId,
  ctx: &ReorderContext<'_, S>,
) -> bool {
  let candidates = collect_candidates(plan, root);
  let mut canonical_li: Vec<PlanId> = Vec::new();
  let mut replaced: HashMap<PlanId, PlanId> = HashMap::new();
  for id in candidates {
    if ctx.parent_cnt.get(id.index()).copied().unwrap_or(0) > 1 {
      continue;
    }
    let Some(PlanNode::Scan(scan)) = plan.node(id).cloned() else {
      continue;
    };
    if !scan_reusable(plan, id, &scan)
      || estimate_subtree_row_cnt(&plan.as_ref(), id, ctx.stats) > COMMON_SUBPLAN_MAX_ROWS
    {
      continue;
    }
    let Some(out_ty) = scan_out_ty(&plan.as_ref(), &scan, ctx.stats) else {
      continue;
    };
    if let Some(&canonical) = canonical_li
      .iter()
      .find(|&&other| scan_eq(&plan.as_ref(), other, &scan))
    {
      replaced.insert(id, canonical);
      if !plan.cte_li.iter().any(|cte| cte.body == canonical) {
        plan.cte_li.push(CtePlan {
          body: canonical,
          out_ty,
          materialized: true,
        });
      }
    } else {
      canonical_li.push(id);
    }
  }
  if replaced.is_empty() {
    return false;
  }
  apply_replacements(plan, &replaced);
  true
}

fn reuse_aggregates<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  root: PlanId,
  ctx: &ReorderContext<'_, S>,
) -> bool {
  let candidates = collect_candidates(plan, root);
  let mut canonical_li: Vec<PlanId> = Vec::new();
  let mut replaced: HashMap<PlanId, PlanId> = HashMap::new();
  for id in candidates {
    if ctx.parent_cnt.get(id.index()).copied().unwrap_or(0) > 1 {
      continue;
    }
    let Some(PlanNode::Aggregate(agg)) = plan.node(id).cloned() else {
      continue;
    };
    if agg.having.is_some()
      || !agg.grouping_set_li.is_empty()
      || !agg_reusable(&plan.as_ref(), &agg)
      || estimate_subtree_row_cnt(&plan.as_ref(), id, ctx.stats) > COMMON_SUBPLAN_MAX_ROWS
    {
      continue;
    }
    let Some(out_ty) = agg_out_ty_li(&plan.as_ref(), &agg) else {
      continue;
    };
    if let Some(&canonical) = canonical_li
      .iter()
      .find(|&&other| agg_eq(&plan.as_ref(), other, id))
    {
      replaced.insert(id, canonical);
      if !plan.cte_li.iter().any(|cte| cte.body == canonical) {
        plan.cte_li.push(CtePlan {
          body: canonical,
          out_ty,
          materialized: true,
        });
      }
    } else {
      canonical_li.push(id);
    }
  }
  if replaced.is_empty() {
    return false;
  }
  apply_replacements(plan, &replaced);
  true
}

/// Collects nodes reachable through structural plan children, skipping side
/// tables and CTE references.
fn collect_candidates(plan: &PlanIr, root: PlanId) -> Vec<PlanId> {
  let mut out = Vec::new();
  let mut visited = HashSet::new();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if !visited.insert(id) {
      continue;
    }
    let Some(node) = plan.node(id) else {
      continue;
    };
    let side_root = plan.recursive_cte_ref(id).is_some()
      || plan.sequence_of(id).is_some()
      || plan.hierarchy_of(id).is_some()
      || plan.cte_of(id).is_some()
      || plan.dml_cte_li.iter().any(|(root, _)| *root == id);
    if side_root {
      continue;
    }
    out.push(id);
    if matches!(node, PlanNode::CteRef(_)) {
      continue;
    }
    let mut child_li = Vec::new();
    push_child_li(node, &mut child_li);
    stack.extend(child_li);
  }
  out
}

fn push_child_li(node: &PlanNode, out: &mut Vec<PlanId>) {
  match node {
    // A `Lateral` body is evaluated per outer row and may carry outer
    // references, so its children must never be hoisted into a shared CTE.
    PlanNode::Lateral { .. } => {}
    PlanNode::Filter { input, .. }
    | PlanNode::Project { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::CteRef(input) => out.push(*input),
    PlanNode::Aggregate(agg) => out.push(agg.input),
    PlanNode::Window(win) => out.push(win.input),
    PlanNode::Join(join) => {
      out.push(join.left);
      out.push(join.right);
    }
    PlanNode::SetOp { left, right, .. } => {
      out.push(*left);
      out.push(*right);
    }
    PlanNode::Explain(explain) => out.push(explain.input),
    _ => {}
  }
}

fn apply_replacements(plan: &mut PlanIr, map: &HashMap<PlanId, PlanId>) {
  let resolve = |id: PlanId| map.get(&id).copied().unwrap_or(id);
  for node in &mut plan.node_li {
    match node {
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => *input = resolve(*input),
      PlanNode::Aggregate(agg) => agg.input = resolve(agg.input),
      PlanNode::Window(win) => win.input = resolve(win.input),
      PlanNode::Join(join) => {
        join.left = resolve(join.left);
        join.right = resolve(join.right);
      }
      PlanNode::SetOp { left, right, .. } => {
        *left = resolve(*left);
        *right = resolve(*right);
      }
      PlanNode::Explain(explain) => explain.input = resolve(explain.input),
      _ => {}
    }
  }
  plan.root = resolve(plan.root);
}

fn scan_reusable(plan: &PlanIr, id: PlanId, scan: &ScanNode) -> bool {
  !plan.is_rls_scan(id)
    && plan.index_merge_of(id).is_none()
    && plan.sample_of(id).is_none()
    && scan.sys_col_li.is_empty()
    && scan
      .filter
      .is_none_or(|pred| is_pushdown_safe_expr(&plan.as_ref(), pred))
}

fn scan_out_ty<S: StatsCatalogSpi + ?Sized>(
  plan: &PlanRef<'_>,
  scan: &ScanNode,
  stats: &S,
) -> Option<Vec<SqlType>> {
  let col_slice = plan
    .col_ref_li
    .get(scan.col_li.start as usize..scan.col_li.end as usize)?;
  let mut out = Vec::with_capacity(col_slice.len());
  for &col in col_slice {
    let kind = stats.col_stat(scan.table_id, col)?.kind;
    if kind == SqlType::Unknown {
      return None;
    }
    out.push(kind);
  }
  Some(out)
}

fn scan_eq(plan: &PlanRef<'_>, a_id: PlanId, b: &ScanNode) -> bool {
  let Some(PlanNode::Scan(a)) = plan.node(a_id) else {
    return false;
  };
  let (Some(a_col), Some(b_col)) = (
    plan
      .col_ref_li
      .get(a.col_li.start as usize..a.col_li.end as usize),
    plan
      .col_ref_li
      .get(b.col_li.start as usize..b.col_li.end as usize),
  ) else {
    return false;
  };
  a.table_id == b.table_id
    && a.schema_sig == b.schema_sig
    && a.key_slot == b.key_slot
    && a.tier_policy == b.tier_policy
    && a.sys_col_li == b.sys_col_li
    && a.order_li == b.order_li
    && a_col == b_col
    && opt_expr_eq(plan, a.filter, b.filter)
}

/// Whether every aggregate input, group key and ordering key is side-effect
/// free and safe to materialize once for all former consumers.
fn agg_reusable(plan: &PlanRef<'_>, agg: &AggregateNode) -> bool {
  let Some(group_slice) = plan
    .expr_ref_li
    .get(agg.group_li.start as usize..agg.group_li.end as usize)
  else {
    return false;
  };
  if group_slice
    .iter()
    .any(|&expr| !is_pushdown_safe_expr(plan, expr))
  {
    return false;
  }
  let Some(agg_ref_slice) = plan
    .agg_ref_li
    .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
  else {
    return false;
  };
  for &agg_ref in agg_ref_slice {
    let Some(item) = plan.agg_item_li.get(agg_ref as usize) else {
      return false;
    };
    if [item.arg, item.delim, item.filter]
      .into_iter()
      .flatten()
      .any(|expr| !is_pushdown_safe_expr(plan, expr))
    {
      return false;
    }
    let Some(sort_slice) = plan
      .sort_key_li
      .get(item.order_li.start as usize..item.order_li.end as usize)
    else {
      return false;
    };
    if sort_slice
      .iter()
      .any(|key| !is_pushdown_safe_expr(plan, key.expr))
    {
      return false;
    }
  }
  true
}

fn agg_out_ty_li(plan: &PlanRef<'_>, agg: &AggregateNode) -> Option<Vec<SqlType>> {
  let group_slice = plan
    .expr_ref_li
    .get(agg.group_li.start as usize..agg.group_li.end as usize)?;
  let agg_ref_slice = plan
    .agg_ref_li
    .get(agg.agg_li.start as usize..agg.agg_li.end as usize)?;
  let mut out = Vec::with_capacity(group_slice.len() + agg_ref_slice.len());
  for &expr in group_slice {
    let ty = plan.expr_ty(expr).sql_type;
    if ty == SqlType::Unknown {
      return None;
    }
    out.push(ty);
  }
  for &agg_ref in agg_ref_slice {
    let item = plan.agg_item_li.get(agg_ref as usize)?;
    let arg_ty = item.arg.map(|arg| plan.expr_ty(arg).sql_type);
    if arg_ty == Some(SqlType::Unknown) {
      return None;
    }
    out.push(agg_out_ty(item.func, arg_ty));
  }
  Some(out)
}

fn agg_eq(plan: &PlanRef<'_>, a_id: PlanId, b_id: PlanId) -> bool {
  let (Some(PlanNode::Aggregate(a)), Some(PlanNode::Aggregate(b))) =
    (plan.node(a_id), plan.node(b_id))
  else {
    return false;
  };
  if a.input != b.input
    || a.grouping_set_li != b.grouping_set_li
    || !opt_expr_eq(plan, a.having, b.having)
  {
    return false;
  }
  let (Some(a_group), Some(b_group)) = (
    plan
      .expr_ref_li
      .get(a.group_li.start as usize..a.group_li.end as usize),
    plan
      .expr_ref_li
      .get(b.group_li.start as usize..b.group_li.end as usize),
  ) else {
    return false;
  };
  if a_group.len() != b_group.len()
    || !a_group
      .iter()
      .zip(b_group)
      .all(|(&x, &y)| expr_eq(plan, x, y))
  {
    return false;
  }
  let (Some(a_agg), Some(b_agg)) = (
    plan
      .agg_ref_li
      .get(a.agg_li.start as usize..a.agg_li.end as usize),
    plan
      .agg_ref_li
      .get(b.agg_li.start as usize..b.agg_li.end as usize),
  ) else {
    return false;
  };
  a_agg.len() == b_agg.len()
    && a_agg
      .iter()
      .zip(b_agg)
      .all(|(&x, &y)| agg_item_eq(plan, x, y))
}

fn agg_item_eq(plan: &PlanRef<'_>, a_idx: u32, b_idx: u32) -> bool {
  let (Some(a), Some(b)) = (
    plan.agg_item_li.get(a_idx as usize),
    plan.agg_item_li.get(b_idx as usize),
  ) else {
    return false;
  };
  a.func == b.func
    && a.distinct == b.distinct
    && a.within_group_dir == b.within_group_dir
    && opt_expr_eq(plan, a.arg, b.arg)
    && opt_expr_eq(plan, a.delim, b.delim)
    && opt_expr_eq(plan, a.filter, b.filter)
    && sort_range_eq(plan, a.order_li.clone(), b.order_li.clone())
}

fn sort_range_eq(plan: &PlanRef<'_>, a: Range<u32>, b: Range<u32>) -> bool {
  let (Some(a_slice), Some(b_slice)) = (
    plan.sort_key_li.get(a.start as usize..a.end as usize),
    plan.sort_key_li.get(b.start as usize..b.end as usize),
  ) else {
    return false;
  };
  a_slice.len() == b_slice.len()
    && a_slice
      .iter()
      .zip(b_slice)
      .all(|(x, y)| x.dir == y.dir && x.null_order == y.null_order && expr_eq(plan, x.expr, y.expr))
}

fn opt_expr_eq(plan: &PlanRef<'_>, a: Option<ExprId>, b: Option<ExprId>) -> bool {
  match (a, b) {
    (None, None) => true,
    (Some(a), Some(b)) => expr_eq(plan, a, b),
    _ => false,
  }
}

/// Structural expression equality ignoring expression identity.
fn expr_eq(plan: &PlanRef<'_>, a: ExprId, b: ExprId) -> bool {
  if a == b {
    return true;
  }
  let mut stack = vec![(a, b)];
  let mut seen = HashSet::new();
  while let Some((x, y)) = stack.pop() {
    if x == y {
      continue;
    }
    if !seen.insert((x.index(), y.index())) {
      continue;
    }
    if plan.expr_ty(x).sql_type != plan.expr_ty(y).sql_type {
      return false;
    }
    let (Some(nx), Some(ny)) = (plan.expr.node(x), plan.expr.node(y)) else {
      return false;
    };
    match (nx, ny) {
      (ExprNode::Unary { op: ao, arg: aa }, ExprNode::Unary { op: bo, arg: ba }) if ao == bo => {
        stack.push((*aa, *ba))
      }
      (
        ExprNode::Binary {
          op: ao,
          left: al,
          right: ar,
        },
        ExprNode::Binary {
          op: bo,
          left: bl,
          right: br,
        },
      ) if ao == bo => {
        stack.push((*al, *bl));
        stack.push((*ar, *br));
      }
      (ExprNode::And(al, ar), ExprNode::And(bl, br))
      | (ExprNode::Or(al, ar), ExprNode::Or(bl, br))
      | (ExprNode::NullIf(al, ar), ExprNode::NullIf(bl, br)) => {
        stack.push((*al, *bl));
        stack.push((*ar, *br));
      }
      (ExprNode::Not(aa), ExprNode::Not(ba)) => stack.push((*aa, *ba)),
      (
        ExprNode::IsDistinct {
          left: al,
          right: ar,
          negated: an,
        },
        ExprNode::IsDistinct {
          left: bl,
          right: br,
          negated: bn,
        },
      ) if an == bn => {
        stack.push((*al, *bl));
        stack.push((*ar, *br));
      }
      (
        ExprNode::Case {
          when_li: aw,
          default: ad,
        },
        ExprNode::Case {
          when_li: bw,
          default: bd,
        },
      ) => {
        let (Some(a_args), Some(b_args)) = (
          plan.expr.arg_slice(aw.clone()),
          plan.expr.arg_slice(bw.clone()),
        ) else {
          return false;
        };
        if a_args.len() != b_args.len() {
          return false;
        }
        stack.push((*ad, *bd));
        stack.extend(a_args.iter().copied().zip(b_args.iter().copied()));
      }
      (ExprNode::Coalesce(ar), ExprNode::Coalesce(br)) => {
        let (Some(a_args), Some(b_args)) = (
          plan.expr.arg_slice(ar.clone()),
          plan.expr.arg_slice(br.clone()),
        ) else {
          return false;
        };
        if a_args.len() != b_args.len() {
          return false;
        }
        stack.extend(a_args.iter().copied().zip(b_args.iter().copied()));
      }
      (
        ExprNode::Cast {
          arg: aa,
          to: at,
          type_mod: am,
        },
        ExprNode::Cast {
          arg: ba,
          to: bt,
          type_mod: bm,
        },
      ) if at == bt && am == bm => stack.push((*aa, *ba)),
      (ExprNode::FuncCall { id: af, arg_li: ar }, ExprNode::FuncCall { id: bf, arg_li: br })
        if af == bf =>
      {
        let (Some(a_args), Some(b_args)) = (
          plan.expr.arg_slice(ar.clone()),
          plan.expr.arg_slice(br.clone()),
        ) else {
          return false;
        };
        if a_args.len() != b_args.len() {
          return false;
        }
        stack.extend(a_args.iter().copied().zip(b_args.iter().copied()));
      }
      _ if expr_leaf_eq(nx, ny) => {}
      _ => return false,
    }
  }
  true
}

fn expr_leaf_eq(a: &ExprNode, b: &ExprNode) -> bool {
  match (a, b) {
    (ExprNode::Null, ExprNode::Null)
    | (ExprNode::Bool(_), ExprNode::Bool(_))
    | (ExprNode::Int1(_), ExprNode::Int1(_))
    | (ExprNode::Int2(_), ExprNode::Int2(_))
    | (ExprNode::Int4(_), ExprNode::Int4(_))
    | (ExprNode::Int8(_), ExprNode::Int8(_))
    | (ExprNode::Int128(_), ExprNode::Int128(_))
    | (ExprNode::Uint1(_), ExprNode::Uint1(_))
    | (ExprNode::Uint2(_), ExprNode::Uint2(_))
    | (ExprNode::Uint4(_), ExprNode::Uint4(_))
    | (ExprNode::Uint8(_), ExprNode::Uint8(_))
    | (ExprNode::Uint128(_), ExprNode::Uint128(_))
    | (ExprNode::Float4(_), ExprNode::Float4(_))
    | (ExprNode::Float8(_), ExprNode::Float8(_))
    | (ExprNode::Text(_), ExprNode::Text(_))
    | (ExprNode::Bytea(_), ExprNode::Bytea(_))
    | (ExprNode::Uuid(_), ExprNode::Uuid(_))
    | (ExprNode::Column(_), ExprNode::Column(_))
    | (ExprNode::Param(_), ExprNode::Param(_))
    | (ExprNode::SqlUdf(_), ExprNode::SqlUdf(_)) => a == b,
    _ => false,
  }
}
