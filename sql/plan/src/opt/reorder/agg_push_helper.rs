//! Placement and safety helpers for eager partial aggregation pushdown.

use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_spi_type::SqlType;
use anydb_sql_ir::JoinKind;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  ReorderContext,
  agg_pushdown::{PendingAgg, PushedSubtree},
  cost::{col_source_li, estimate_group_cnt, estimate_subtree_row_cnt},
  selectivity::estimate_join_on_selectivity,
  tree::node_width,
};
use crate::{
  catalog::StatsCatalogSpi,
  ir::{
    AggFunc, AggItem, AggregateNode, ExprTy, JoinNode, PlanId, PlanIr, PlanNode, PlanRef, Slot,
  },
  opt::{
    expr_util::visit_expr, keyrange::is_lossless_widening_cast,
    predicate_pushdown::is_pushdown_safe_expr,
  },
};

/// Computes the downstream join survival ratio `(0, 1]` for each child of `join`.
///
/// Outer-preserving sides (`LEFT` of `LEFT JOIN`, `RIGHT` of `RIGHT JOIN`)
/// keep `parent_survival` unchanged because unmatched rows survive the join.
pub(super) fn join_child_survivals<S: StatsCatalogSpi + ?Sized>(
  plan: &PlanRef<'_>,
  join: &JoinNode,
  parent_survival: f64,
  stats: &S,
) -> (f64, f64) {
  let left_filter = join.kind != JoinKind::Left;
  let right_filter = join.kind != JoinKind::Right;
  if !left_filter && !right_filter {
    return (parent_survival, parent_survival);
  }
  let mut src_memo = HashMap::new();
  let (Some(left_src_li), Some(right_src_li)) = (
    col_source_li(plan, join.left, &mut src_memo),
    col_source_li(plan, join.right, &mut src_memo),
  ) else {
    return (parent_survival, parent_survival);
  };
  let join_sel = join.on.map_or(1.0, |on| {
    estimate_join_on_selectivity(plan, on, &left_src_li, &right_src_li, stats)
  });
  let left_survival = if left_filter {
    let peer_rows = estimate_subtree_row_cnt(plan, join.right, stats);
    (parent_survival * (peer_rows * join_sel).clamp(1e-9, 1.0)).clamp(1e-9, 1.0)
  } else {
    parent_survival
  };
  let right_survival = if right_filter {
    let peer_rows = estimate_subtree_row_cnt(plan, join.left, stats);
    (parent_survival * (peer_rows * join_sel).clamp(1e-9, 1.0)).clamp(1e-9, 1.0)
  } else {
    parent_survival
  };
  (left_survival, right_survival)
}

pub(super) struct PlaceAggReq<'a> {
  pub(super) target_id: PlanId,
  pub(super) gby_cols: &'a [u32],
  pub(super) agg_items: &'a [PendingAgg],
  pub(super) slot_ty: &'a HashMap<u32, ExprTy>,
  pub(super) join_survival: f64,
}

pub(super) fn try_place_partial_agg<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  req: PlaceAggReq<'_>,
  ctx: &ReorderContext<'_, S>,
) -> Option<PushedSubtree> {
  let PlaceAggReq {
    target_id,
    gby_cols: req_gby_cols,
    agg_items,
    slot_ty,
    join_survival,
  } = req;
  if ctx.dml_cte_set.contains(&target_id)
    || plan.sequence_of(target_id).is_some()
    || plan.hierarchy_of(target_id).is_some()
    || subtree_has_lock(plan, target_id)
  {
    return None;
  }

  let orig_width = {
    let plan_ref = plan.as_ref();
    let child_rows = estimate_subtree_row_cnt(&plan_ref, target_id, ctx.stats);
    let min_rows = if req_gby_cols.is_empty() { 2.0 } else { 4.0 };
    if child_rows < min_rows {
      return None;
    }
    let width = node_width(&plan_ref, target_id)?;
    if req_gby_cols.is_empty() {
      if !subtree_has_table_stat(&plan_ref, target_id, ctx.stats) {
        return None;
      }
    } else {
      let mut src_memo = HashMap::new();
      let src_li = col_source_li(&plan_ref, target_id, &mut src_memo)?;
      let slot_usize: Vec<usize> = req_gby_cols.iter().map(|&s| s as usize).collect();
      let est_groups = estimate_group_cnt(child_rows, &slot_usize, &src_li, ctx.stats)?;
      let out_width = req_gby_cols.len() + agg_items.len();
      if !partial_agg_profitable(child_rows, est_groups, width, out_width, join_survival) {
        return None;
      }
    }
    width
  };

  let group_start = plan.mark_expr_ref();
  if req_gby_cols.is_empty() {
    // A dummy constant `GROUP BY 0` ensures an empty input yields 0 rows instead
    // of a single synthetic default row.
    let zero = plan
      .push_expr(
        ExprNode::Int8(0),
        ExprTy {
          sql_type: SqlType::Int8,
          nullable: false,
        },
      )
      .ok()?;
    plan.push_expr_ref(zero).ok()?;
  } else {
    for &slot in req_gby_cols {
      let ty = slot_ty.get(&slot).copied()?;
      let col = plan.push_expr(ExprNode::Column(slot), ty).ok()?;
      plan.push_expr_ref(col).ok()?;
    }
  }
  let group_li = plan.range_tail(group_start).ok()?;
  let group_out_cnt = if req_gby_cols.is_empty() {
    1
  } else {
    req_gby_cols.len()
  };

  let mut partial_agg_slot = HashMap::new();
  let agg_ref_start = plan.mark_agg_ref();
  for (idx, item) in agg_items.iter().enumerate() {
    let agg_idx = plan
      .push_agg_item(AggItem {
        func: item.func,
        arg: item.arg,
        delim: None,
        distinct: false,
        filter: None,
        order_li: 0..0,
        within_group_dir: None,
      })
      .ok()?;
    plan.push_agg_ref(agg_idx).ok()?;
    partial_agg_slot.insert(item.orig_pos, u32::try_from(group_out_cnt + idx).ok()?);
  }
  let agg_li = plan.agg_range_tail(agg_ref_start).ok()?;

  let partial_id = plan
    .push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: target_id,
      group_li,
      agg_li,
      having: None,
      grouping_set_li: Vec::new(),
    })))
    .ok()?;

  let mut gby_slot_map = vec![0u32; orig_width];
  for (pos, &slot) in req_gby_cols.iter().enumerate() {
    if let Some(dst) = gby_slot_map.get_mut(slot as usize) {
      *dst = u32::try_from(pos).ok()?;
    }
  }

  Some(PushedSubtree {
    new_root: partial_id,
    new_width: group_out_cnt + agg_items.len(),
    gby_slot_map,
    partial_agg_slot,
  })
}

/// Compares estimated execution cost with and without a partial aggregate on
/// one join input (aligned with the `cost.rs` unit scale: `0.01` per row and
/// `0.1` fixed operator overhead), accounting for selective downstream joins,
/// cache/spill overhead on high-cardinality group tables, row-width narrowing
/// and final aggregate input savings.
fn partial_agg_profitable(
  child_rows: f64,
  est_groups: f64,
  in_width: usize,
  out_width: usize,
  join_survival: f64,
) -> bool {
  const OP_FIXED_COST: f64 = 0.1;
  const HASH_ROW_COST: f64 = 0.01;
  const HASH_GROUP_BUILD_COST: f64 = 0.02;
  const HASH_CACHE_GROUP_LIMIT: f64 = 16_384.0;
  const HIGH_GROUP_PENALTY_SLOPE: f64 = 0.5;
  const JOIN_BASE_COST: f64 = 0.01;
  const WIDTH_WEIGHT: f64 = 0.1;
  const MIN_SURVIVAL_GAIN: f64 = 4.0;

  let rows = child_rows.max(1.0);
  let groups = est_groups.clamp(1.0, rows);
  let survival = join_survival.clamp(1e-9, 1.0);
  let post_join_rows = (rows * survival).max(1.0);

  // When a selective peer join already shrinks surviving rows near or below
  // a high-cardinality group count, aggregating before the join wastes
  // CPU/memory and risks spilling a large hash table whose groups are discarded.
  if groups > HASH_CACHE_GROUP_LIMIT
    && survival < 1.0
    && post_join_rows <= groups * MIN_SURVIVAL_GAIN
  {
    return false;
  }

  let w_in = in_width.max(1) as f64;
  let w_out = out_width.max(1) as f64;
  let join_in_row = JOIN_BASE_COST * WIDTH_WEIGHT.mul_add(w_in, 1.0);
  let join_out_row = JOIN_BASE_COST * WIDTH_WEIGHT.mul_add(w_out, 1.0);
  let group_factor = if groups > HASH_CACHE_GROUP_LIMIT {
    HIGH_GROUP_PENALTY_SLOPE.mul_add((groups / HASH_CACHE_GROUP_LIMIT).log2(), 1.0)
  } else {
    1.0
  };

  let no_push_final_groups = groups.min(post_join_rows);
  let no_push_cost = rows * join_in_row
    + post_join_rows * (join_in_row + HASH_ROW_COST)
    + no_push_final_groups * HASH_GROUP_BUILD_COST;
  let partial_agg_cost = OP_FIXED_COST
    + rows * HASH_ROW_COST * group_factor
    + groups * HASH_GROUP_BUILD_COST * group_factor;
  let post_join_after_push = (groups * survival).max(1.0);
  let push_cost = partial_agg_cost
    + groups * join_out_row
    + post_join_after_push * (join_out_row + HASH_ROW_COST);
  push_cost < no_push_cost
}

pub(super) fn push_sided_slot(s: u32, lw: u32, left_gby: &mut Vec<u32>, right_gby: &mut Vec<u32>) {
  if s < lw {
    if !left_gby.contains(&s) {
      left_gby.push(s);
    }
  } else {
    let rel = s - lw;
    if !right_gby.contains(&rel) {
      right_gby.push(rel);
    }
  }
}

pub(super) fn is_decomposable_agg(plan: &PlanRef<'_>, item: &AggItem) -> bool {
  if item.distinct
    || item.filter.is_some()
    || !item.order_li.is_empty()
    || item.within_group_dir.is_some()
    || item.delim.is_some()
  {
    return false;
  }
  if !matches!(
    item.func,
    AggFunc::Count | AggFunc::Sum | AggFunc::Min | AggFunc::Max
  ) {
    return false;
  }
  item.arg.is_none_or(|arg| expr_agg_pushable(plan, arg))
}

fn expr_agg_pushable(plan: &PlanRef<'_>, root: ExprId) -> bool {
  is_pushdown_safe_expr(plan, root)
}

pub(super) fn expr_is_pure_no_volatile(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut ok = true;
  visit_expr(plan, root, &mut |id, node| {
    if !ok {
      return;
    }
    match node {
      ExprNode::Param(slot) => {
        if matches!(
          plan.slot_li.get(*slot as usize),
          Some(Slot::Subquery(_) | Slot::OuterRef(_) | Slot::Aggregate(_) | Slot::Window(_))
        ) {
          ok = false;
        }
      }
      ExprNode::SqlUdf(_) => ok = false,
      ExprNode::FuncCall { id: func_id, .. }
        if func_id.is_volatile() || *func_id == FuncId::ExtFunc =>
      {
        ok = false;
      }
      _ => {}
    }
    if plan.is_set_returning(id) {
      ok = false;
    }
  });
  ok
}

pub(super) fn is_safe_passthrough_expr(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut ok = true;
  visit_expr(plan, root, &mut |id, node| {
    if !ok {
      return;
    }
    if plan.is_set_returning(id) {
      ok = false;
      return;
    }
    match node {
      ExprNode::Column(_)
      | ExprNode::Null
      | ExprNode::Bool(_)
      | ExprNode::Int1(_)
      | ExprNode::Uint1(_)
      | ExprNode::Int2(_)
      | ExprNode::Uint2(_)
      | ExprNode::Int4(_)
      | ExprNode::Uint4(_)
      | ExprNode::Int8(_)
      | ExprNode::Uint8(_)
      | ExprNode::Int128(_)
      | ExprNode::Uint128(_)
      | ExprNode::Float4(_)
      | ExprNode::Float8(_)
      | ExprNode::Text(_)
      | ExprNode::Bytea(_)
      | ExprNode::Uuid(_)
      | ExprNode::Coalesce(_) => {}
      ExprNode::Cast { arg, to, type_mod }
        if !is_lossless_widening_cast(plan.expr_ty(*arg).sql_type, *to, *type_mod) =>
      {
        ok = false;
      }
      ExprNode::Param(slot) => {
        if !matches!(
          plan.slot_li.get(*slot as usize),
          Some(Slot::Literal(_) | Slot::Param(_))
        ) {
          ok = false;
        }
      }
      _ => ok = false,
    }
  });
  ok
}

pub(super) fn is_plain_col(plan: &PlanRef<'_>, expr: ExprId) -> bool {
  matches!(plan.expr.node(expr), Some(ExprNode::Column(_)))
}

pub(super) fn agg_items_all_plain_col(plan: &PlanRef<'_>, items: &[PendingAgg]) -> bool {
  items
    .iter()
    .all(|item| item.arg.is_some_and(|arg| is_plain_col(plan, arg)))
}

pub(super) fn has_count_or_sum(items: &[PendingAgg]) -> bool {
  items
    .iter()
    .any(|item| matches!(item.func, AggFunc::Count | AggFunc::Sum))
}

pub(super) fn collect_expr_cols(
  plan: &PlanRef<'_>,
  root: ExprId,
  cols: &mut Vec<u32>,
  slot_ty: &mut HashMap<u32, ExprTy>,
) {
  visit_expr(plan, root, &mut |id, node| {
    if let ExprNode::Column(slot) = node {
      if !cols.contains(slot) {
        cols.push(*slot);
      }
      slot_ty.entry(*slot).or_insert_with(|| plan.expr_ty(id));
    }
  });
}

fn subtree_has_lock(plan: &PlanIr, root: PlanId) -> bool {
  if plan.lock_li.is_empty() {
    return false;
  }
  let mut visited = HashSet::new();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if !visited.insert(id) {
      continue;
    }
    if plan.lock_li.iter().any(|lock| lock.plan == id) {
      return true;
    }
    match plan.node(id) {
      Some(
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Lateral { input, .. }
        | PlanNode::CteRef(input),
      ) => stack.push(*input),
      Some(PlanNode::Aggregate(agg)) => stack.push(agg.input),
      Some(PlanNode::Window(win)) => stack.push(win.input),
      Some(PlanNode::Join(join)) => {
        stack.push(join.left);
        stack.push(join.right);
      }
      Some(PlanNode::SetOp { left, right, .. }) => {
        stack.push(*left);
        stack.push(*right);
      }
      _ => {}
    }
  }
  false
}

fn subtree_has_table_stat<S: StatsCatalogSpi + ?Sized>(
  plan: &PlanRef<'_>,
  root: PlanId,
  stats: &S,
) -> bool {
  let mut visited = HashSet::new();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if !visited.insert(id) {
      continue;
    }
    match plan.node(id) {
      Some(PlanNode::Scan(scan)) => {
        if stats.table_stat(scan.table_id).is_some() {
          return true;
        }
      }
      Some(PlanNode::IndexScan(scan)) => {
        if stats.table_stat(scan.table_id).is_some() {
          return true;
        }
      }
      Some(
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Lateral { input, .. }
        | PlanNode::CteRef(input),
      ) => stack.push(*input),
      Some(PlanNode::Aggregate(agg)) => stack.push(agg.input),
      Some(PlanNode::Window(win)) => stack.push(win.input),
      Some(PlanNode::Join(join)) => {
        stack.push(join.left);
        stack.push(join.right);
      }
      Some(PlanNode::SetOp { left, right, .. }) => {
        stack.push(*left);
        stack.push(*right);
      }
      _ => {}
    }
  }
  false
}

pub(super) fn expr_has_or(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut found = false;
  visit_expr(plan, root, &mut |_, node| {
    if matches!(node, ExprNode::Or(..)) {
      found = true;
    }
  });
  found
}

pub(super) const fn agg_out_ty(func: AggFunc, arg_ty: Option<SqlType>) -> SqlType {
  let arg = match arg_ty {
    Some(ty) => ty,
    None => SqlType::Int8,
  };
  match func {
    AggFunc::Count => SqlType::Int8,
    AggFunc::Sum => match arg {
      SqlType::Int1
      | SqlType::Uint1
      | SqlType::Int2
      | SqlType::Uint2
      | SqlType::Int4
      | SqlType::Uint4 => SqlType::Int8,
      SqlType::Float4 => SqlType::Float4,
      SqlType::Float8 => SqlType::Float8,
      _ => SqlType::Numeric,
    },
    AggFunc::Min | AggFunc::Max => match arg {
      SqlType::Unknown => SqlType::Text,
      other => other,
    },
    _ => SqlType::Numeric,
  }
}
