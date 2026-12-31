//! Outer-join build-side swap heuristics over `PlanIr`.

use anydb_expr::{ExprId, ExprNode};
use anydb_sql_ir::JoinKind;
use ihash::{HashMap, HashSet, HashSetExt};

use super::{
  ReorderContext, SubtreeOut,
  cost::{estimate_subtree_row_cnt, has_equi_conjunct},
  remap::ExprRemapper,
};
use crate::{
  catalog::StatsCatalogSpi,
  ir::{JoinNode, PlanId, PlanIr, PlanNode, PlanRef, Slot},
  opt::expr_util::visit_expr,
};

/// Maximum ratio of the smaller side to the larger side that still triggers
/// an outer-join build-side swap, avoiding cost-model noise on near-ties.
const OUTER_JOIN_BUILD_SWAP_RATIO: f64 = 0.8;

/// Swaps a `LEFT`/`RIGHT` equi-join when the left input is substantially smaller
/// than the right so the hash build uses the smaller side.
pub(super) fn maybe_swap_outer_join_build_side<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  join: &mut JoinNode,
  left_out: &SubtreeOut,
  right_out: &SubtreeOut,
  is_lateral_right: bool,
  ctx: &mut ReorderContext<'_, S>,
) -> Option<Vec<u32>> {
  if !matches!(join.kind, JoinKind::Left | JoinKind::Right)
    || is_lateral_right
    || matches!(plan.node(join.left), Some(PlanNode::Lateral { .. }))
    || matches!(plan.node(join.right), Some(PlanNode::Lateral { .. }))
  {
    return None;
  }
  let (Some(on), Some(lw), Some(rw)) = (join.on, left_out.width, right_out.width) else {
    return None;
  };
  let plan_ref = plan.as_ref();
  if expr_has_outer_ref(&plan_ref, on)
    || !has_equi_conjunct(&plan_ref, on, lw)
    || !subtree_has_stats(&plan_ref, join.left, ctx.stats)
    || !subtree_has_stats(&plan_ref, join.right, ctx.stats)
  {
    return None;
  }
  let left_rows = estimate_subtree_row_cnt(&plan_ref, join.left, ctx.stats);
  let right_rows = estimate_subtree_row_cnt(&plan_ref, join.right, ctx.stats);
  if !(left_rows.is_finite()
    && right_rows.is_finite()
    && left_rows > 0.0
    && right_rows > 0.0
    && left_rows <= right_rows * OUTER_JOIN_BUILD_SWAP_RATIO)
  {
    return None;
  }
  let total_width = lw.checked_add(rw)?;
  if u32::try_from(total_width).is_err()
    || (!left_out.slot_map.is_empty() && left_out.slot_map.len() < lw)
    || (!right_out.slot_map.is_empty() && right_out.slot_map.len() < rw)
  {
    return None;
  }
  let mut swap_map = vec![0_u32; total_width];
  for (slot, dst) in swap_map[..lw].iter_mut().enumerate() {
    *dst = u32::try_from(rw + slot).ok()?;
  }
  for (slot, dst) in swap_map[lw..].iter_mut().enumerate() {
    *dst = u32::try_from(slot).ok()?;
  }
  let empty_sub: HashMap<PlanId, PlanId> = HashMap::default();
  let mut remapper = ExprRemapper::default();
  let mut remapped_outer = HashSet::new();
  let new_on = remapper.remap(plan, on, &swap_map, &empty_sub, &mut remapped_outer)?;
  let rw_u32 = u32::try_from(rw).ok()?;
  let mut map = Vec::with_capacity(total_width);
  for slot in 0..lw {
    let inner = if left_out.slot_map.is_empty() {
      u32::try_from(slot).ok()?
    } else {
      *left_out.slot_map.get(slot)?
    };
    map.push(rw_u32.checked_add(inner)?);
  }
  for slot in 0..rw {
    let inner = if right_out.slot_map.is_empty() {
      u32::try_from(slot).ok()?
    } else {
      *right_out.slot_map.get(slot)?
    };
    map.push(inner);
  }
  let old_left = join.left;
  let old_right = join.right;
  join.kind = match join.kind {
    JoinKind::Left => JoinKind::Right,
    JoinKind::Right => JoinKind::Left,
    other => other,
  };
  join.left = old_right;
  join.right = old_left;
  join.on = Some(new_on);
  ctx.changed = true;
  Some(map)
}

/// Whether an expression reads any enclosing row through `Slot::OuterRef`.
fn expr_has_outer_ref(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut found = false;
  visit_expr(plan, root, &mut |_, node| {
    if let ExprNode::Param(slot) = node
      && matches!(plan.slot_li.get(*slot as usize), Some(Slot::OuterRef(_)))
    {
      found = true;
    }
  });
  found
}

/// Whether every base table in a subtree has `ANALYZE` statistics available.
fn subtree_has_stats<S: StatsCatalogSpi + ?Sized>(
  plan: &PlanRef<'_>,
  root: PlanId,
  stats: &S,
) -> bool {
  let mut stack = vec![root];
  let mut visited = 0usize;
  while let Some(id) = stack.pop() {
    visited = visited.saturating_add(1);
    if visited > plan.node_li.len().saturating_add(1) {
      return false;
    }
    match plan.node(id) {
      Some(PlanNode::Scan(scan)) => {
        if stats.table_stat(scan.table_id).is_none() {
          return false;
        }
      }
      Some(PlanNode::IndexScan(scan)) => {
        if stats.table_stat(scan.table_id).is_none() {
          return false;
        }
      }
      Some(PlanNode::SingleRow) | Some(PlanNode::Values(_)) => {}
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
      _ => return false,
    }
  }
  true
}
