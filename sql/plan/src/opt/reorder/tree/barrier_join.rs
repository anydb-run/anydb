//! Barrier join optimization helpers for outer and lateral join boundaries.

use core::mem::swap;

use anydb_base::TableId;
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_sql_ir::JoinKind;
use ihash::{HashSet, HashSetExt};

use super::{node_width, optimize_expr_subquery_li};
use crate::{
  catalog::StatsCatalogSpi,
  ir::{JoinNode, PlanId, PlanIr, PlanNode, PlanRef, Slot},
  opt::{
    expr_util::{conjunct_li, visit_expr},
    join::{JoinKindPlan, index_lookup_join_cost},
    reorder::{
      ReorderContext, SubtreeOut,
      cost::{estimate_subtree_row_cnt, has_equi_conjunct},
      optimize_subtree,
      outer_remap::remap_outer_ref_in_plan,
      outer_swap::maybe_swap_outer_join_build_side,
      remap::{ExprRemapper, and_conjunct_li},
    },
  },
};

pub(in super::super) fn optimize_barrier_join<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  id: PlanId,
  mut join: JoinNode,
  shared: bool,
  effective_allow: bool,
  ctx: &mut ReorderContext<'_, S>,
) -> SubtreeOut {
  // Barrier join (`LEFT`/`RIGHT`/`FULL` or `LATERAL`): never flatten across
  // it, but optimize each child independently and remap `join.on` +
  // `OuterRef` inside any `LATERAL` right child.
  let left_orig_w = node_width(&plan.as_ref(), join.left);
  let right_orig_w = node_width(&plan.as_ref(), join.right);
  let both_known = left_orig_w.is_some() && right_orig_w.is_some();
  let is_lateral_right = matches!(plan.node(join.right), Some(PlanNode::Lateral { .. }));

  // If `right` is `LATERAL`, optimizing `left` can remap slots even if the
  // outer join cannot propagate upward, as long as `left` width is known.
  let allow_left = if is_lateral_right {
    left_orig_w.is_some() && (!shared && (effective_allow || both_known))
  } else {
    effective_allow && both_known
  };
  let allow_right = effective_allow && both_known;

  let left_out = optimize_subtree(plan, join.left, allow_left, ctx);
  let right_out = optimize_subtree(plan, join.right, allow_right, ctx);
  join.left = left_out.root;
  join.right = right_out.root;

  if !left_out.slot_map.is_empty()
    && let Some(PlanNode::Lateral { input, depth }) = plan.node(join.right).cloned()
  {
    remap_outer_ref_in_plan(plan, input, depth, &left_out.slot_map);
  }

  let combined_map = match (
    left_out.slot_map.is_empty(),
    right_out.slot_map.is_empty(),
    left_out.width,
    right_out.width,
  ) {
    (true, true, ..) => Some(Vec::new()),
    (_, _, Some(lw), Some(rw)) => {
      combined_slot_map(lw, rw, &left_out.slot_map, &right_out.slot_map)
    }
    _ => Some(Vec::new()),
  };

  if let Some(on) = join.on {
    optimize_expr_subquery_li(plan, on, ctx);
    let map = combined_map.as_deref().unwrap_or_default();
    if !map.is_empty() || !ctx.sub_root_map.is_empty() {
      let mut remapper = ExprRemapper::default();
      let mut remapped_outer = HashSet::new();
      if let Some(new_on) = remapper.remap(plan, on, map, &ctx.sub_root_map, &mut remapped_outer) {
        join.on = Some(new_on);
      }
    }
  }
  if join.kind == JoinKind::Left
    && !is_lateral_right
    && let (Some(on), Some(left_w), Some(right_w)) = (join.on, left_out.width, right_out.width)
    && let Some((right_root, kept_on)) =
      push_left_join_inner_filter(plan, join.right, on, left_w, right_w, ctx)
  {
    join.right = right_root;
    join.on = kept_on;
    ctx.changed = true;
  }

  let mut left_w = left_out.width;
  let mut right_w = right_out.width;
  let mut swapped = false;
  let mut swapped_slot_map = Vec::new();
  let preserve_index_join =
    prefers_index_lookup_join(&plan.as_ref(), &join, left_out.width, ctx.stats);
  if !preserve_index_join
    && let Some(map) = maybe_swap_outer_join_build_side(
      plan,
      &mut join,
      &left_out,
      &right_out,
      is_lateral_right,
      ctx,
    )
  {
    swapped_slot_map = map;
    swap(&mut left_w, &mut right_w);
    swapped = true;
  }

  let phys_kind = if is_lateral_right {
    JoinKindPlan::NestedLoopJoin
  } else if let (Some(on), Some(lw)) = (join.on, left_w) {
    if has_equi_conjunct(&plan.as_ref(), on, lw) {
      JoinKindPlan::HashJoin
    } else {
      JoinKindPlan::NestedLoopJoin
    }
  } else if matches!(join.kind, JoinKind::Cross) {
    JoinKindPlan::NestedLoopJoin
  } else {
    JoinKindPlan::HashJoin
  };
  ctx.join_kind_li.insert(id, phys_kind);
  if matches!(
    join.kind,
    JoinKind::Left | JoinKind::Semi | JoinKind::AntiSemi
  ) && !is_lateral_right
    && phys_kind == JoinKindPlan::HashJoin
    && let Some(scan_table_id) = {
      let plan_ref = plan.as_ref();
      unwrap_pure_filter_scan(&plan_ref, join.right)
    }
  {
    let plan_ref = plan.as_ref();
    let left_rows = estimate_subtree_row_cnt(&plan_ref, join.left, ctx.stats);
    let base_right_rows = ctx.stats.table_row_cnt(scan_table_id).max(1.0);
    let sel = 1.0 / base_right_rows;
    let hash_cost = left_rows + base_right_rows;
    if index_lookup_join_cost(left_rows, base_right_rows, sel) < hash_cost {
      ctx.index_join_li.insert(id);
    }
  }
  if matches!(join.kind, JoinKind::Semi | JoinKind::AntiSemi)
    && !is_lateral_right
    && phys_kind == JoinKindPlan::HashJoin
    && !ctx.index_join_li.contains(&id)
  {
    let plan_ref = plan.as_ref();
    let left_rows = estimate_subtree_row_cnt(&plan_ref, join.left, ctx.stats);
    let right_rows = estimate_subtree_row_cnt(&plan_ref, join.right, ctx.stats);
    if left_rows < right_rows {
      ctx.semi_build_left_li.insert(id);
    }
  }

  // A slot map that cannot be represented leaves the output width unknown so
  // the parent never remaps across this join.
  let total_width = if combined_map.is_none() {
    None
  } else {
    match (join.kind, left_w, right_w) {
      (JoinKind::Semi | JoinKind::AntiSemi, Some(lw), _) => Some(lw),
      (JoinKind::LeftOuterSemi | JoinKind::AntiLeftOuterSemi, Some(lw), _) => Some(lw + 1),
      (_, Some(lw), Some(rw)) => Some(lw + rw),
      _ => None,
    }
  };
  let out_slot_map = match join.kind {
    JoinKind::Semi | JoinKind::AntiSemi => left_out.slot_map,
    JoinKind::LeftOuterSemi | JoinKind::AntiLeftOuterSemi => {
      if left_out.slot_map.is_empty() {
        Vec::new()
      } else if let Some(lw) = left_out.width
        && let Ok(flag_slot) = u32::try_from(lw)
      {
        let mut map = left_out.slot_map;
        map.push(flag_slot);
        map
      } else {
        Vec::new()
      }
    }
    _ => {
      if swapped {
        swapped_slot_map
      } else {
        combined_map.unwrap_or_default()
      }
    }
  };
  if let Some(slot) = plan.node_mut(id) {
    *slot = PlanNode::Join(join);
  }
  SubtreeOut {
    root: id,
    width: total_width,
    slot_map: out_slot_map,
  }
}

/// Builds the `orig_slot -> new_slot` map of a barrier join output.
///
/// Returns `None` when a slot index does not fit in `u32`.
fn combined_slot_map(
  lw: usize,
  rw: usize,
  left_map: &[u32],
  right_map: &[u32],
) -> Option<Vec<u32>> {
  let mut map = Vec::with_capacity(lw.checked_add(rw)?);
  if left_map.is_empty() {
    for slot in 0..lw {
      map.push(u32::try_from(slot).ok()?);
    }
  } else {
    map.extend_from_slice(left_map);
  }
  if right_map.is_empty() {
    for slot in 0..rw {
      map.push(u32::try_from(lw.checked_add(slot)?).ok()?);
    }
  } else {
    let lw_u32 = u32::try_from(lw).ok()?;
    for &slot in right_map {
      map.push(lw_u32.checked_add(slot)?);
    }
  }
  Some(map)
}

/// Unwraps zero or more pure `Filter` nodes over a plain base `Scan`,
/// returning the underlying table id for full-scan cost estimation.
fn unwrap_pure_filter_scan(plan: &PlanRef<'_>, mut id: PlanId) -> Option<TableId> {
  let mut steps = 0usize;
  while steps < plan.node_li.len() {
    steps = steps.saturating_add(1);
    match plan.node(id)? {
      PlanNode::Filter { input, pred } => {
        if !is_pure_filter_pred(plan, *pred) {
          return None;
        }
        id = *input;
      }
      PlanNode::Scan(scan) => {
        if plan.index_merge_of(id).is_some() || plan.sample_of(id).is_some() {
          return None;
        }
        return Some(scan.table_id);
      }
      _ => return None,
    }
  }
  None
}

fn is_pure_filter_pred(plan: &PlanRef<'_>, pred: ExprId) -> bool {
  if plan.is_set_returning(pred) {
    return false;
  }
  let mut pure = true;
  visit_expr(plan, pred, &mut |_, node| match node {
    ExprNode::Param(slot) => {
      if matches!(
        plan.slot_li.get(*slot as usize),
        Some(Slot::Subquery(_) | Slot::OuterRef(_))
      ) {
        pure = false;
      }
    }
    ExprNode::SqlUdf(_) => pure = false,
    ExprNode::FuncCall { id, .. } if id.is_volatile() || *id == FuncId::ExtFunc => {
      pure = false;
    }
    _ => {}
  });
  pure
}

/// Moves inner-only `LEFT JOIN` conditions onto the inner input.
///
/// A predicate that reads only the inner side rejects the same inner rows in
/// the join condition as in a filter on that input, while unmatched outer rows
/// still survive with NULL extension. Filtering the inner child runs through
/// the vectorized filter and local scan selection instead of the per-row join
/// residual path.
fn push_left_join_inner_filter<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  right: PlanId,
  on: ExprId,
  left_width: usize,
  right_width: usize,
  ctx: &mut ReorderContext<'_, S>,
) -> Option<(PlanId, Option<ExprId>)> {
  let conj_li = {
    let plan_ref = plan.as_ref();
    conjunct_li(&plan_ref, on)
  };
  let mut pushed_li = Vec::new();
  let mut kept_li = Vec::new();
  for conj in conj_li {
    let plan_ref = plan.as_ref();
    let mut pushable = true;
    let mut saw_col = false;
    visit_expr(&plan_ref, conj, &mut |_, node| match node {
      ExprNode::Column(slot) => {
        saw_col = true;
        if (*slot as usize) < left_width {
          pushable = false;
        }
      }
      ExprNode::Param(slot) => {
        if matches!(
          plan_ref.slot_li.get(*slot as usize),
          Some(Slot::Subquery(_) | Slot::OuterRef(_))
        ) {
          pushable = false;
        }
      }
      ExprNode::SqlUdf(_) => pushable = false,
      ExprNode::FuncCall { id, .. } if id.is_volatile() || *id == FuncId::ExtFunc => {
        pushable = false;
      }
      _ => {}
    });
    if plan_ref.is_set_returning(conj) {
      pushable = false;
    }
    if pushable && saw_col {
      pushed_li.push(conj);
    } else {
      kept_li.push(conj);
    }
  }
  if pushed_li.is_empty() {
    return None;
  }
  let mut slot_map = vec![0_u32; left_width.saturating_add(right_width)];
  for slot in 0..right_width {
    slot_map[left_width + slot] = u32::try_from(slot).ok()?;
  }
  let mut remapper = ExprRemapper::default();
  let mut remapped_outer = HashSet::new();
  let mut pred_li = Vec::with_capacity(pushed_li.len());
  for conj in pushed_li {
    pred_li.push(remapper.remap(
      plan,
      conj,
      &slot_map,
      &ctx.sub_root_map,
      &mut remapped_outer,
    )?);
  }
  let pred = and_conjunct_li(plan, &pred_li)?;
  let right_root = plan
    .push_node(PlanNode::Filter { input: right, pred })
    .ok()?;
  let kept_on = if kept_li.is_empty() {
    None
  } else {
    Some(and_conjunct_li(plan, &kept_li)?)
  };
  Some((right_root, kept_on))
}

/// Whether the original `LEFT` join orientation would select a batched
/// primary-key lookup join, which requires the lookup target on the right.
fn prefers_index_lookup_join<S: StatsCatalogSpi + ?Sized>(
  plan: &PlanRef<'_>,
  join: &JoinNode,
  left_width: Option<usize>,
  stats: &S,
) -> bool {
  if join.kind != JoinKind::Left {
    return false;
  }
  let (Some(on), Some(lw)) = (join.on, left_width) else {
    return false;
  };
  if !has_equi_conjunct(plan, on, lw) {
    return false;
  }
  let Some(scan_table_id) = unwrap_pure_filter_scan(plan, join.right) else {
    return false;
  };
  let left_rows = estimate_subtree_row_cnt(plan, join.left, stats);
  let base_right_rows = stats.table_row_cnt(scan_table_id).max(1.0);
  let sel = 1.0 / base_right_rows;
  index_lookup_join_cost(left_rows, base_right_rows, sel) < left_rows + base_right_rows
}
