//! Plan tree structural helpers for join reordering: parent counting,
//! width tracking, subquery traversal, and non-join operator optimization.

use core::{mem::swap, ops::Range};

use anydb_base::TableId;
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_sql_ir::JoinKind;
use ihash::{HashSet, HashSetExt};

use super::{
  ReorderContext, SubtreeOut,
  cost::{estimate_subtree_row_cnt, has_equi_conjunct},
  optimize_subtree,
  outer_remap::remap_outer_ref_in_plan,
  remap::{
    ExprRemapper, and_conjunct_li, range_usize, remap_agg_item_li, remap_expr_ref_range,
    remap_win_item_li,
  },
};
use crate::{
  catalog::StatsCatalogSpi,
  ir::{AggregateNode, JoinNode, PlanId, PlanIr, PlanNode, PlanRef, Slot, WindowNode},
  opt::{
    expr_util::{conjunct_li, visit_expr},
    join::{JoinKindPlan, index_lookup_join_cost},
  },
};

pub(super) fn optimize_scan_filter(
  plan: &mut PlanIr,
  filter: Option<ExprId>,
  ctx: &mut ReorderContext<'_>,
) -> Option<ExprId> {
  let expr = filter?;
  optimize_expr_subquery_li(plan, expr, ctx);
  if ctx.sub_root_map.is_empty() {
    return None;
  }
  let mut remapper = ExprRemapper::default();
  let mut remapped_outer = HashSet::new();
  remapper.remap(plan, expr, &[], &ctx.sub_root_map, &mut remapped_outer)
}

pub(super) fn optimize_project(
  plan: &mut PlanIr,
  id: PlanId,
  input: PlanId,
  item_li: Range<u32>,
  ctx: &mut ReorderContext<'_>,
) -> SubtreeOut {
  let in_out = optimize_subtree(plan, input, true, ctx);
  let mut item_vec = plan
    .project_item_li
    .get(range_usize(item_li.clone()))
    .map(<[_]>::to_vec)
    .unwrap_or_default();
  for item in &item_vec {
    optimize_expr_subquery_li(plan, item.expr, ctx);
  }
  let out_width = item_vec.len();
  let mut new_item_li = item_li;
  if !in_out.slot_map.is_empty() || !ctx.sub_root_map.is_empty() {
    let mut remapper = ExprRemapper::default();
    let mut remapped_outer = HashSet::new();
    let mut changed = false;
    for item in &mut item_vec {
      if let Some(new_expr) = remapper.remap(
        plan,
        item.expr,
        &in_out.slot_map,
        &ctx.sub_root_map,
        &mut remapped_outer,
      ) && new_expr != item.expr
      {
        item.expr = new_expr;
        changed = true;
      }
    }
    if changed
      && let (Ok(start), Ok(end)) = (
        u32::try_from(plan.project_item_li.len()),
        u32::try_from(plan.project_item_li.len() + item_vec.len()),
      )
    {
      plan.project_item_li.extend(item_vec);
      new_item_li = start..end;
    }
  }
  if let Some(slot) = plan.node_mut(id) {
    *slot = PlanNode::Project {
      input: in_out.root,
      item_li: new_item_li,
    };
  }
  SubtreeOut {
    root: id,
    width: Some(out_width),
    slot_map: Vec::new(),
  }
}

pub(super) fn optimize_agg(
  plan: &mut PlanIr,
  id: PlanId,
  mut agg: Box<AggregateNode>,
  ctx: &mut ReorderContext<'_>,
) -> SubtreeOut {
  let in_out = optimize_subtree(plan, agg.input, true, ctx);
  agg.input = in_out.root;
  if let Some(slice) = plan
    .expr_ref_li
    .get(range_usize(agg.group_li.clone()))
    .map(<[ExprId]>::to_vec)
  {
    for expr in slice {
      optimize_expr_subquery_li(plan, expr, ctx);
    }
  }
  if let Some(ref_li) = plan
    .agg_ref_li
    .get(range_usize(agg.agg_li.clone()))
    .map(<[u32]>::to_vec)
  {
    for idx in ref_li {
      if let Some(item) = plan.agg_item_li.get(idx as usize).cloned() {
        if let Some(arg) = item.arg {
          optimize_expr_subquery_li(plan, arg, ctx);
        }
        if let Some(delim) = item.delim {
          optimize_expr_subquery_li(plan, delim, ctx);
        }
        if let Some(filter) = item.filter {
          optimize_expr_subquery_li(plan, filter, ctx);
        }
      }
    }
  }
  if let Some(having) = agg.having {
    optimize_expr_subquery_li(plan, having, ctx);
  }
  if !in_out.slot_map.is_empty() || !ctx.sub_root_map.is_empty() {
    let mut remapper = ExprRemapper::default();
    let mut remapped_outer = HashSet::new();
    if let Some(new_group_li) = remap_expr_ref_range(
      plan,
      agg.group_li.clone(),
      &in_out.slot_map,
      &ctx.sub_root_map,
      &mut remapped_outer,
      &mut remapper,
    ) {
      agg.group_li = new_group_li;
    }
    let _ = remap_agg_item_li(
      plan,
      agg.agg_li.clone(),
      &in_out.slot_map,
      &ctx.sub_root_map,
      &mut remapped_outer,
      &mut remapper,
    );
    if let Some(having) = agg.having
      && !ctx.sub_root_map.is_empty()
      && let Some(new_having) =
        remapper.remap(plan, having, &[], &ctx.sub_root_map, &mut remapped_outer)
    {
      agg.having = Some(new_having);
    }
  }
  if let Some(pushed) = super::agg_pushdown::try_push_agg_down(plan, id, &mut agg, ctx) {
    return pushed;
  }
  let out_width =
    (agg.group_li.end - agg.group_li.start) as usize + (agg.agg_li.end - agg.agg_li.start) as usize;
  if let Some(slot) = plan.node_mut(id) {
    *slot = PlanNode::Aggregate(agg);
  }
  SubtreeOut {
    root: id,
    width: Some(out_width),
    slot_map: Vec::new(),
  }
}

pub(super) fn optimize_window(
  plan: &mut PlanIr,
  id: PlanId,
  mut win: WindowNode,
  effective_allow: bool,
  ctx: &mut ReorderContext<'_>,
) -> SubtreeOut {
  let in_out = optimize_subtree(plan, win.input, effective_allow, ctx);
  win.input = in_out.root;
  let win_len = (win.window_li.end - win.window_li.start) as usize;
  let out_width = win.input_col_len as usize + win_len;
  let mut ext_map = Vec::new();
  if !in_out.slot_map.is_empty() {
    ext_map = in_out.slot_map.clone();
    for extra in 0..win_len {
      if let Ok(slot) = u32::try_from(win.input_col_len as usize + extra) {
        ext_map.push(slot);
      }
    }
  }
  if !in_out.slot_map.is_empty() || !ctx.sub_root_map.is_empty() {
    let mut remapper = ExprRemapper::default();
    let mut remapped_outer = HashSet::new();
    let _ = remap_win_item_li(
      plan,
      win.window_li.clone(),
      &in_out.slot_map,
      &ctx.sub_root_map,
      &mut remapped_outer,
      &mut remapper,
    );
    if let Some(qualify) = win.qualify {
      optimize_expr_subquery_li(plan, qualify, ctx);
      if let Some(new_q) = remapper.remap(
        plan,
        qualify,
        &ext_map,
        &ctx.sub_root_map,
        &mut remapped_outer,
      ) {
        win.qualify = Some(new_q);
      }
    }
  }
  if let Some(slot) = plan.node_mut(id) {
    *slot = PlanNode::Window(win);
  }
  SubtreeOut {
    root: id,
    width: Some(out_width),
    slot_map: ext_map,
  }
}

pub(super) fn optimize_barrier_join(
  plan: &mut PlanIr,
  id: PlanId,
  mut join: JoinNode,
  shared: bool,
  effective_allow: bool,
  ctx: &mut ReorderContext<'_>,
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
    (true, true, ..) => Vec::new(),
    (_, _, Some(lw), Some(rw)) => {
      let mut map = Vec::with_capacity(lw + rw);
      if left_out.slot_map.is_empty() {
        for s in 0..lw {
          map.push(u32::try_from(s).unwrap_or(u32::MAX));
        }
      } else {
        map.extend_from_slice(&left_out.slot_map);
      }
      if right_out.slot_map.is_empty() {
        for s in 0..rw {
          map.push(u32::try_from(lw + s).unwrap_or(u32::MAX));
        }
      } else {
        let lw_u32 = u32::try_from(lw).unwrap_or(u32::MAX);
        map.extend(right_out.slot_map.iter().map(|s| lw_u32.saturating_add(*s)));
      }
      map
    }
    _ => Vec::new(),
  };

  if let Some(on) = join.on {
    optimize_expr_subquery_li(plan, on, ctx);
    if !combined_map.is_empty() || !ctx.sub_root_map.is_empty() {
      let mut remapper = ExprRemapper::default();
      let mut remapped_outer = HashSet::new();
      if let Some(new_on) = remapper.remap(
        plan,
        on,
        &combined_map,
        &ctx.sub_root_map,
        &mut remapped_outer,
      ) {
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
    && let Some(map) = super::outer_swap::maybe_swap_outer_join_build_side(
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

  let total_width = match (join.kind, left_w, right_w) {
    (JoinKind::Semi | JoinKind::AntiSemi, Some(lw), _) => Some(lw),
    (JoinKind::LeftOuterSemi | JoinKind::AntiLeftOuterSemi, Some(lw), _) => Some(lw + 1),
    (_, Some(lw), Some(rw)) => Some(lw + rw),
    _ => None,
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
        combined_map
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
fn push_left_join_inner_filter(
  plan: &mut PlanIr,
  right: PlanId,
  on: ExprId,
  left_width: usize,
  right_width: usize,
  ctx: &mut ReorderContext<'_>,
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

pub(super) fn optimize_expr_subquery_li(
  plan: &mut PlanIr,
  root: ExprId,
  ctx: &mut ReorderContext<'_>,
) {
  let mut sub_li: Vec<(PlanId, Vec<ExprId>)> = Vec::new();
  {
    let plan_ref = plan.as_ref();
    collect_expr_sub_li(&plan_ref, root, &mut sub_li);
  }
  for (sub_plan, left_li) in sub_li {
    for expr in left_li {
      optimize_expr_subquery_li(plan, expr, ctx);
    }
    if ctx.sub_done.insert(sub_plan) {
      let out = optimize_subtree(plan, sub_plan, true, ctx);
      if out.root != sub_plan {
        ctx.sub_root_map.insert(sub_plan, out.root);
      }
    }
  }
}

pub(super) fn collect_expr_sub_li(
  plan: &PlanRef<'_>,
  root: ExprId,
  out: &mut Vec<(PlanId, Vec<ExprId>)>,
) {
  visit_expr(plan, root, &mut |_, node| {
    if let ExprNode::Param(slot) = node
      && let Some(Slot::Subquery(sub)) = plan.slot_li.get(*slot as usize)
    {
      let left_li = plan
        .expr
        .arg_slice(sub.left_li.clone())
        .map(<[ExprId]>::to_vec)
        .unwrap_or_default();
      out.push((sub.plan, left_li));
    }
  });
}

pub(super) fn node_width(plan: &PlanRef<'_>, root: PlanId) -> Option<usize> {
  let mut active = HashSet::new();
  node_width_inner(plan, root, &mut active)
}

/// Whether the original `LEFT` join orientation would select a batched
/// primary-key lookup join, which requires the lookup target on the right.
fn prefers_index_lookup_join(
  plan: &PlanRef<'_>,
  join: &JoinNode,
  left_width: Option<usize>,
  stats: &dyn StatsCatalogSpi,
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

fn node_width_inner(plan: &PlanRef<'_>, id: PlanId, active: &mut HashSet<PlanId>) -> Option<usize> {
  if !active.insert(id) {
    return None;
  }
  let res = match plan.node(id)? {
    PlanNode::SingleRow => Some(0),
    PlanNode::Scan(scan) => {
      Some((scan.col_li.end - scan.col_li.start) as usize + scan.sys_col_li.len())
    }
    PlanNode::IndexScan(scan) => {
      Some((scan.col_li.end - scan.col_li.start) as usize + scan.sys_col_li.len())
    }
    PlanNode::Values(values) => Some(values.col_len as usize),
    PlanNode::TableFunc(tf) => Some(tf.col_len as usize),
    PlanNode::ViewScan(scan) => Some(scan.col_len as usize),
    PlanNode::SysViewScan(scan) => Some(scan.col_len as usize),
    PlanNode::Filter { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => node_width_inner(plan, *input, active),
    PlanNode::Project { item_li, .. } => Some((item_li.end - item_li.start) as usize),
    PlanNode::Aggregate(agg) => Some(
      (agg.group_li.end - agg.group_li.start) as usize
        + (agg.agg_li.end - agg.agg_li.start) as usize,
    ),
    PlanNode::Window(win) => {
      Some(win.input_col_len as usize + (win.window_li.end - win.window_li.start) as usize)
    }
    PlanNode::Join(join) => {
      let lw = node_width_inner(plan, join.left, active)?;
      match join.kind {
        JoinKind::Semi | JoinKind::AntiSemi => Some(lw),
        JoinKind::LeftOuterSemi | JoinKind::AntiLeftOuterSemi => Some(lw + 1),
        _ => Some(lw + node_width_inner(plan, join.right, active)?),
      }
    }
    PlanNode::SetOp { left, .. } => node_width_inner(plan, *left, active),
    _ => None,
  };
  active.remove(&id);
  res
}

pub(super) fn count_parent(plan: &PlanRef<'_>, root: PlanId) -> Vec<u32> {
  let mut parent_cnt = vec![0u32; plan.node_li.len()];
  let mut visited = HashSet::new();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if !visited.insert(id) {
      continue;
    }
    let Some(node) = plan.node(id) else {
      continue;
    };
    let mut push_child = |child: PlanId| {
      if let Some(slot) = parent_cnt.get_mut(child.index()) {
        *slot = slot.saturating_add(1);
      }
      if !visited.contains(&child) {
        stack.push(child);
      }
    };
    match node {
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Lateral { input, .. } => push_child(*input),
      PlanNode::Aggregate(agg) => push_child(agg.input),
      PlanNode::Window(win) => push_child(win.input),
      PlanNode::Join(join) => {
        push_child(join.left);
        push_child(join.right);
      }
      PlanNode::SetOp { left, right, .. } => {
        push_child(*left);
        push_child(*right);
      }
      _ => {}
    }
  }
  parent_cnt
}
