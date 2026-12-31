//! Plan tree structural helpers for join reordering: parent counting,
//! width tracking, subquery traversal, and non-join operator optimization.

use core::ops::Range;

use anydb_expr::{ExprId, ExprNode};
use anydb_sql_ir::JoinKind;
use ihash::{HashSet, HashSetExt};

mod barrier_join;

pub(super) use barrier_join::optimize_barrier_join;

use super::{
  ReorderContext, SubtreeOut, optimize_subtree,
  remap::{ExprRemapper, range_usize, remap_agg_item_li, remap_expr_ref_range, remap_win_item_li},
};
use crate::{
  catalog::StatsCatalogSpi,
  ir::{AggregateNode, PlanId, PlanIr, PlanNode, PlanRef, Slot, WindowNode},
  opt::expr_util::visit_expr,
};

pub(super) fn optimize_scan_filter<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  filter: Option<ExprId>,
  ctx: &mut ReorderContext<'_, S>,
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

pub(super) fn optimize_project<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  id: PlanId,
  input: PlanId,
  item_li: Range<u32>,
  ctx: &mut ReorderContext<'_, S>,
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

pub(super) fn optimize_agg<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  id: PlanId,
  mut agg: Box<AggregateNode>,
  ctx: &mut ReorderContext<'_, S>,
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
    let new_group_li = remap_expr_ref_range(
      plan,
      agg.group_li.clone(),
      &in_out.slot_map,
      &ctx.sub_root_map,
      &mut remapped_outer,
      &mut remapper,
    );
    let saved_agg_li: Vec<(u32, _)> = plan
      .agg_ref_li
      .get(range_usize(agg.agg_li.clone()))
      .map(|ref_li| {
        ref_li
          .iter()
          .filter_map(|&idx| {
            plan
              .agg_item_li
              .get(idx as usize)
              .cloned()
              .map(|item| (idx, item))
          })
          .collect()
      })
      .unwrap_or_default();
    if remap_agg_item_li(
      plan,
      agg.agg_li.clone(),
      &in_out.slot_map,
      &ctx.sub_root_map,
      &mut remapped_outer,
      &mut remapper,
    )
    .is_some()
    {
      if let Some(new_group_li) = new_group_li {
        agg.group_li = new_group_li;
      }
      if let Some(having) = agg.having
        && !ctx.sub_root_map.is_empty()
        && let Some(new_having) =
          remapper.remap(plan, having, &[], &ctx.sub_root_map, &mut remapped_outer)
      {
        agg.having = Some(new_having);
      }
    } else {
      for (idx, item) in saved_agg_li {
        if let Some(slot) = plan.agg_item_li.get_mut(idx as usize) {
          *slot = item;
        }
      }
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

pub(super) fn optimize_window<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  id: PlanId,
  mut win: WindowNode,
  effective_allow: bool,
  ctx: &mut ReorderContext<'_, S>,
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
    let saved_win_li: Vec<(u32, _)> = plan
      .window_ref_li
      .get(range_usize(win.window_li.clone()))
      .map(|ref_li| {
        ref_li
          .iter()
          .filter_map(|&idx| {
            plan
              .window_item_li
              .get(idx as usize)
              .cloned()
              .map(|item| (idx, item))
          })
          .collect()
      })
      .unwrap_or_default();
    if remap_win_item_li(
      plan,
      win.window_li.clone(),
      &in_out.slot_map,
      &ctx.sub_root_map,
      &mut remapped_outer,
      &mut remapper,
    )
    .is_some()
    {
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
    } else {
      for (idx, item) in saved_win_li {
        if let Some(slot) = plan.window_item_li.get_mut(idx as usize) {
          *slot = item;
        }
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

pub(super) fn optimize_expr_subquery_li<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  root: ExprId,
  ctx: &mut ReorderContext<'_, S>,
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
