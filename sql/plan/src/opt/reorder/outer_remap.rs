//! Outer-reference slot remapping across `LATERAL` and correlated subquery boundaries.

use core::ops::Range;

use anydb_expr::{ExprId, ExprNode};
use ihash::{HashMap, HashSet, HashSetExt};

use super::{
  super::expr_remap::push_expr_copy,
  remap::{RemapColMap, RemapTarget, push_child_expr_li, range_usize, remap_expr_node},
};
use crate::ir::{PlanId, PlanIr, PlanNode, ProjectItem, Slot, SortKey};

/// Remaps `Slot::OuterRef` at `target_depth` inside the plan rooted at `root`.
pub(super) fn remap_outer_ref_in_plan(
  plan: &mut PlanIr,
  root: PlanId,
  target_depth: u16,
  col_map: &[u32],
) {
  let mapped: Vec<Option<u32>> = col_map.iter().copied().map(Some).collect();
  remap_outer_ref_in_plan_opt(plan, root, target_depth, &mapped);
}

/// Remaps `Slot::OuterRef` at `target_depth` using a pruning map where a
/// dropped source slot is `None`.
pub(crate) fn remap_outer_ref_in_plan_opt(
  plan: &mut PlanIr,
  root: PlanId,
  target_depth: u16,
  col_map: &[Option<u32>],
) {
  let mut visited = HashSet::new();
  let mut stack = vec![(root, target_depth)];
  while let Some((id, depth)) = stack.pop() {
    if !visited.insert((id, depth)) {
      continue;
    }
    let Some(node) = plan.node(id).cloned() else {
      continue;
    };
    let updated = match node {
      PlanNode::Scan(mut scan) => {
        if let Some(filter) = scan.filter {
          scan.filter = Some(remap_outer_expr(plan, filter, depth, col_map, &mut stack));
        }
        PlanNode::Scan(scan)
      }
      PlanNode::IndexScan(mut scan) => {
        if let Some(filter) = scan.filter {
          scan.filter = Some(remap_outer_expr(plan, filter, depth, col_map, &mut stack));
        }
        PlanNode::IndexScan(scan)
      }
      PlanNode::ViewScan(mut view) => {
        if let Some(filter) = view.filter {
          view.filter = Some(remap_outer_expr(plan, filter, depth, col_map, &mut stack));
        }
        PlanNode::ViewScan(view)
      }
      PlanNode::SysViewScan(mut scan) => {
        if let Some(filter) = scan.filter {
          scan.filter = Some(remap_outer_expr(plan, filter, depth, col_map, &mut stack));
        }
        PlanNode::SysViewScan(scan)
      }
      PlanNode::Values(mut values) => {
        values.item_li = remap_outer_expr_range(plan, values.item_li, depth, col_map, &mut stack);
        PlanNode::Values(values)
      }
      PlanNode::TableFunc(mut tf) => {
        tf.arg_li = remap_outer_expr_range(plan, tf.arg_li, depth, col_map, &mut stack);
        PlanNode::TableFunc(tf)
      }
      PlanNode::Filter { input, pred } => {
        stack.push((input, depth));
        let pred = remap_outer_expr(plan, pred, depth, col_map, &mut stack);
        PlanNode::Filter { input, pred }
      }
      PlanNode::Project { input, item_li } => {
        stack.push((input, depth));
        let new_li = remap_outer_project_range(plan, item_li, depth, col_map, &mut stack);
        PlanNode::Project {
          input,
          item_li: new_li,
        }
      }
      PlanNode::Join(mut join) => {
        stack.push((join.left, depth));
        stack.push((join.right, depth));
        if let Some(on) = join.on {
          join.on = Some(remap_outer_expr(plan, on, depth, col_map, &mut stack));
        }
        PlanNode::Join(join)
      }
      PlanNode::Aggregate(mut agg) => {
        stack.push((agg.input, depth));
        agg.group_li = remap_outer_expr_range(plan, agg.group_li, depth, col_map, &mut stack);
        remap_outer_agg_item_li(plan, agg.agg_li.clone(), depth, col_map, &mut stack);
        if let Some(having) = agg.having {
          agg.having = Some(remap_outer_expr(plan, having, depth, col_map, &mut stack));
        }
        PlanNode::Aggregate(agg)
      }
      PlanNode::Window(mut win) => {
        stack.push((win.input, depth));
        remap_outer_win_item_li(plan, win.window_li.clone(), depth, col_map, &mut stack);
        if let Some(qualify) = win.qualify {
          win.qualify = Some(remap_outer_expr(plan, qualify, depth, col_map, &mut stack));
        }
        PlanNode::Window(win)
      }
      PlanNode::Sort { input, key_li } => {
        stack.push((input, depth));
        let key_li = remap_outer_sort_range(plan, key_li, depth, col_map, &mut stack);
        PlanNode::Sort { input, key_li }
      }
      PlanNode::Limit {
        input,
        limit,
        offset,
        ties,
      } => {
        stack.push((input, depth));
        let limit = limit.map(|e| remap_outer_expr(plan, e, depth, col_map, &mut stack));
        let offset = offset.map(|e| remap_outer_expr(plan, e, depth, col_map, &mut stack));
        let ties =
          ties.map(|range| remap_outer_sort_range(plan, range, depth, col_map, &mut stack));
        PlanNode::Limit {
          input,
          limit,
          offset,
          ties,
        }
      }
      PlanNode::Distinct { input, on_li } => {
        stack.push((input, depth));
        let on_li = remap_outer_expr_range(plan, on_li, depth, col_map, &mut stack);
        PlanNode::Distinct { input, on_li }
      }
      PlanNode::SetOp {
        op,
        all,
        left,
        right,
      } => {
        stack.push((left, depth));
        stack.push((right, depth));
        PlanNode::SetOp {
          op,
          all,
          left,
          right,
        }
      }
      PlanNode::Lateral {
        input,
        depth: lat_depth,
      } => {
        stack.push((input, depth.saturating_add(lat_depth)));
        PlanNode::Lateral {
          input,
          depth: lat_depth,
        }
      }
      PlanNode::CteRef(_) => continue,
      other => other,
    };
    if let Some(slot) = plan.node_li.get_mut(id.index()) {
      *slot = updated;
    }
  }
}

fn remap_outer_expr(
  plan: &mut PlanIr,
  root: ExprId,
  target_depth: u16,
  col_map: &[Option<u32>],
  sub_stack: &mut Vec<(PlanId, u16)>,
) -> ExprId {
  let Some(out) = remap_outer_expr_opt(plan, root, target_depth, col_map, sub_stack) else {
    return root;
  };
  out
}

fn remap_outer_expr_opt(
  plan: &mut PlanIr,
  root: ExprId,
  target_depth: u16,
  col_map: &[Option<u32>],
  sub_stack: &mut Vec<(PlanId, u16)>,
) -> Option<ExprId> {
  if root.index() >= plan.expr_node_li.len() {
    return None;
  }
  let mut memo: Vec<Option<ExprId>> = vec![None; plan.expr_node_li.len()];
  let mut stack: Vec<(ExprId, bool)> = vec![(root, false)];
  while let Some((id, ready)) = stack.pop() {
    if memo.get(id.index()).is_some_and(Option::is_some) {
      continue;
    }
    if ready {
      let node = plan.expr_node_li.get(id.index())?.clone();
      let new_id = match node {
        ExprNode::Param(slot_idx) => match plan.slot_li.get(slot_idx as usize).cloned() {
          Some(Slot::OuterRef(mut outer)) if outer.depth == target_depth => {
            if let Some(Some(new_col)) = col_map.get(outer.col_slot as usize).copied()
              && new_col != outer.col_slot
            {
              outer.col_slot = new_col;
              let new_slot = u32::try_from(plan.slot_li.len()).ok()?;
              plan.slot_li.push(Slot::OuterRef(outer));
              push_expr_copy(plan, id, ExprNode::Param(new_slot))?
            } else {
              id
            }
          }
          Some(Slot::Subquery(mut sub_ref)) => {
            sub_stack.push((sub_ref.plan, target_depth.saturating_add(1)));
            if !sub_ref.left_li.is_empty() {
              let old_li = plan
                .expr_arg_li
                .get(range_usize(sub_ref.left_li.clone()))?
                .to_vec();
              let mut new_li = Vec::with_capacity(old_li.len());
              let mut changed = false;
              for expr in old_li {
                let next = remap_outer_expr(plan, expr, target_depth, col_map, sub_stack);
                changed |= next != expr;
                new_li.push(next);
              }
              if changed {
                let start = u32::try_from(plan.expr_arg_li.len()).ok()?;
                plan.expr_arg_li.extend(new_li);
                let end = u32::try_from(plan.expr_arg_li.len()).ok()?;
                sub_ref.left_li = start..end;
                let new_slot = u32::try_from(plan.slot_li.len()).ok()?;
                plan.slot_li.push(Slot::Subquery(sub_ref));
                push_expr_copy(plan, id, ExprNode::Param(new_slot))?
              } else {
                id
              }
            } else {
              id
            }
          }
          _ => id,
        },
        other => {
          let identity: Vec<u32> = Vec::new();
          let mut dummy = HashSet::new();
          let empty_map = HashMap::default();
          let mut target = RemapTarget {
            col_map: RemapColMap::Exact(&identity),
            sub_root_map: &empty_map,
            remapped_outer: &mut dummy,
            memo: &memo,
          };
          remap_expr_node(plan, id, other, &mut target)?
        }
      };
      if id.index() >= memo.len() {
        memo.resize(id.index() + 1, None);
      }
      memo[id.index()] = Some(new_id);
      continue;
    }
    stack.push((id, true));
    let node = plan.expr_node_li.get(id.index())?.clone();
    push_child_expr_li(plan, &node, &mut stack);
  }
  memo.get(root.index()).copied().flatten()
}

fn remap_outer_expr_range(
  plan: &mut PlanIr,
  range: Range<u32>,
  depth: u16,
  col_map: &[Option<u32>],
  sub_stack: &mut Vec<(PlanId, u16)>,
) -> Range<u32> {
  if range.is_empty() {
    return range;
  }
  let Some(old_li) = plan
    .expr_ref_li
    .get(range_usize(range.clone()))
    .map(<[ExprId]>::to_vec)
  else {
    return range;
  };
  let mut new_li = Vec::with_capacity(old_li.len());
  let mut changed = false;
  for expr in old_li {
    let next = remap_outer_expr(plan, expr, depth, col_map, sub_stack);
    changed |= next != expr;
    new_li.push(next);
  }
  if !changed {
    return range;
  }
  let Ok(start) = u32::try_from(plan.expr_ref_li.len()) else {
    return range;
  };
  plan.expr_ref_li.extend(new_li);
  let Ok(end) = u32::try_from(plan.expr_ref_li.len()) else {
    return range;
  };
  start..end
}

fn remap_outer_project_range(
  plan: &mut PlanIr,
  range: Range<u32>,
  depth: u16,
  col_map: &[Option<u32>],
  sub_stack: &mut Vec<(PlanId, u16)>,
) -> Range<u32> {
  let Some(old_li) = plan
    .project_item_li
    .get(range_usize(range.clone()))
    .map(<[ProjectItem]>::to_vec)
  else {
    return range;
  };
  let mut new_li = Vec::with_capacity(old_li.len());
  let mut changed = false;
  for mut item in old_li {
    let next = remap_outer_expr(plan, item.expr, depth, col_map, sub_stack);
    changed |= next != item.expr;
    item.expr = next;
    new_li.push(item);
  }
  if !changed {
    return range;
  }
  let Ok(start) = u32::try_from(plan.project_item_li.len()) else {
    return range;
  };
  plan.project_item_li.extend(new_li);
  let Ok(end) = u32::try_from(plan.project_item_li.len()) else {
    return range;
  };
  start..end
}

fn remap_outer_sort_range(
  plan: &mut PlanIr,
  range: Range<u32>,
  depth: u16,
  col_map: &[Option<u32>],
  sub_stack: &mut Vec<(PlanId, u16)>,
) -> Range<u32> {
  if range.is_empty() {
    return range;
  }
  let Some(old_li) = plan
    .sort_key_li
    .get(range_usize(range.clone()))
    .map(<[SortKey]>::to_vec)
  else {
    return range;
  };
  let mut new_li = Vec::with_capacity(old_li.len());
  let mut changed = false;
  for mut key in old_li {
    let next = remap_outer_expr(plan, key.expr, depth, col_map, sub_stack);
    changed |= next != key.expr;
    key.expr = next;
    new_li.push(key);
  }
  if !changed {
    return range;
  }
  let Ok(start) = u32::try_from(plan.sort_key_li.len()) else {
    return range;
  };
  plan.sort_key_li.extend(new_li);
  let Ok(end) = u32::try_from(plan.sort_key_li.len()) else {
    return range;
  };
  start..end
}

fn remap_outer_agg_item_li(
  plan: &mut PlanIr,
  range: Range<u32>,
  depth: u16,
  col_map: &[Option<u32>],
  sub_stack: &mut Vec<(PlanId, u16)>,
) {
  let Some(ref_li) = plan.agg_ref_li.get(range_usize(range)).map(<[u32]>::to_vec) else {
    return;
  };
  for agg_idx in ref_li {
    let Some(mut item) = plan.agg_item_li.get(agg_idx as usize).cloned() else {
      continue;
    };
    if let Some(arg) = item.arg {
      item.arg = Some(remap_outer_expr(plan, arg, depth, col_map, sub_stack));
    }
    if let Some(delim) = item.delim {
      item.delim = Some(remap_outer_expr(plan, delim, depth, col_map, sub_stack));
    }
    if let Some(filter) = item.filter {
      item.filter = Some(remap_outer_expr(plan, filter, depth, col_map, sub_stack));
    }
    item.order_li = remap_outer_sort_range(plan, item.order_li, depth, col_map, sub_stack);
    if let Some(slot) = plan.agg_item_li.get_mut(agg_idx as usize) {
      *slot = item;
    }
  }
}

fn remap_outer_win_item_li(
  plan: &mut PlanIr,
  range: Range<u32>,
  depth: u16,
  col_map: &[Option<u32>],
  sub_stack: &mut Vec<(PlanId, u16)>,
) {
  let Some(ref_li) = plan
    .window_ref_li
    .get(range_usize(range))
    .map(<[u32]>::to_vec)
  else {
    return;
  };
  for win_idx in ref_li {
    let Some(mut item) = plan.window_item_li.get(win_idx as usize).cloned() else {
      continue;
    };
    if let Some(arg) = item.arg {
      item.arg = Some(remap_outer_expr(plan, arg, depth, col_map, sub_stack));
    }
    if let Some(offset) = item.offset {
      item.offset = Some(remap_outer_expr(plan, offset, depth, col_map, sub_stack));
    }
    if let Some(default) = item.default {
      item.default = Some(remap_outer_expr(plan, default, depth, col_map, sub_stack));
    }
    item.partition_li = remap_outer_expr_range(plan, item.partition_li, depth, col_map, sub_stack);
    item.order_li = remap_outer_sort_range(plan, item.order_li, depth, col_map, &mut *sub_stack);
    if let Some(slot) = plan.window_item_li.get_mut(win_idx as usize) {
      *slot = item;
    }
  }
}
