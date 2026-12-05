//! Top-down column pruning over bound [`PlanIr`] trees.
//!
//! Computes live input columns backward from the statement root and shrinks
//! base-table [`ScanNode::col_li`] projections (including zero-column `COUNT(*)`
//! scans) while allocating remapped expression nodes rather than mutating
//! existing [`ExprId`] slots in place.

use core::ops::Range;

use anydb_base::ColId;
use anydb_expr::{ExprId, ExprIr, ExprNode};

use crate::ir::{AggregateNode, PlanId, PlanIr, PlanNode, ProjectItem, Slot, SortKey, StmtKind};

/// Prunes unused columns top-down across `plan`, shrinking reachable scan projections.
///
/// Returns `true` when at least one base-table scan narrowed its column list.
///
/// The rewrite runs on a clone and is committed only on success, so a failed
/// remap can never leave `plan` partially rewritten.
pub fn prune_columns(plan: &mut PlanIr) -> bool {
  if plan.stmt_kind != StmtKind::Select || plan.node_li.is_empty() {
    return false;
  }
  let root = plan.root;
  if root.index() >= plan.node_li.len() {
    return false;
  }
  if plan
    .slot_li
    .iter()
    .any(|slot| matches!(slot, Slot::OuterRef(_) | Slot::Subquery(_)))
  {
    return false;
  }

  let node_cnt = plan.node_li.len();
  let Some((postorder, orig_width)) = collect_prunable_tree(plan, root, node_cnt) else {
    return false;
  };
  let Some(req) = propagate_required(plan, root, &postorder, &orig_width, node_cnt) else {
    return false;
  };

  let any_shrunk = postorder.iter().any(|&id| {
    matches!(plan.node(id), Some(PlanNode::Scan(_)))
      && req[id.index()].iter().filter(|&&used| used).count() < orig_width[id.index()]
  });
  if !any_shrunk {
    return false;
  }

  let mut candidate = plan.clone();
  if !rewrite_pruned(&mut candidate, root, &postorder, &orig_width, &req) {
    return false;
  }
  *plan = candidate;
  true
}

type PrunableTree = (Vec<PlanId>, Vec<usize>);

/// Validates that the reachable plan forms a prunable single-consumer tree,
/// returning a post-order traversal and each node's original output width.
fn collect_prunable_tree(plan: &PlanIr, root: PlanId, node_cnt: usize) -> Option<PrunableTree> {
  let mut parent_cnt = vec![0u32; node_cnt];
  let mut postorder = Vec::with_capacity(node_cnt);
  let mut visited = vec![false; node_cnt];
  let mut stack: Vec<(PlanId, bool)> = vec![(root, false)];

  while let Some((id, ready)) = stack.pop() {
    let idx = id.index();
    if idx >= node_cnt {
      return None;
    }
    if ready {
      if !visited[idx] {
        visited[idx] = true;
        postorder.push(id);
      }
      continue;
    }
    if visited[idx] {
      return None;
    }
    stack.push((id, true));
    match plan.node(id)? {
      PlanNode::SingleRow => {}
      PlanNode::Scan(_) => {
        if plan.rls_scan_li.contains(&id) {
          return None;
        }
      }
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Aggregate(AggregateNode { input, .. })
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. } => {
        push_child(*input, node_cnt, &mut parent_cnt, &mut stack)?;
      }
      PlanNode::Join(join) => {
        push_child(join.left, node_cnt, &mut parent_cnt, &mut stack)?;
        push_child(join.right, node_cnt, &mut parent_cnt, &mut stack)?;
      }
      _ => return None,
    }
  }

  let mut orig_width = vec![0usize; node_cnt];
  for &id in &postorder {
    orig_width[id.index()] = match plan.node(id)? {
      PlanNode::SingleRow => 0,
      PlanNode::Scan(scan) => range_len(scan.col_li.clone()) + scan.sys_col_li.len(),
      PlanNode::Filter { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Distinct { input, .. } => orig_width[input.index()],
      PlanNode::Project { item_li, .. } => range_len(item_li.clone()),
      PlanNode::Aggregate(agg) => range_len(agg.group_li.clone()) + range_len(agg.agg_li.clone()),
      PlanNode::Join(join) => orig_width[join.left.index()] + orig_width[join.right.index()],
      _ => return None,
    };
  }
  Some((postorder, orig_width))
}

fn push_child(
  child: PlanId,
  node_cnt: usize,
  parent_cnt: &mut [u32],
  stack: &mut Vec<(PlanId, bool)>,
) -> Option<()> {
  let idx = child.index();
  if idx >= node_cnt {
    return None;
  }
  parent_cnt[idx] = parent_cnt[idx].saturating_add(1);
  if parent_cnt[idx] > 1 {
    return None;
  }
  stack.push((child, false));
  Some(())
}

/// Propagates required column bitsets top-down from `root`.
fn propagate_required(
  plan: &PlanIr,
  root: PlanId,
  postorder: &[PlanId],
  orig_width: &[usize],
  node_cnt: usize,
) -> Option<Vec<Vec<bool>>> {
  let expr_ir = plan.expr_ir();
  let mut req: Vec<Vec<bool>> = orig_width.iter().map(|&w| vec![false; w]).collect();
  if root.index() >= node_cnt {
    return None;
  }
  req[root.index()].fill(true);

  for &id in postorder.iter().rev() {
    let cur_req = req[id.index()].clone();
    match plan.node(id)? {
      PlanNode::SingleRow => {}
      PlanNode::Scan(scan) => {
        if let Some(filter) = scan.filter {
          mark_expr_col(&expr_ir, filter, &mut req[id.index()])?;
        }
      }
      PlanNode::Limit { input, .. } => {
        or_bit(&mut req[input.index()], &cur_req)?;
      }
      PlanNode::Sort { input, key_li } => {
        let target = &mut req[input.index()];
        or_bit(target, &cur_req)?;
        let keys = plan.sort_key_li.get(range_usize(key_li.clone()))?;
        for key in keys {
          mark_expr_col(&expr_ir, key.expr, target)?;
        }
      }
      PlanNode::Distinct { input, on_li } => {
        let target = &mut req[input.index()];
        if on_li.is_empty() {
          target.fill(true);
        } else {
          or_bit(target, &cur_req)?;
          let slice = plan.expr_ref_li.get(range_usize(on_li.clone()))?;
          for &expr in slice {
            mark_expr_col(&expr_ir, expr, target)?;
          }
        }
      }
      PlanNode::Filter { input, pred } => {
        let target = &mut req[input.index()];
        or_bit(target, &cur_req)?;
        mark_expr_col(&expr_ir, *pred, target)?;
      }
      PlanNode::Project { input, item_li } => {
        let slice = plan.project_item_li.get(range_usize(item_li.clone()))?;
        let target = &mut req[input.index()];
        for (slot, item) in slice.iter().enumerate() {
          if id == root || cur_req.get(slot).copied().unwrap_or(false) {
            mark_expr_col(&expr_ir, item.expr, target)?;
          }
        }
      }
      PlanNode::Aggregate(agg) => {
        let target = &mut req[agg.input.index()];
        let group_slice = plan.expr_ref_li.get(range_usize(agg.group_li.clone()))?;
        for &expr in group_slice {
          mark_expr_col(&expr_ir, expr, target)?;
        }
        let agg_ref_slice = plan.agg_ref_li.get(range_usize(agg.agg_li.clone()))?;
        for &agg_idx in agg_ref_slice {
          let item = plan.agg_item_li.get(agg_idx as usize)?;
          if let Some(arg) = item.arg {
            mark_expr_col(&expr_ir, arg, target)?;
          }
          if let Some(delim) = item.delim {
            mark_expr_col(&expr_ir, delim, target)?;
          }
          if let Some(filter) = item.filter {
            mark_expr_col(&expr_ir, filter, target)?;
          }
          let key_slice = plan.sort_key_li.get(range_usize(item.order_li.clone()))?;
          for key in key_slice {
            mark_expr_col(&expr_ir, key.expr, target)?;
          }
        }
      }
      PlanNode::Join(join) => {
        let mut combined = cur_req;
        if let Some(on) = join.on {
          mark_expr_col(&expr_ir, on, &mut combined)?;
        }
        let left_w = orig_width[join.left.index()];
        let (left_bit_li, right_bit_li) = combined.split_at(left_w);
        or_bit(&mut req[join.left.index()], left_bit_li)?;
        or_bit(&mut req[join.right.index()], right_bit_li)?;
      }
      _ => return None,
    }
  }
  Some(req)
}

/// Rewrites projections and expressions bottom-up across `postorder`.
fn rewrite_pruned(
  plan: &mut PlanIr,
  root: PlanId,
  postorder: &[PlanId],
  orig_width: &[usize],
  req: &[Vec<bool>],
) -> bool {
  let node_cnt = plan.node_li.len();
  let mut map_li: Vec<Vec<Option<u32>>> = vec![Vec::new(); node_cnt];
  let mut new_width = vec![0usize; node_cnt];

  for &id in postorder {
    let idx = id.index();
    let Some(node) = plan.node(id).cloned() else {
      return false;
    };
    match node {
      PlanNode::SingleRow => {
        map_li[idx] = Vec::new();
        new_width[idx] = 0;
      }
      PlanNode::Scan(mut scan) => {
        let Some(old_col_li) = plan.col_ref_li.get(range_usize(scan.col_li.clone())) else {
          return false;
        };
        let user_len = old_col_li.len();
        let sys_len = scan.sys_col_li.len();
        let node_req = &req[idx];
        let mut kept_col_li: Vec<ColId> = Vec::with_capacity(user_len);
        let mut kept_sys = Vec::with_capacity(sys_len);
        let mut old_to_new: Vec<Option<u32>> = vec![None; user_len + sys_len];
        for (slot, (&col_id, &used)) in old_col_li.iter().zip(node_req).enumerate() {
          if used {
            let Ok(new_slot) = u32::try_from(kept_col_li.len()) else {
              return false;
            };
            old_to_new[slot] = Some(new_slot);
            kept_col_li.push(col_id);
          }
        }
        for (sys_idx, (&sys_col, &used)) in scan
          .sys_col_li
          .iter()
          .zip(node_req.get(user_len..).unwrap_or(&[]))
          .enumerate()
        {
          if used {
            let Ok(new_slot) = u32::try_from(kept_col_li.len() + kept_sys.len()) else {
              return false;
            };
            old_to_new[user_len + sys_idx] = Some(new_slot);
            kept_sys.push(sys_col);
          }
        }
        let Ok(col_start) = u32::try_from(plan.col_ref_li.len()) else {
          return false;
        };
        plan.col_ref_li.extend(kept_col_li.iter().copied());
        let Ok(col_end) = u32::try_from(plan.col_ref_li.len()) else {
          return false;
        };
        scan.col_li = col_start..col_end;
        scan.sys_col_li = kept_sys;
        scan.key_slot = if (scan.key_slot as usize) < user_len {
          old_to_new
            .get(scan.key_slot as usize)
            .copied()
            .flatten()
            .unwrap_or(u32::MAX)
        } else {
          u32::MAX
        };
        if let Some(filter) = scan.filter {
          let Some(remapped) = remap_expr(plan, filter, &old_to_new) else {
            return false;
          };
          scan.filter = Some(remapped);
        }
        new_width[idx] = kept_col_li.len() + scan.sys_col_li.len();
        plan.node_li[idx] = PlanNode::Scan(scan);
        map_li[idx] = old_to_new;
      }
      PlanNode::Filter { input, pred } => {
        let in_map = &map_li[input.index()];
        let Some(new_pred) = remap_expr(plan, pred, in_map) else {
          return false;
        };
        plan.node_li[idx] = PlanNode::Filter {
          input,
          pred: new_pred,
        };
        map_li[idx] = in_map.clone();
        new_width[idx] = new_width[input.index()];
      }
      PlanNode::Limit { input, .. } => {
        map_li[idx] = map_li[input.index()].clone();
        new_width[idx] = new_width[input.index()];
      }
      PlanNode::Sort { input, key_li } => {
        let Some(old_key_li) = plan.sort_key_li.get(range_usize(key_li)) else {
          return false;
        };
        let old_key_li: Vec<SortKey> = old_key_li.to_vec();
        let in_map = &map_li[input.index()];
        let Ok(start) = u32::try_from(plan.sort_key_li.len()) else {
          return false;
        };
        for mut key in old_key_li {
          let Some(new_expr) = remap_expr(plan, key.expr, in_map) else {
            return false;
          };
          key.expr = new_expr;
          plan.sort_key_li.push(key);
        }
        let Ok(end) = u32::try_from(plan.sort_key_li.len()) else {
          return false;
        };
        plan.node_li[idx] = PlanNode::Sort {
          input,
          key_li: start..end,
        };
        map_li[idx] = in_map.clone();
        new_width[idx] = new_width[input.index()];
      }
      PlanNode::Distinct { input, on_li } => {
        let in_map = &map_li[input.index()];
        if !on_li.is_empty() {
          let Some(old_on) = plan.expr_ref_li.get(range_usize(on_li)) else {
            return false;
          };
          let old_on: Vec<ExprId> = old_on.to_vec();
          let Ok(start) = u32::try_from(plan.expr_ref_li.len()) else {
            return false;
          };
          for expr in old_on {
            let Some(new_expr) = remap_expr(plan, expr, in_map) else {
              return false;
            };
            plan.expr_ref_li.push(new_expr);
          }
          let Ok(end) = u32::try_from(plan.expr_ref_li.len()) else {
            return false;
          };
          plan.node_li[idx] = PlanNode::Distinct {
            input,
            on_li: start..end,
          };
        }
        map_li[idx] = in_map.clone();
        new_width[idx] = new_width[input.index()];
      }
      PlanNode::Project { input, item_li } => {
        let Some(old_item_li) = plan.project_item_li.get(range_usize(item_li)) else {
          return false;
        };
        let old_item_li: Vec<ProjectItem> = old_item_li.to_vec();
        let in_map = &map_li[input.index()];
        let node_req = &req[idx];
        let mut out_map = vec![None; old_item_li.len()];
        let Ok(start) = u32::try_from(plan.project_item_li.len()) else {
          return false;
        };
        let mut kept_cnt = 0usize;
        for (slot, item) in old_item_li.into_iter().enumerate() {
          if id != root && !node_req.get(slot).copied().unwrap_or(false) {
            continue;
          }
          let Some(new_expr) = remap_expr(plan, item.expr, in_map) else {
            return false;
          };
          let Ok(new_slot) = u32::try_from(kept_cnt) else {
            return false;
          };
          out_map[slot] = Some(new_slot);
          kept_cnt += 1;
          plan.project_item_li.push(ProjectItem {
            expr: new_expr,
            name_id: item.name_id,
          });
        }
        let Ok(end) = u32::try_from(plan.project_item_li.len()) else {
          return false;
        };
        plan.node_li[idx] = PlanNode::Project {
          input,
          item_li: start..end,
        };
        map_li[idx] = out_map;
        new_width[idx] = kept_cnt;
      }
      PlanNode::Aggregate(mut agg) => {
        let in_map = &map_li[agg.input.index()];
        if !agg.group_li.is_empty() {
          let Some(old_group_li) = plan.expr_ref_li.get(range_usize(agg.group_li.clone())) else {
            return false;
          };
          let old_group_li: Vec<ExprId> = old_group_li.to_vec();
          let Ok(start) = u32::try_from(plan.expr_ref_li.len()) else {
            return false;
          };
          for expr in old_group_li {
            let Some(new_expr) = remap_expr(plan, expr, in_map) else {
              return false;
            };
            plan.expr_ref_li.push(new_expr);
          }
          let Ok(end) = u32::try_from(plan.expr_ref_li.len()) else {
            return false;
          };
          agg.group_li = start..end;
        }
        let Some(agg_ref_li) = plan.agg_ref_li.get(range_usize(agg.agg_li.clone())) else {
          return false;
        };
        let agg_ref_li: Vec<u32> = agg_ref_li.to_vec();
        for agg_idx in agg_ref_li {
          let Some(mut item) = plan.agg_item_li.get(agg_idx as usize).cloned() else {
            return false;
          };
          if let Some(arg) = item.arg {
            let Some(new_arg) = remap_expr(plan, arg, in_map) else {
              return false;
            };
            item.arg = Some(new_arg);
          }
          if let Some(delim) = item.delim {
            let Some(new_delim) = remap_expr(plan, delim, in_map) else {
              return false;
            };
            item.delim = Some(new_delim);
          }
          if let Some(filter) = item.filter {
            let Some(new_filter) = remap_expr(plan, filter, in_map) else {
              return false;
            };
            item.filter = Some(new_filter);
          }
          if !item.order_li.is_empty() {
            let Some(old_key_li) = plan.sort_key_li.get(range_usize(item.order_li.clone())) else {
              return false;
            };
            let old_key_li: Vec<SortKey> = old_key_li.to_vec();
            let Ok(start) = u32::try_from(plan.sort_key_li.len()) else {
              return false;
            };
            for mut key in old_key_li {
              let Some(new_expr) = remap_expr(plan, key.expr, in_map) else {
                return false;
              };
              key.expr = new_expr;
              plan.sort_key_li.push(key);
            }
            let Ok(end) = u32::try_from(plan.sort_key_li.len()) else {
              return false;
            };
            item.order_li = start..end;
          }
          plan.agg_item_li[agg_idx as usize] = item;
        }
        plan.node_li[idx] = PlanNode::Aggregate(agg);
        let width = orig_width[idx];
        map_li[idx] = (0..width).map(|slot| u32::try_from(slot).ok()).collect();
        new_width[idx] = width;
      }
      PlanNode::Join(mut join) => {
        let left_idx = join.left.index();
        let right_idx = join.right.index();
        let Ok(left_new_w) = u32::try_from(new_width[left_idx]) else {
          return false;
        };
        let mut join_map = Vec::with_capacity(map_li[left_idx].len() + map_li[right_idx].len());
        join_map.extend_from_slice(&map_li[left_idx]);
        join_map.extend(
          map_li[right_idx]
            .iter()
            .map(|entry| entry.and_then(|slot| slot.checked_add(left_new_w))),
        );
        if let Some(on) = join.on {
          let Some(new_on) = remap_expr(plan, on, &join_map) else {
            return false;
          };
          join.on = Some(new_on);
        }
        plan.node_li[idx] = PlanNode::Join(join);
        map_li[idx] = join_map;
        new_width[idx] = new_width[left_idx] + new_width[right_idx];
      }
      _ => return false,
    }
  }
  true
}

/// Allocates remapped copies of expressions referencing shifted column slots.
///
/// The traversal is an explicit post-order over the expression DAG with a
/// memo table, so shared subexpressions are visited once and deeply nested
/// expressions cannot overflow the thread stack.
fn remap_expr(plan: &mut PlanIr, root: ExprId, map: &[Option<u32>]) -> Option<ExprId> {
  let node_cnt = plan.expr_node_li.len();
  if root.index() >= node_cnt {
    return None;
  }
  let mut memo: Vec<Option<ExprId>> = vec![None; node_cnt];
  let mut stack: Vec<(ExprId, bool)> = vec![(root, false)];
  while let Some((id, ready)) = stack.pop() {
    if memo.get(id.index()).is_some_and(Option::is_some) {
      continue;
    }
    if ready {
      let node = plan.expr_node_li.get(id.index())?.clone();
      let new_id = remap_node(plan, id, node, map, &memo)?;
      memo[id.index()] = Some(new_id);
      continue;
    }
    stack.push((id, true));
    let node = plan.expr_node_li.get(id.index())?.clone();
    for child in child_expr_li(plan, &node) {
      if memo.get(child.index()).is_none_or(Option::is_none) {
        stack.push((child, false));
      }
    }
  }
  memo.get(root.index()).copied().flatten()
}

/// Lists every child expression of one node.
fn child_expr_li(plan: &PlanIr, node: &ExprNode) -> Vec<ExprId> {
  let mut out = Vec::new();
  match node {
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      out.push(*arg);
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      out.push(*left);
      out.push(*right);
    }
    ExprNode::Case { when_li, default } => {
      if let Some(args) = plan.expr_arg_li.get(range_usize(when_li.clone())) {
        out.extend_from_slice(args);
      }
      out.push(*default);
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      if let Some(args) = plan.expr_arg_li.get(range_usize(range.clone())) {
        out.extend_from_slice(args);
      }
    }
    ExprNode::Null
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
    | ExprNode::Column(_)
    | ExprNode::Param(_) => {}
  }
  out
}

/// Rebuilds one node from its memoized children.
fn remap_node(
  plan: &mut PlanIr,
  orig: ExprId,
  node: ExprNode,
  map: &[Option<u32>],
  memo: &[Option<ExprId>],
) -> Option<ExprId> {
  let child = |id: ExprId| -> Option<ExprId> { memo.get(id.index()).copied().flatten() };
  match node {
    ExprNode::Null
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
    | ExprNode::Param(_) => Some(orig),
    ExprNode::Column(old) => {
      let new_slot = (*map.get(old as usize)?)?;
      if new_slot == old {
        Some(orig)
      } else {
        push_expr_copy(plan, orig, ExprNode::Column(new_slot))
      }
    }
    ExprNode::Unary { op, arg } => {
      let new_arg = child(arg)?;
      if new_arg == arg {
        Some(orig)
      } else {
        push_expr_copy(plan, orig, ExprNode::Unary { op, arg: new_arg })
      }
    }
    ExprNode::Cast { arg, to } => {
      let new_arg = child(arg)?;
      if new_arg == arg {
        Some(orig)
      } else {
        push_expr_copy(plan, orig, ExprNode::Cast { arg: new_arg, to })
      }
    }
    ExprNode::Not(arg) => {
      let new_arg = child(arg)?;
      if new_arg == arg {
        Some(orig)
      } else {
        push_expr_copy(plan, orig, ExprNode::Not(new_arg))
      }
    }
    ExprNode::Binary { op, left, right } => {
      let new_left = child(left)?;
      let new_right = child(right)?;
      if new_left == left && new_right == right {
        Some(orig)
      } else {
        push_expr_copy(
          plan,
          orig,
          ExprNode::Binary {
            op,
            left: new_left,
            right: new_right,
          },
        )
      }
    }
    ExprNode::And(left, right) => {
      let new_left = child(left)?;
      let new_right = child(right)?;
      if new_left == left && new_right == right {
        Some(orig)
      } else {
        push_expr_copy(plan, orig, ExprNode::And(new_left, new_right))
      }
    }
    ExprNode::Or(left, right) => {
      let new_left = child(left)?;
      let new_right = child(right)?;
      if new_left == left && new_right == right {
        Some(orig)
      } else {
        push_expr_copy(plan, orig, ExprNode::Or(new_left, new_right))
      }
    }
    ExprNode::IsDistinct {
      left,
      right,
      negated,
    } => {
      let new_left = child(left)?;
      let new_right = child(right)?;
      if new_left == left && new_right == right {
        Some(orig)
      } else {
        push_expr_copy(
          plan,
          orig,
          ExprNode::IsDistinct {
            left: new_left,
            right: new_right,
            negated,
          },
        )
      }
    }
    ExprNode::NullIf(left, right) => {
      let new_left = child(left)?;
      let new_right = child(right)?;
      if new_left == left && new_right == right {
        Some(orig)
      } else {
        push_expr_copy(plan, orig, ExprNode::NullIf(new_left, new_right))
      }
    }
    ExprNode::Case { when_li, default } => {
      let new_default = child(default)?;
      let new_range = remap_range(plan, when_li.clone(), memo)?;
      if new_default == default && new_range == when_li {
        Some(orig)
      } else {
        push_expr_copy(
          plan,
          orig,
          ExprNode::Case {
            when_li: new_range,
            default: new_default,
          },
        )
      }
    }
    ExprNode::Coalesce(arg_li) => {
      let new_range = remap_range(plan, arg_li.clone(), memo)?;
      if new_range == arg_li {
        Some(orig)
      } else {
        push_expr_copy(plan, orig, ExprNode::Coalesce(new_range))
      }
    }
    ExprNode::FuncCall {
      id: func_id,
      arg_li,
    } => {
      let new_range = remap_range(plan, arg_li.clone(), memo)?;
      if new_range == arg_li {
        Some(orig)
      } else {
        push_expr_copy(
          plan,
          orig,
          ExprNode::FuncCall {
            id: func_id,
            arg_li: new_range,
          },
        )
      }
    }
  }
}

fn remap_range(
  plan: &mut PlanIr,
  range: Range<u32>,
  memo: &[Option<ExprId>],
) -> Option<Range<u32>> {
  let old_arg_li = plan.expr_arg_li.get(range_usize(range.clone()))?;
  let mut new_arg_li = Vec::with_capacity(old_arg_li.len());
  let mut changed = false;
  for &arg in old_arg_li {
    let new_arg = memo.get(arg.index()).copied().flatten()?;
    changed |= new_arg != arg;
    new_arg_li.push(new_arg);
  }
  if !changed {
    return Some(range);
  }
  let start = u32::try_from(plan.expr_arg_li.len()).ok()?;
  plan.expr_arg_li.extend(new_arg_li);
  let end = u32::try_from(plan.expr_arg_li.len()).ok()?;
  Some(start..end)
}

fn push_expr_copy(plan: &mut PlanIr, orig: ExprId, node: ExprNode) -> Option<ExprId> {
  let ty = plan.expr_ty(orig);
  let func_name_idx = plan.func_name_index.get(orig.index()).copied().flatten();
  let new_id = plan.push_expr(node, ty).ok()?;
  if let Some(slot) = plan.func_name_index.get_mut(new_id.index()) {
    *slot = func_name_idx;
  }
  Some(new_id)
}

fn mark_expr_col(ir: &ExprIr<'_>, root: ExprId, req: &mut [bool]) -> Option<()> {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let node = ir.node(id)?;
    match node {
      ExprNode::Column(col) => {
        let slot = req.get_mut(*col as usize)?;
        *slot = true;
      }
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        stack.extend_from_slice(ir.arg_slice(when_li.clone())?);
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        stack.extend_from_slice(ir.arg_slice(range.clone())?);
      }
      ExprNode::Null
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
      | ExprNode::Param(_) => {}
    }
  }
  Some(())
}

fn or_bit(dst: &mut [bool], src: &[bool]) -> Option<()> {
  if dst.len() != src.len() {
    return None;
  }
  for (d, &s) in dst.iter_mut().zip(src) {
    *d |= s;
  }
  Some(())
}

const fn range_len(range: Range<u32>) -> usize {
  range.end.saturating_sub(range.start) as usize
}

const fn range_usize(range: Range<u32>) -> Range<usize> {
  range.start as usize..range.end as usize
}
