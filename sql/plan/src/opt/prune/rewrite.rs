//! Projection and expression rewriting for one pruned tree.

use core::ops::Range;

use anydb_base::ColId;
use anydb_expr::{ExprId, ExprNode};

use super::expr::{range_usize, rows_from_expr};
use crate::ir::{AggItem, PlanId, PlanIr, PlanNode, ProjectItem, SortKey};

/// Appended pool lengths captured before a rewrite attempt.
struct PoolMark {
  expr_node_len: usize,
  expr_arg_len: usize,
  expr_ty_len: usize,
  expr_set_returning_len: usize,
  func_name_index_len: usize,
  expr_ref_len: usize,
  project_item_len: usize,
  sort_key_len: usize,
  col_ref_len: usize,
}

impl PoolMark {
  fn capture(plan: &PlanIr) -> Self {
    Self {
      expr_node_len: plan.expr_node_li.len(),
      expr_arg_len: plan.expr_arg_li.len(),
      expr_ty_len: plan.expr_ty_li.len(),
      expr_set_returning_len: plan.expr_set_returning_li.len(),
      func_name_index_len: plan.func_name_index.len(),
      expr_ref_len: plan.expr_ref_li.len(),
      project_item_len: plan.project_item_li.len(),
      sort_key_len: plan.sort_key_li.len(),
      col_ref_len: plan.col_ref_li.len(),
    }
  }

  /// Drops every pool entry appended by a failed attempt.
  fn rollback(self, plan: &mut PlanIr) {
    plan.expr_node_li.truncate(self.expr_node_len);
    plan.expr_arg_li.truncate(self.expr_arg_len);
    plan.expr_ty_li.truncate(self.expr_ty_len);
    plan
      .expr_set_returning_li
      .truncate(self.expr_set_returning_len);
    plan.func_name_index.truncate(self.func_name_index_len);
    plan.expr_ref_li.truncate(self.expr_ref_len);
    plan.project_item_li.truncate(self.project_item_len);
    plan.sort_key_li.truncate(self.sort_key_len);
    plan.col_ref_li.truncate(self.col_ref_len);
  }
}

/// Node and aggregate replacements a successful attempt commits.
#[derive(Default)]
struct RewriteStage {
  node_li: Vec<(usize, PlanNode)>,
  agg_item_li: Vec<(usize, AggItem)>,
}

impl RewriteStage {
  fn commit(self, plan: &mut PlanIr) {
    for (index, node) in self.node_li {
      plan.node_li[index] = node;
    }
    for (index, item) in self.agg_item_li {
      plan.agg_item_li[index] = item;
    }
  }
}

/// Rewrites projections and expressions bottom-up across `postorder`.
///
/// Pool appends are rolled back and node replacements are staged until the
/// whole pass succeeds, so a failed rewrite leaves the plan untouched and the
/// caller does not need a defensive clone.
pub(super) fn rewrite_pruned(
  plan: &mut PlanIr,
  root: PlanId,
  postorder: &[PlanId],
  orig_width: &[usize],
  req: &[Vec<bool>],
) -> bool {
  let mark = PoolMark::capture(plan);
  match rewrite_inner(plan, root, postorder, orig_width, req) {
    Some(stage) => {
      stage.commit(plan);
      true
    }
    None => {
      mark.rollback(plan);
      false
    }
  }
}

fn rewrite_inner(
  plan: &mut PlanIr,
  root: PlanId,
  postorder: &[PlanId],
  orig_width: &[usize],
  req: &[Vec<bool>],
) -> Option<RewriteStage> {
  let node_cnt = plan.node_li.len();
  let mut stage = RewriteStage::default();
  let mut map_li: Vec<Vec<Option<u32>>> = vec![Vec::new(); node_cnt];
  let mut new_width = vec![0usize; node_cnt];
  // One memo buffer is reused for every expression, so remapping the tree is
  // linear in expression count instead of allocating per expression.
  let mut remapper = ExprRemapper::default();

  for &id in postorder {
    let idx = id.index();
    let node = plan.node(id).cloned()?;
    match node {
      PlanNode::SingleRow => {
        map_li[idx] = Vec::new();
        new_width[idx] = 0;
      }
      PlanNode::Scan(mut scan) => {
        let old_col_li = plan.col_ref_li.get(range_usize(scan.col_li.clone()))?;
        let user_len = old_col_li.len();
        let sys_len = scan.sys_col_li.len();
        let node_req = &req[idx];
        let mut kept_col_li: Vec<ColId> = Vec::with_capacity(user_len);
        let mut kept_sys = Vec::with_capacity(sys_len);
        let mut old_to_new: Vec<Option<u32>> = vec![None; user_len + sys_len];
        for (slot, (&col_id, &used)) in old_col_li.iter().zip(node_req).enumerate() {
          if used {
            let Ok(new_slot) = u32::try_from(kept_col_li.len()) else {
              return None;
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
              return None;
            };
            old_to_new[user_len + sys_idx] = Some(new_slot);
            kept_sys.push(sys_col);
          }
        }
        let Ok(col_start) = u32::try_from(plan.col_ref_li.len()) else {
          return None;
        };
        plan.col_ref_li.extend(kept_col_li.iter().copied());
        let Ok(col_end) = u32::try_from(plan.col_ref_li.len()) else {
          return None;
        };
        scan.col_li = col_start..col_end;
        scan.sys_col_li = kept_sys;
        scan.key_slot = scan.key_slot.and_then(|slot| {
          if (slot as usize) < user_len {
            old_to_new.get(slot as usize).copied().flatten()
          } else {
            None
          }
        });
        if let Some(filter) = scan.filter {
          let remapped = remapper.remap(plan, filter, &old_to_new)?;
          scan.filter = Some(remapped);
        }
        new_width[idx] = kept_col_li.len() + scan.sys_col_li.len();
        stage.node_li.push((idx, PlanNode::Scan(scan)));
        map_li[idx] = old_to_new;
      }
      PlanNode::Filter { input, pred } => {
        let in_map = &map_li[input.index()];
        let new_pred = remapper.remap(plan, pred, in_map)?;
        stage.node_li.push((
          idx,
          PlanNode::Filter {
            input,
            pred: new_pred,
          },
        ));
        map_li[idx] = in_map.clone();
        new_width[idx] = new_width[input.index()];
      }
      PlanNode::Limit { input, .. } => {
        map_li[idx] = map_li[input.index()].clone();
        new_width[idx] = new_width[input.index()];
      }
      PlanNode::Sort { input, key_li } => {
        let old_key_li = plan.sort_key_li.get(range_usize(key_li))?;
        let old_key_li: Vec<SortKey> = old_key_li.to_vec();
        let in_map = &map_li[input.index()];
        let Ok(start) = u32::try_from(plan.sort_key_li.len()) else {
          return None;
        };
        for mut key in old_key_li {
          let new_expr = remapper.remap(plan, key.expr, in_map)?;
          key.expr = new_expr;
          plan.sort_key_li.push(key);
        }
        let Ok(end) = u32::try_from(plan.sort_key_li.len()) else {
          return None;
        };
        stage.node_li.push((
          idx,
          PlanNode::Sort {
            input,
            key_li: start..end,
          },
        ));
        map_li[idx] = in_map.clone();
        new_width[idx] = new_width[input.index()];
      }
      PlanNode::Distinct { input, on_li } => {
        let in_map = &map_li[input.index()];
        if !on_li.is_empty() {
          let old_on = plan.expr_ref_li.get(range_usize(on_li))?;
          let old_on: Vec<ExprId> = old_on.to_vec();
          let Ok(start) = u32::try_from(plan.expr_ref_li.len()) else {
            return None;
          };
          for expr in old_on {
            let new_expr = remapper.remap(plan, expr, in_map)?;
            plan.expr_ref_li.push(new_expr);
          }
          let Ok(end) = u32::try_from(plan.expr_ref_li.len()) else {
            return None;
          };
          stage.node_li.push((
            idx,
            PlanNode::Distinct {
              input,
              on_li: start..end,
            },
          ));
        }
        map_li[idx] = in_map.clone();
        new_width[idx] = new_width[input.index()];
      }
      PlanNode::Project { input, item_li } => {
        let old_item_li = plan.project_item_li.get(range_usize(item_li))?;
        let old_item_li: Vec<ProjectItem> = old_item_li.to_vec();
        let in_map = &map_li[input.index()];
        let node_req = &req[idx];
        let mut out_map = vec![None; old_item_li.len()];
        let Ok(start) = u32::try_from(plan.project_item_li.len()) else {
          return None;
        };
        let mut kept_cnt = 0usize;
        for (slot, item) in old_item_li.into_iter().enumerate() {
          let needed = id == root
            || node_req.get(slot).copied().unwrap_or(false)
            || rows_from_expr(plan, item.expr);
          if !needed {
            continue;
          }
          let new_expr = remapper.remap(plan, item.expr, in_map)?;
          let Ok(new_slot) = u32::try_from(kept_cnt) else {
            return None;
          };
          out_map[slot] = Some(new_slot);
          kept_cnt += 1;
          plan.project_item_li.push(ProjectItem {
            expr: new_expr,
            name_id: item.name_id,
          });
        }
        let Ok(end) = u32::try_from(plan.project_item_li.len()) else {
          return None;
        };
        stage.node_li.push((
          idx,
          PlanNode::Project {
            input,
            item_li: start..end,
          },
        ));
        map_li[idx] = out_map;
        new_width[idx] = kept_cnt;
      }
      PlanNode::Aggregate(mut agg) => {
        let in_map = &map_li[agg.input.index()];
        if !agg.group_li.is_empty() {
          let old_group_li = plan.expr_ref_li.get(range_usize(agg.group_li.clone()))?;
          let old_group_li: Vec<ExprId> = old_group_li.to_vec();
          let Ok(start) = u32::try_from(plan.expr_ref_li.len()) else {
            return None;
          };
          for expr in old_group_li {
            let new_expr = remapper.remap(plan, expr, in_map)?;
            plan.expr_ref_li.push(new_expr);
          }
          let Ok(end) = u32::try_from(plan.expr_ref_li.len()) else {
            return None;
          };
          agg.group_li = start..end;
        }
        let agg_ref_li = plan.agg_ref_li.get(range_usize(agg.agg_li.clone()))?;
        let agg_ref_li: Vec<u32> = agg_ref_li.to_vec();
        for agg_idx in agg_ref_li {
          let mut item = plan.agg_item_li.get(agg_idx as usize).cloned()?;
          if let Some(arg) = item.arg {
            let new_arg = remapper.remap(plan, arg, in_map)?;
            item.arg = Some(new_arg);
          }
          if let Some(delim) = item.delim {
            let new_delim = remapper.remap(plan, delim, in_map)?;
            item.delim = Some(new_delim);
          }
          if let Some(filter) = item.filter {
            let new_filter = remapper.remap(plan, filter, in_map)?;
            item.filter = Some(new_filter);
          }
          if !item.order_li.is_empty() {
            let old_key_li = plan.sort_key_li.get(range_usize(item.order_li.clone()))?;
            let old_key_li: Vec<SortKey> = old_key_li.to_vec();
            let Ok(start) = u32::try_from(plan.sort_key_li.len()) else {
              return None;
            };
            for mut key in old_key_li {
              let new_expr = remapper.remap(plan, key.expr, in_map)?;
              key.expr = new_expr;
              plan.sort_key_li.push(key);
            }
            let Ok(end) = u32::try_from(plan.sort_key_li.len()) else {
              return None;
            };
            item.order_li = start..end;
          }
          stage.agg_item_li.push((agg_idx as usize, item));
        }
        let width = orig_width[idx];
        // The aggregate output row keeps every group and aggregate result
        // slot, so `having` remaps against the identity output map; it stays
        // correct even if a later pass starts pruning aggregate outputs.
        let out_map: Vec<Option<u32>> = (0..width).map(|slot| u32::try_from(slot).ok()).collect();
        if let Some(having) = agg.having {
          agg.having = Some(remapper.remap(plan, having, &out_map)?);
        }
        stage.node_li.push((idx, PlanNode::Aggregate(agg)));
        map_li[idx] = out_map;
        new_width[idx] = width;
      }
      PlanNode::Join(mut join) => {
        let left_idx = join.left.index();
        let right_idx = join.right.index();
        let Ok(left_new_w) = u32::try_from(new_width[left_idx]) else {
          return None;
        };
        let mut join_map = Vec::with_capacity(map_li[left_idx].len() + map_li[right_idx].len());
        join_map.extend_from_slice(&map_li[left_idx]);
        join_map.extend(
          map_li[right_idx]
            .iter()
            .map(|entry| entry.and_then(|slot| slot.checked_add(left_new_w))),
        );
        if let Some(on) = join.on {
          let new_on = remapper.remap(plan, on, &join_map)?;
          join.on = Some(new_on);
        }
        stage.node_li.push((idx, PlanNode::Join(join)));
        map_li[idx] = join_map;
        new_width[idx] = new_width[left_idx] + new_width[right_idx];
      }
      _ => return None,
    }
  }
  Some(stage)
}

/// Reusable memo table for expression remapping.
///
/// One instance lives for a whole rewrite, so the traversal allocates its
/// memo and touched-index list once instead of once per expression.
#[derive(Default)]
struct ExprRemapper {
  memo: Vec<Option<ExprId>>,
  touched: Vec<usize>,
}

impl ExprRemapper {
  /// Allocates remapped copies of expressions referencing shifted column slots.
  ///
  /// The traversal is an explicit post-order over the expression DAG with a
  /// memo table, so shared subexpressions are visited once and deeply nested
  /// expressions cannot overflow the thread stack.
  fn remap(&mut self, plan: &mut PlanIr, root: ExprId, map: &[Option<u32>]) -> Option<ExprId> {
    if root.index() >= plan.expr_node_li.len() {
      return None;
    }
    if self.memo.len() < plan.expr_node_li.len() {
      self.memo.resize(plan.expr_node_li.len(), None);
    }
    let out = self.remap_inner(plan, root, map);
    for index in self.touched.drain(..) {
      self.memo[index] = None;
    }
    out
  }

  fn remap_inner(
    &mut self,
    plan: &mut PlanIr,
    root: ExprId,
    map: &[Option<u32>],
  ) -> Option<ExprId> {
    let mut stack: Vec<(ExprId, bool)> = vec![(root, false)];
    while let Some((id, ready)) = stack.pop() {
      if self.memo.get(id.index()).is_some_and(Option::is_some) {
        continue;
      }
      if ready {
        let node = plan.expr_node_li.get(id.index())?.clone();
        let new_id = remap_node(plan, id, node, map, &self.memo)?;
        self.memo[id.index()] = Some(new_id);
        self.touched.push(id.index());
        continue;
      }
      self.touched.push(id.index());
      stack.push((id, true));
      let node = plan.expr_node_li.get(id.index())?.clone();
      push_child_expr_li(plan, &node, &mut stack);
    }
    self.memo.get(root.index()).copied().flatten()
  }
}

/// Pushes every child expression of one node onto the work stack.
fn push_child_expr_li(plan: &PlanIr, node: &ExprNode, stack: &mut Vec<(ExprId, bool)>) {
  match node {
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      stack.push((*arg, false));
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      stack.push((*left, false));
      stack.push((*right, false));
    }
    ExprNode::Case { when_li, default } => {
      stack.push((*default, false));
      if let Some(arg_li) = plan.expr_arg_li.get(range_usize(when_li.clone())) {
        stack.extend(arg_li.iter().rev().map(|&arg| (arg, false)));
      }
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      if let Some(arg_li) = plan.expr_arg_li.get(range_usize(range.clone())) {
        stack.extend(arg_li.iter().rev().map(|&arg| (arg, false)));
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
    | ExprNode::Param(_)
    | ExprNode::SqlUdf(_) => {}
  }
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
    | ExprNode::Param(_)
    | ExprNode::SqlUdf(_) => Some(orig),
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
    ExprNode::Cast { arg, to, type_mod } => {
      let new_arg = child(arg)?;
      if new_arg == arg {
        Some(orig)
      } else {
        push_expr_copy(
          plan,
          orig,
          ExprNode::Cast {
            arg: new_arg,
            to,
            type_mod,
          },
        )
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
  let set_returning = plan
    .expr_set_returning_li
    .get(orig.index())
    .copied()
    .unwrap_or(false);
  let new_id = plan.push_expr(node, ty).ok()?;
  if let Some(slot) = plan.func_name_index.get_mut(new_id.index()) {
    *slot = func_name_idx;
  }
  if let Some(slot) = plan.expr_set_returning_li.get_mut(new_id.index()) {
    *slot = set_returning;
  }
  Some(new_id)
}
