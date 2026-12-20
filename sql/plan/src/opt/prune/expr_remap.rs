//! Memoized expression slot remapping for pruned plan trees.

use core::ops::Range;

use anydb_expr::{ExprId, ExprNode};

use super::super::expr::range_usize;
use crate::ir::{PlanIr, Slot};

/// Reusable memo table for expression remapping.
///
/// One instance lives for a whole rewrite, so the traversal allocates its
/// memo and touched-index list once instead of once per expression.
#[derive(Default)]
pub(super) struct ExprRemapper {
  memo: Vec<Option<ExprId>>,
  touched: Vec<usize>,
}

impl ExprRemapper {
  /// Allocates remapped copies of expressions referencing shifted column slots.
  ///
  /// The traversal is an explicit post-order over the expression DAG with a
  /// memo table, so shared subexpressions are visited once and deeply nested
  /// expressions cannot overflow the thread stack.
  pub(super) fn remap(&mut self, plan: &mut PlanIr, root: ExprId, map: &[Option<u32>]) -> Option<ExprId> {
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
    | ExprNode::SqlUdf(_) => Some(orig),
    ExprNode::Param(slot) => {
      let Some(Slot::Subquery(sub_ref)) = plan.slot_li.get(slot as usize).cloned() else {
        return Some(orig);
      };
      if sub_ref.left_li.is_empty() {
        return Some(orig);
      }
      let old_left_li = plan
        .expr_arg_li
        .get(range_usize(sub_ref.left_li.clone()))?
        .to_vec();
      let mut inner = ExprRemapper::default();
      let mut new_left_li = Vec::with_capacity(old_left_li.len());
      let mut changed = false;
      for expr in old_left_li {
        let remapped = inner.remap(plan, expr, map)?;
        changed |= remapped != expr;
        new_left_li.push(remapped);
      }
      if !changed {
        return Some(orig);
      }
      let start = u32::try_from(plan.expr_arg_li.len()).ok()?;
      plan.expr_arg_li.extend(new_left_li);
      let end = u32::try_from(plan.expr_arg_li.len()).ok()?;
      let mut new_ref = sub_ref;
      new_ref.left_li = start..end;
      let new_slot = u32::try_from(plan.slot_li.len()).ok()?;
      plan.slot_li.push(Slot::Subquery(new_ref));
      push_expr_copy(plan, orig, ExprNode::Param(new_slot))
    }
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
