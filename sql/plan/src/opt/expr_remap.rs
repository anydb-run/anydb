//! Shared expression-copy and argument-range helpers for plan remappers.

use core::ops::Range;

use anydb_expr::{ExprId, ExprNode};

use crate::ir::PlanIr;

/// Remaps an expression-argument range through a memoized child map.
pub(super) fn remap_arg_range(
  plan: &mut PlanIr,
  range: Range<u32>,
  memo: &[Option<ExprId>],
) -> Option<Range<u32>> {
  let old_arg_li = plan
    .expr_arg_li
    .get(range.start as usize..range.end as usize)?;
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

/// Pushes one expression node carrying the same type and side metadata as `orig`.
pub(super) fn push_expr_copy(plan: &mut PlanIr, orig: ExprId, node: ExprNode) -> Option<ExprId> {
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
