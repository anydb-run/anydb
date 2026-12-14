//! Column-requirement bitset helpers.

use core::ops::Range;

use anydb_expr::{ExprId, ExprIr, ExprNode, FuncId};

use crate::ir::PlanIr;

pub(super) fn mark_expr_col(ir: &ExprIr<'_>, root: ExprId, req: &mut [bool]) -> Option<()> {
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
      | ExprNode::Param(_)
      | ExprNode::SqlUdf(_) => {}
    }
  }
  Some(())
}

/// Whether `expr` expands its owning projection into one row per element.
///
/// The executor spreads these expressions, so pruning one away would change the
/// result cardinality even when no parent projection references its slot.
pub(super) fn rows_from_expr(plan: &PlanIr, expr: ExprId) -> bool {
  if plan
    .expr_set_returning_li
    .get(expr.index())
    .copied()
    .unwrap_or(false)
  {
    return true;
  }
  matches!(
    plan.expr_node_li.get(expr.index()),
    Some(ExprNode::FuncCall { id, .. })
      if matches!(
        id,
        FuncId::Unnest
          | FuncId::GenerateSubscripts
          | FuncId::JsonbArrayElements
          | FuncId::JsonbArrayElementsText
          | FuncId::JsonArrayElements
          | FuncId::JsonArrayElementsText
          | FuncId::JsonObjectKeys
          | FuncId::JsonbObjectKeys
      )
  )
}

pub(super) fn or_bit(dst: &mut [bool], src: &[bool]) -> Option<()> {
  if dst.len() != src.len() {
    return None;
  }
  for (d, &s) in dst.iter_mut().zip(src) {
    *d |= s;
  }
  Some(())
}

pub(super) const fn range_len(range: Range<u32>) -> usize {
  range.end.saturating_sub(range.start) as usize
}

pub(super) const fn range_usize(range: Range<u32>) -> Range<usize> {
  range.start as usize..range.end as usize
}
