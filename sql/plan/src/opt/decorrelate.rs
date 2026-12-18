//! Logical subquery decorrelation rewrites over [`PlanIr`].
//!
//! Normalizes `left <op> ANY/ALL (SELECT ...)` expressions (emitted by the
//! dialect binder as `ArrayAnyOp`/`ArrayAllOp` over `SubqueryKind::Array`) into
//! [`SubqueryKind::In`], `NOT (SubqueryKind::In)`, or
//! [`SubqueryKind::Quantified`] so the execution compiler can lower them into
//! single-pass hash/extremum operators instead of per-row array materialization.

use anydb_base::SqlType;
use anydb_expr::{ExprId, ExprNode, FuncId};
use ihash::{HashMap, HashMapExt};

use crate::ir::{ExprTy, PlanIr, Slot, SubqueryKind, SubqueryRef};

/// Rewrites `ArrayAnyOp`/`ArrayAllOp` over `SubqueryKind::Array` into
/// `SubqueryKind::In`, `NOT(In)`, or `SubqueryKind::Quantified`.
///
/// Returns `true` when at least one quantified subquery expression was rewritten.
pub fn decorrelate_subqueries(plan: &mut PlanIr) -> bool {
  if plan.expr_node_li.is_empty() || plan.slot_li.is_empty() {
    return false;
  }

  let mut slot_use_cnt: HashMap<u32, usize> = HashMap::new();
  for node in &plan.expr_node_li {
    if let ExprNode::Param(slot) = node {
      *slot_use_cnt.entry(*slot).or_insert(0) += 1;
    }
  }
  let mut subplan_use_cnt: HashMap<u32, usize> = HashMap::new();
  for slot in &plan.slot_li {
    if let Slot::Subquery(reference) = slot {
      *subplan_use_cnt.entry(reference.plan.0).or_insert(0) += 1;
    }
  }

  let orig_expr_len = plan.expr_node_li.len();
  let mut changed = false;

  for expr_idx in 0..orig_expr_len {
    let Some(ExprNode::FuncCall { id, arg_li }) = plan.expr_node_li.get(expr_idx).cloned() else {
      continue;
    };
    let all = match id {
      FuncId::ArrayAnyOp => false,
      FuncId::ArrayAllOp => true,
      _ => continue,
    };
    let Some(arg_slice) = plan
      .expr_arg_li
      .get(arg_li.start as usize..arg_li.end as usize)
      .filter(|slice| slice.len() == 3)
      .map(<[ExprId]>::to_vec)
    else {
      continue;
    };
    let left_expr = arg_slice[0];
    let array_expr = arg_slice[1];
    let code_expr = arg_slice[2];

    let Some(op_code) = extract_op_code(plan, code_expr) else {
      continue;
    };
    if !(0..=13).contains(&op_code) {
      continue;
    }

    let Some((sub_slot, cast_elem_ty)) = unwrap_array_subquery_slot(plan, array_expr) else {
      continue;
    };
    let Some(Slot::Subquery(sub_ref)) = plan.slot_li.get(sub_slot as usize).cloned() else {
      continue;
    };
    if sub_ref.kind != SubqueryKind::Array {
      continue;
    }
    if slot_use_cnt.get(&sub_slot).copied().unwrap_or(0) != 1
      || subplan_use_cnt.get(&sub_ref.plan.0).copied().unwrap_or(0) != 1
    {
      continue;
    }

    let Ok(left_start) = u32::try_from(plan.expr_arg_li.len()) else {
      continue;
    };
    plan.expr_arg_li.push(left_expr);
    let Ok(left_end) = u32::try_from(plan.expr_arg_li.len()) else {
      continue;
    };
    let elem_ty = cast_elem_ty.unwrap_or(sub_ref.elem_ty);

    if op_code == 0 && !all {
      // `left = ANY (SELECT ...)` is semantically identical to `left IN (SELECT ...)`.
      plan.slot_li[sub_slot as usize] = Slot::Subquery(SubqueryRef {
        plan: sub_ref.plan,
        kind: SubqueryKind::In,
        left_li: left_start..left_end,
        elem_ty,
      });
      plan.expr_node_li[expr_idx] = ExprNode::Param(sub_slot);
      changed = true;
    } else if op_code == 1 && all {
      // `left <> ALL (SELECT ...)` is semantically identical to `NOT (left IN (SELECT ...))`.
      plan.slot_li[sub_slot as usize] = Slot::Subquery(SubqueryRef {
        plan: sub_ref.plan,
        kind: SubqueryKind::In,
        left_li: left_start..left_end,
        elem_ty,
      });
      let Ok(in_expr) = plan.push_expr(
        ExprNode::Param(sub_slot),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: true,
        },
      ) else {
        continue;
      };
      plan.expr_node_li[expr_idx] = ExprNode::Not(in_expr);
      changed = true;
    } else {
      plan.slot_li[sub_slot as usize] = Slot::Subquery(SubqueryRef {
        plan: sub_ref.plan,
        kind: SubqueryKind::Quantified { op_code, all },
        left_li: left_start..left_end,
        elem_ty,
      });
      plan.expr_node_li[expr_idx] = ExprNode::Param(sub_slot);
      changed = true;
    }
  }

  changed
}

fn extract_op_code(plan: &PlanIr, expr: ExprId) -> Option<i32> {
  match plan.expr_node_li.get(expr.index())? {
    ExprNode::Int4(v) => Some(*v),
    ExprNode::Int1(v) => Some(i32::from(*v)),
    ExprNode::Int2(v) => Some(i32::from(*v)),
    ExprNode::Int8(v) => i32::try_from(*v).ok(),
    _ => None,
  }
}

fn unwrap_array_subquery_slot(plan: &PlanIr, mut expr: ExprId) -> Option<(u32, Option<SqlType>)> {
  let mut cast_elem_ty = None;
  loop {
    match plan.expr_node_li.get(expr.index())? {
      ExprNode::Param(slot) => return Some((*slot, cast_elem_ty)),
      ExprNode::Cast { arg, to, .. } => {
        if cast_elem_ty.is_none() {
          cast_elem_ty = to.array_element();
        }
        expr = *arg;
      }
      _ => return None,
    }
  }
}
