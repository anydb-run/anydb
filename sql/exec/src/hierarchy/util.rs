use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::PlanIr;

use super::EquiPair;
use crate::expr::{Predicate, ScalarExpr};

/// Extracts `PRIOR parent = child` equality pairs from a predicate.
pub(super) fn extract_equi(pred: &Predicate, base: usize) -> Vec<EquiPair> {
  let mut out = Vec::new();
  collect_equi(pred, base, &mut out);
  out
}

fn collect_equi(pred: &Predicate, base: usize, out: &mut Vec<EquiPair>) {
  match pred {
    Predicate::And(pred_li) => {
      for item in pred_li {
        collect_equi(item, base, out);
      }
    }
    Predicate::Eq(left, right) => {
      let left = scalar_col(left);
      let right = scalar_col(right);
      if let (Some(left), Some(right)) = (left, right) {
        push_pair(left, right, base, out);
      }
    }
    Predicate::Bound(ScalarExpr::Bound(bound)) => {
      collect_bound_equi(&PlanIr::as_ref(&bound.plan), bound.expr, base, out);
    }
    _ => {}
  }
}

fn collect_bound_equi(
  plan: &anydb_plan::PlanRef<'_>,
  root: ExprId,
  base: usize,
  out: &mut Vec<EquiPair>,
) {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.expr.node(id) {
      Some(ExprNode::And(left, right)) => {
        stack.push(*right);
        stack.push(*left);
      }
      Some(ExprNode::Binary {
        op: BinaryOp::Eq,
        left,
        right,
      }) => {
        let left = ir_col(plan, *left);
        let right = ir_col(plan, *right);
        if let (Some(left), Some(right)) = (left, right) {
          push_pair(left, right, base, out);
        }
      }
      _ => {}
    }
  }
}

fn push_pair(left: usize, right: usize, base: usize, out: &mut Vec<EquiPair>) {
  let (child, parent) = if left < base && (base..base.saturating_mul(2)).contains(&right) {
    (left, right.saturating_sub(base))
  } else if right < base && (base..base.saturating_mul(2)).contains(&left) {
    (right, left.saturating_sub(base))
  } else {
    return;
  };
  out.push(EquiPair { child, parent });
}

fn scalar_col(expr: &ScalarExpr) -> Option<usize> {
  match expr {
    ScalarExpr::Col(col) => Some(*col),
    ScalarExpr::Bound(bound) => ir_col(&PlanIr::as_ref(&bound.plan), bound.expr),
    _ => None,
  }
}

fn ir_col(plan: &anydb_plan::PlanRef<'_>, id: ExprId) -> Option<usize> {
  match plan.expr.node(id)? {
    ExprNode::Column(slot) => usize::try_from(*slot).ok(),
    ExprNode::Cast { arg, .. } => ir_col(plan, *arg),
    _ => None,
  }
}

/// Largest column slot any predicate branch reads.
pub(super) fn predicate_max_col(pred: &Predicate) -> Option<usize> {
  match pred {
    Predicate::Always(_) => None,
    Predicate::IsNull(expr) | Predicate::IsNotNull(expr) | Predicate::Bound(expr) => {
      scalar_max_col(expr)
    }
    Predicate::Eq(left, right)
    | Predicate::Ne(left, right)
    | Predicate::Lt(left, right)
    | Predicate::Le(left, right)
    | Predicate::Gt(left, right)
    | Predicate::Ge(left, right) => scalar_max_col(left).max(scalar_max_col(right)),
    Predicate::In { expr, value_li, .. } => {
      value_li.iter().fold(scalar_max_col(expr), |best, item| {
        best.max(scalar_max_col(item))
      })
    }
    Predicate::And(pred_li) | Predicate::Or(pred_li) => pred_li
      .iter()
      .fold(None, |best, item| best.max(predicate_max_col(item))),
    Predicate::Not(inner) => predicate_max_col(inner),
  }
}

fn scalar_max_col(expr: &ScalarExpr) -> Option<usize> {
  match expr {
    ScalarExpr::Const(_) => None,
    ScalarExpr::Col(col) => Some(*col),
    ScalarExpr::Bound(bound) => ir_max_col(&PlanIr::as_ref(&bound.plan), bound.expr, 0),
    ScalarExpr::ColOffset { inner, offset } => {
      scalar_max_col(inner).map(|col| col.saturating_add(*offset))
    }
    ScalarExpr::LaneBound(lane) => scalar_max_col(&lane.inner),
    ScalarExpr::Unnest(inner) => scalar_max_col(inner),
  }
}

fn ir_max_col(plan: &anydb_plan::PlanRef<'_>, id: ExprId, depth: usize) -> Option<usize> {
  if depth > 256 {
    return None;
  }
  let node = plan.expr.node(id)?;
  let next = depth.saturating_add(1);
  match node {
    ExprNode::Column(slot) => usize::try_from(*slot).ok(),
    ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => {
      ir_max_col(plan, *arg, next)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      ir_max_col(plan, *left, next).max(ir_max_col(plan, *right, next))
    }
    ExprNode::Case { when_li, default } => {
      let arg = plan.expr.arg_slice(when_li.clone()).and_then(|slice| {
        slice
          .iter()
          .fold(None, |best, item| best.max(ir_max_col(plan, *item, next)))
      });
      arg.max(ir_max_col(plan, *default, next))
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      plan.expr.arg_slice(range.clone()).and_then(|slice| {
        slice
          .iter()
          .fold(None, |best, item| best.max(ir_max_col(plan, *item, next)))
      })
    }
    _ => None,
  }
}
