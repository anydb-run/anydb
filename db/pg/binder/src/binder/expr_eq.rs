//! Structural equality of bound expressions.

use core::ops::Range;

use anydb_expr::{ExprId, ExprNode};
use anydb_plan::{catalog::CatalogView, ir::Slot};

use super::Binder;

impl<C: CatalogView> Binder<'_, C> {
  /// Structural equality of two bound expressions.
  pub(crate) fn expr_eq(&self, left: ExprId, right: ExprId) -> bool {
    if left == right {
      return true;
    }
    let (Some(a), Some(b)) = (
      self.plan.expr_node_li.get(left.index()),
      self.plan.expr_node_li.get(right.index()),
    ) else {
      return false;
    };
    self.node_eq(a, b)
  }

  pub(super) fn node_eq(&self, a: &ExprNode, b: &ExprNode) -> bool {
    match (a, b) {
      (ExprNode::Unary { op: ao, arg: aa }, ExprNode::Unary { op: bo, arg: ba }) => {
        ao == bo && self.expr_eq(*aa, *ba)
      }
      (
        ExprNode::Binary {
          op: ao,
          left: al,
          right: ar,
        },
        ExprNode::Binary {
          op: bo,
          left: bl,
          right: br,
        },
      ) => ao == bo && self.expr_eq(*al, *bl) && self.expr_eq(*ar, *br),
      (ExprNode::And(al, ar), ExprNode::And(bl, br))
      | (ExprNode::Or(al, ar), ExprNode::Or(bl, br)) => {
        self.expr_eq(*al, *bl) && self.expr_eq(*ar, *br)
      }
      (ExprNode::Not(a), ExprNode::Not(b)) => self.expr_eq(*a, *b),
      (
        ExprNode::IsDistinct {
          left: al,
          right: ar,
          negated: an,
        },
        ExprNode::IsDistinct {
          left: bl,
          right: br,
          negated: bn,
        },
      ) => an == bn && self.expr_eq(*al, *bl) && self.expr_eq(*ar, *br),
      (
        ExprNode::Case {
          when_li: aw,
          default: ad,
        },
        ExprNode::Case {
          when_li: bw,
          default: bd,
        },
      ) => self.arg_range_eq(aw, bw) && self.expr_eq(*ad, *bd),
      (ExprNode::Coalesce(ar), ExprNode::Coalesce(br)) => self.arg_range_eq(ar, br),
      (ExprNode::NullIf(al, ar), ExprNode::NullIf(bl, br)) => {
        self.expr_eq(*al, *bl) && self.expr_eq(*ar, *br)
      }
      (
        ExprNode::Cast {
          arg: aa, to: at, ..
        },
        ExprNode::Cast {
          arg: ba, to: bt, ..
        },
      ) => at == bt && self.expr_eq(*aa, *ba),
      (ExprNode::FuncCall { id: ai, arg_li: ar }, ExprNode::FuncCall { id: bi, arg_li: br }) => {
        ai == bi && self.arg_range_eq(ar, br)
      }
      (ExprNode::Param(sa), ExprNode::Param(sb)) => {
        match (
          self.plan.slot_li.get(*sa as usize),
          self.plan.slot_li.get(*sb as usize),
        ) {
          (Some(a), Some(b)) => self.slot_eq(a, b),
          _ => sa == sb,
        }
      }
      _ => a == b,
    }
  }

  pub(super) fn arg_range_eq(&self, left: &Range<u32>, right: &Range<u32>) -> bool {
    if left.end.saturating_sub(left.start) != right.end.saturating_sub(right.start) {
      return false;
    }
    let count = left.end.saturating_sub(left.start);
    (0..count).all(|offset| {
      let left = self
        .plan
        .expr_arg_li
        .get(left.start.saturating_add(offset) as usize);
      let right = self
        .plan
        .expr_arg_li
        .get(right.start.saturating_add(offset) as usize);
      match (left, right) {
        (Some(left), Some(right)) => self.expr_eq(*left, *right),
        _ => false,
      }
    })
  }

  pub(super) fn slot_eq(&self, left: &Slot, right: &Slot) -> bool {
    match (left, right) {
      (Slot::Literal(a), Slot::Literal(b)) => a == b,
      (Slot::Param(a), Slot::Param(b)) => a == b,
      (Slot::OuterRef(a), Slot::OuterRef(b)) => a == b,
      (Slot::Aggregate(a), Slot::Aggregate(b)) => a == b,
      (Slot::Window(a), Slot::Window(b)) => a == b,
      (Slot::Subquery(a), Slot::Subquery(b)) => a == b,
      _ => false,
    }
  }

  /// Returns the slot of a bare column expression.
  pub(crate) fn bare_slot(&self, id: ExprId) -> Option<u32> {
    match self.plan.expr_node_li.get(id.index())? {
      ExprNode::Column(slot) => Some(*slot),
      _ => None,
    }
  }
}
