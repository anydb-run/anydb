//! Type coercion between bound expressions.

use anydb_base::SqlType;
use anydb_expr::{CastContext, ExprId, ExprNode, UnaryOp, can_cast};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  ir::{BoundValue, ExprTy, Slot},
};

use super::{Binder, is_polymorphic, numeric_common};

impl<C: CatalogView> Binder<'_, C> {
  // --- type coercion ------------------------------------------------------

  pub(super) fn is_float_literal(&self, expr: ExprId) -> bool {
    match self.plan.expr_node_li.get(expr.index()) {
      Some(ExprNode::Float8(_)) => true,
      Some(ExprNode::Unary {
        op: UnaryOp::Neg,
        arg,
      }) => matches!(
        self.plan.expr_node_li.get(arg.index()),
        Some(ExprNode::Float8(_))
      ),
      _ => false,
    }
  }

  pub(crate) fn cast_expr(
    &mut self,
    expr: ExprId,
    to: SqlType,
    context: CastContext,
  ) -> Result<ExprId> {
    let from = self.ty_of(expr);
    if from.sql_type == to {
      return Ok(expr);
    }
    if from.sql_type == SqlType::Unknown {
      let param = self.param_of(expr);
      if let Some(index) = param {
        self.constrain_param(index, to);
        if let Some(ty) = self.plan.expr_ty_li.get_mut(expr.index()) {
          ty.sql_type = to;
        }
        return Ok(expr);
      }
      return self.make_expr(
        ExprNode::Cast { arg: expr, to },
        ExprTy {
          sql_type: to,
          nullable: from.nullable,
        },
      );
    }
    // A polymorphic slot carries a value whose concrete type is resolved from
    // the surrounding expression, so coercion only retags it.
    if is_polymorphic(from.sql_type) || is_polymorphic(to) {
      if let Some(ty) = self.plan.expr_ty_li.get_mut(expr.index()) {
        ty.sql_type = to;
      }
      return Ok(expr);
    }
    if can_cast(from.sql_type, to, context)
      || (matches!(to, SqlType::Bit | SqlType::VarBit) && matches!(context, CastContext::Explicit))
      || (from.sql_type == SqlType::Float8 && to == SqlType::Float4 && self.is_float_literal(expr))
    {
      return self.make_expr(
        ExprNode::Cast { arg: expr, to },
        ExprTy {
          sql_type: to,
          nullable: from.nullable,
        },
      );
    }
    Err(Error::TypeMismatch {
      from: from.sql_type.name(),
      to: to.name(),
    })
  }

  pub(crate) fn param_of(&self, expr: ExprId) -> Option<u32> {
    let node = self.plan.expr_node_li.get(expr.index())?;
    let ExprNode::Param(slot) = node else {
      return None;
    };
    match self.plan.slot_li.get(*slot as usize)? {
      Slot::Param(index) => Some(*index),
      _ => None,
    }
  }

  pub(crate) fn coerce_bool(&mut self, expr: ExprId) -> Result<ExprId> {
    self.cast_expr(expr, SqlType::Bool, CastContext::Implicit)
  }

  pub(crate) fn unify_pair(
    &mut self,
    left: ExprId,
    right: ExprId,
    context: CastContext,
    fallback: Option<SqlType>,
  ) -> Result<(ExprId, ExprId, SqlType)> {
    let left_ty = self.ty_of(left);
    let right_ty = self.ty_of(right);
    if left_ty.sql_type == right_ty.sql_type {
      let result = if left_ty.sql_type == SqlType::Unknown {
        fallback.unwrap_or(SqlType::Unknown)
      } else {
        left_ty.sql_type
      };
      return Ok((left, right, result));
    }
    if left_ty.sql_type == SqlType::Unknown {
      let left = self.cast_expr(left, right_ty.sql_type, context)?;
      return Ok((left, right, right_ty.sql_type));
    }
    if right_ty.sql_type == SqlType::Unknown {
      let right = self.cast_expr(right, left_ty.sql_type, context)?;
      return Ok((left, right, left_ty.sql_type));
    }
    // Polymorphic slots adopt the concrete side's type, mirroring how
    // PostgreSQL resolves `anyelement` operands to the other input.
    let left_poly = is_polymorphic(left_ty.sql_type);
    let right_poly = is_polymorphic(right_ty.sql_type);
    if left_poly || right_poly {
      let result = if left_poly && right_poly {
        SqlType::Text
      } else if left_poly {
        right_ty.sql_type
      } else {
        left_ty.sql_type
      };
      if let Some(ty) = self.plan.expr_ty_li.get_mut(left.index()) {
        ty.sql_type = result;
      }
      if let Some(ty) = self.plan.expr_ty_li.get_mut(right.index()) {
        ty.sql_type = result;
      }
      return Ok((left, right, result));
    }
    if can_cast(left_ty.sql_type, right_ty.sql_type, CastContext::Implicit) {
      let left = self.cast_expr(left, right_ty.sql_type, CastContext::Implicit)?;
      return Ok((left, right, right_ty.sql_type));
    }
    if can_cast(right_ty.sql_type, left_ty.sql_type, CastContext::Implicit) {
      let right = self.cast_expr(right, left_ty.sql_type, CastContext::Implicit)?;
      return Ok((left, right, left_ty.sql_type));
    }
    if left_ty.sql_type.is_numeric() && right_ty.sql_type.is_numeric() {
      let common = numeric_common(left_ty.sql_type, right_ty.sql_type);
      let left = self.cast_expr(left, common, CastContext::Assignment)?;
      let right = self.cast_expr(right, common, CastContext::Assignment)?;
      return Ok((left, right, common));
    }
    if self.is_text_literal(left)
      && can_cast(SqlType::Text, right_ty.sql_type, CastContext::Explicit)
    {
      let left = self.cast_expr(left, right_ty.sql_type, CastContext::Explicit)?;
      return Ok((left, right, right_ty.sql_type));
    }
    if self.is_text_literal(right)
      && can_cast(SqlType::Text, left_ty.sql_type, CastContext::Explicit)
    {
      let right = self.cast_expr(right, left_ty.sql_type, CastContext::Explicit)?;
      return Ok((left, right, left_ty.sql_type));
    }
    Err(Error::TypeMismatch {
      from: left_ty.sql_type.name(),
      to: right_ty.sql_type.name(),
    })
  }

  pub(super) fn is_text_literal(&self, expr: ExprId) -> bool {
    match self.plan.expr_node_li.get(expr.index()) {
      Some(ExprNode::Text(_)) => true,
      Some(ExprNode::Param(slot)) => {
        matches!(
          self.plan.slot_li.get(*slot as usize),
          Some(Slot::Literal(BoundValue::Text(_)))
        )
      }
      _ => false,
    }
  }
}
