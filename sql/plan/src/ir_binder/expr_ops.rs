//! Shared expression helpers: literals, CASE and predicate expansion.

use anydb_expr::CastContext;

use super::{expr::is_char_family, shared::common_type, *};
use crate::TypeMismatchError;

impl<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider> IrBinder<'c, C, D, S> {
  pub(super) fn literal(&mut self, node: ExprNode, sql_type: SqlType) -> Result<(ExprId, ExprTy)> {
    let ty = ExprTy {
      sql_type,
      nullable: false,
    };
    Ok((self.plan.push_expr(node, ty)?, ty))
  }

  pub(super) fn lower_int(&mut self, value: i128) -> Result<(ExprId, ExprTy)> {
    if let Ok(value) = i32::try_from(value) {
      return self.literal(ExprNode::Int4(value), SqlType::Int4);
    }
    if let Ok(value) = i64::try_from(value) {
      return self.literal(ExprNode::Int8(value), SqlType::Int8);
    }
    self.literal(ExprNode::Int128(value.into()), SqlType::Int128)
  }

  pub(super) fn lower_uint(&mut self, value: u128) -> Result<(ExprId, ExprTy)> {
    if let Ok(value) = u64::try_from(value) {
      return self.literal(ExprNode::Uint8(value), SqlType::Uint8);
    }
    self.literal(ExprNode::Uint128(value.into()), SqlType::Uint128)
  }

  pub(super) fn lower_text(&mut self, value: &str) -> Result<(ExprId, ExprTy)> {
    let ty = ExprTy {
      sql_type: SqlType::Text,
      nullable: true,
    };
    // Oracle folds the empty string to `NULL`.
    if D::is_empty_str_null(value) {
      return Ok((self.plan.push_expr(ExprNode::Null, ty)?, ty));
    }
    let slot = self
      .plan
      .push_slot(Slot::Literal(BoundValue::Text(String::from(value))))?;
    let ty = ExprTy {
      sql_type: SqlType::Text,
      nullable: false,
    };
    Ok((self.plan.push_expr(ExprNode::Param(slot), ty)?, ty))
  }

  pub(super) fn push_arg_range(&mut self, arg_expr_li: &[ExprId]) -> Result<Range<u32>> {
    let start = self.plan.mark_expr_arg();
    for &arg in arg_expr_li {
      self.plan.push_expr_arg(arg)?;
    }
    self.plan.expr_arg_range_tail(start)
  }

  pub(super) fn lower_coalesce(&mut self, arg_expr_li: &[ExprId]) -> Result<(ExprId, ExprTy)> {
    let mut result = SqlType::Unknown;
    for &arg in arg_expr_li {
      result = common_numeric_type(result, self.plan.try_expr_ty(arg)?.sql_type);
    }
    if result == SqlType::Unknown {
      result = SqlType::Text;
    }
    let arg_range = self.push_arg_range(arg_expr_li)?;
    let ty = ExprTy {
      sql_type: result,
      nullable: true,
    };
    let id = self.plan.push_expr(ExprNode::Coalesce(arg_range), ty)?;
    Ok((id, ty))
  }

  pub(super) fn finish_if_call(&mut self, bound: &[ExprId]) -> Result<(ExprId, ExprTy)> {
    let cond = *bound
      .first()
      .ok_or(Error::Internal("IF missing condition"))?;
    let then_id = *bound
      .get(1)
      .ok_or(Error::Internal("IF missing then branch"))?;
    let else_id = *bound
      .get(2)
      .ok_or(Error::Internal("IF missing else branch"))?;
    let then_ty = self.plan.try_expr_ty(then_id)?;
    let else_ty = self.plan.try_expr_ty(else_id)?;
    let mut result = common_numeric_type(then_ty.sql_type, else_ty.sql_type);
    if result == SqlType::Unknown {
      result = SqlType::Text;
    }
    let when_li = self.push_arg_range(&[cond, then_id])?;
    let ty = ExprTy {
      sql_type: result,
      nullable: true,
    };
    let id = self.plan.push_expr(
      ExprNode::Case {
        when_li,
        default: else_id,
      },
      ty,
    )?;
    Ok((id, ty))
  }

  pub(super) fn finish_case(
    &mut self,
    pair_li: &[ExprId],
    default: ExprId,
    default_ty: ExprTy,
    mut result: SqlType,
  ) -> Result<(ExprId, ExprTy)> {
    result = common_numeric_type(result, default_ty.sql_type);
    if result == SqlType::Unknown {
      result = SqlType::Text;
    }
    let ty = ExprTy {
      sql_type: result,
      nullable: true,
    };
    let id = emit_case(self, pair_li, default, result)?;
    Ok((id, ty))
  }

  /// Resolves the target operand type and cast context for arithmetic/bitwise operators.
  pub(super) fn binary_arith_target(
    &self,
    left: SqlType,
    right: SqlType,
    bitwise: bool,
  ) -> Result<(SqlType, CastContext)> {
    if (left.is_numeric() || left == SqlType::Unknown)
      && (right.is_numeric() || right == SqlType::Unknown)
    {
      return Ok((common_numeric_type(left, right), CastContext::Implicit));
    }
    if D::KIND == EngineId::MARIADB
      && ((left.is_numeric() && is_char_family(right))
        || (right.is_numeric() && is_char_family(left)))
    {
      return Ok((common_numeric_type(left, right), CastContext::Explicit));
    }
    if bitwise
      && (matches!(left, SqlType::Bit | SqlType::VarBit)
        || matches!(right, SqlType::Bit | SqlType::VarBit))
    {
      return Ok((common_type(left, right)?, CastContext::Implicit));
    }
    let common = common_type(left, right)?;
    if !common.is_numeric() && common != SqlType::Unknown {
      return Err(Error::TypeMismatch(Box::new(TypeMismatchError {
        from: common.name(),
        to: SqlType::Numeric.name(),
      })));
    }
    Ok((common, CastContext::Implicit))
  }

  /// Resolves the target operand type and cast context for comparison operators.
  pub(super) fn binary_cmp_target(
    &self,
    left: SqlType,
    right: SqlType,
  ) -> Result<(SqlType, CastContext)> {
    if (left.is_numeric() || left == SqlType::Unknown)
      && (right.is_numeric() || right == SqlType::Unknown)
    {
      return Ok((common_numeric_type(left, right), CastContext::Implicit));
    }
    if D::KIND == EngineId::MARIADB
      && ((left.is_numeric() && is_char_family(right))
        || (right.is_numeric() && is_char_family(left)))
    {
      return Ok((common_numeric_type(left, right), CastContext::Explicit));
    }
    Ok((common_type(left, right)?, CastContext::Implicit))
  }
}

/// Resolves the result type of calendar `+` and `-` arithmetic.
pub(super) fn temporal_binary_type(op: BinaryOp, left: SqlType, right: SqlType) -> Option<SqlType> {
  let add = matches!(op, BinaryOp::Add);
  let sub = matches!(op, BinaryOp::Sub);
  if !add && !sub {
    return None;
  }
  match (left, right) {
    (SqlType::Date, SqlType::Date) if sub => Some(SqlType::Int4),
    (SqlType::Time, SqlType::Time) if sub => Some(SqlType::Interval),
    (SqlType::TimeTz, SqlType::TimeTz) if sub => Some(SqlType::Interval),
    (SqlType::Date, SqlType::Time) | (SqlType::Time, SqlType::Date) if add => {
      Some(SqlType::Timestamp)
    }
    (SqlType::Date, SqlType::TimeTz) | (SqlType::TimeTz, SqlType::Date) if add => {
      Some(SqlType::TimestampTz)
    }
    (SqlType::Date, SqlType::Timestamp | SqlType::TimestampTz)
    | (SqlType::Timestamp | SqlType::TimestampTz, SqlType::Date)
    | (SqlType::Timestamp, SqlType::TimestampTz)
    | (SqlType::TimestampTz, SqlType::Timestamp)
      if sub =>
    {
      Some(SqlType::Interval)
    }
    (SqlType::Date, other) if other.is_integer() => Some(SqlType::Date),
    (other, SqlType::Date) if add && other.is_integer() => Some(SqlType::Date),
    (SqlType::Date, SqlType::Interval) => Some(SqlType::Timestamp),
    (SqlType::Interval, SqlType::Date) if add => Some(SqlType::Timestamp),
    (SqlType::Timestamp, SqlType::Timestamp) | (SqlType::TimestampTz, SqlType::TimestampTz)
      if sub =>
    {
      Some(SqlType::Interval)
    }
    (SqlType::Timestamp, SqlType::Interval) => Some(SqlType::Timestamp),
    (SqlType::Interval, SqlType::Timestamp) if add => Some(SqlType::Timestamp),
    (SqlType::TimestampTz, SqlType::Interval) => Some(SqlType::TimestampTz),
    (SqlType::Interval, SqlType::TimestampTz) if add => Some(SqlType::TimestampTz),
    (SqlType::Time, SqlType::Interval) => Some(SqlType::Time),
    (SqlType::Interval, SqlType::Time) if add => Some(SqlType::Time),
    (SqlType::TimeTz, SqlType::Interval) => Some(SqlType::TimeTz),
    (SqlType::Interval, SqlType::TimeTz) if add => Some(SqlType::TimeTz),
    (SqlType::Interval, SqlType::Interval) => Some(SqlType::Interval),
    _ => None,
  }
}
