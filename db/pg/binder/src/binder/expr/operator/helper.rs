//! Helper routines for concatenation, plugin, JSON, array and temporal operators.

use anydb_base::SqlDecimal;
use anydb_expr::{BinaryOp, CastContext, ExprId, ExprNode, FuncId, UnaryOp};
use anydb_plan::{
  Error, Result,
  catalog::CatalogView,
  common_type,
  ir::{BoundValue, ExprTy, Slot},
};
use anydb_spi_plugin::PluginOpDef;
use anydb_spi_type::SqlType;

use super::super::Binder;

impl<C: CatalogView> Binder<'_, C> {
  /// Emits an extension operator when the symbol has a catalog overload for the
  /// operand types, before the built-in structural rule runs.
  ///
  /// The built-in rules compare and concatenate plain text, so an extension
  /// logical type such as `citext` or `hstore` must resolve through
  /// `catalog.plugin_op` exactly like PostgreSQL's operator lookup.
  pub(in crate::binder::expr) fn try_plugin_binary(
    &mut self,
    symbol: &str,
    left: ExprId,
    right: ExprId,
    left_sql_ty: SqlType,
    right_sql_ty: SqlType,
  ) -> Result<Option<ExprId>> {
    let (lookup, negated) = match symbol {
      "!=" => ("<>", false),
      "!~" => ("~", true),
      "!~*" => ("~*", true),
      "!~~" => ("~~", true),
      "!~~*" => ("~~*", true),
      other => (other, false),
    };
    if !matches!(
      lookup,
      "=" | "<>" | "<" | "<=" | ">" | ">=" | "||" | "-" | "~" | "~*" | "~~" | "~~*"
    ) {
      return Ok(None);
    }
    let Some(op_def) = self
      .catalog
      .plugin_op(lookup, Some(left_sql_ty), right_sql_ty)
    else {
      return Ok(None);
    };
    let node = self.emit_plugin_binary_op(left, right, op_def)?;
    if !negated {
      return Ok(Some(node));
    }
    let nullable = self.ty_of(node).nullable;
    self.negate_if(true, node, nullable).map(Some)
  }

  pub(super) fn bind_concat_op(
    &mut self,
    left: ExprId,
    right: ExprId,
    left_sql_ty: SqlType,
    right_sql_ty: SqlType,
  ) -> Result<ExprId> {
    if left_sql_ty == SqlType::Jsonb || right_sql_ty == SqlType::Jsonb {
      // `jsonb || jsonb` merges objects instead of concatenating text.
      let left = self.cast_expr(left, SqlType::Jsonb, CastContext::Assignment)?;
      let right = self.cast_expr(right, SqlType::Jsonb, CastContext::Assignment)?;
      let nullable = self.ty_of(left).nullable || self.ty_of(right).nullable;
      let start = self.plan.expr_arg_li.len();
      self.plan.expr_arg_li.push(left);
      self.plan.expr_arg_li.push(right);
      let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
      let node = self.make_expr(
        ExprNode::FuncCall {
          id: FuncId::JsonbConcat,
          arg_li,
        },
        ExprTy {
          sql_type: SqlType::Jsonb,
          nullable,
        },
      )?;
      self.canonicalize(node, "pg_catalog.jsonb_concat")?;
      return Ok(node);
    }
    let left_bit = matches!(left_sql_ty, SqlType::Bit | SqlType::VarBit);
    let right_bit = matches!(right_sql_ty, SqlType::Bit | SqlType::VarBit);
    if (left_bit || right_bit)
      && (left_bit || left_sql_ty == SqlType::Unknown)
      && (right_bit || right_sql_ty == SqlType::Unknown)
    {
      let result = if left_sql_ty == SqlType::Bit && right_sql_ty == SqlType::Bit {
        SqlType::Bit
      } else {
        SqlType::VarBit
      };
      let left = if left_sql_ty == SqlType::Unknown {
        self.cast_expr(left, result, CastContext::Implicit)?
      } else {
        left
      };
      let right = if right_sql_ty == SqlType::Unknown {
        self.cast_expr(right, result, CastContext::Implicit)?
      } else {
        right
      };
      let nullable = self.ty_of(left).nullable || self.ty_of(right).nullable;
      return self.make_expr(
        ExprNode::Binary {
          op: BinaryOp::Concat,
          left,
          right,
        },
        ExprTy {
          sql_type: result,
          nullable,
        },
      );
    }
    if (left_sql_ty == SqlType::Bytea && matches!(right_sql_ty, SqlType::Bytea | SqlType::Unknown))
      || (right_sql_ty == SqlType::Bytea
        && matches!(left_sql_ty, SqlType::Bytea | SqlType::Unknown))
    {
      return self.bind_bytea_concat(left, right, left_sql_ty, right_sql_ty);
    }
    if !is_text_like(left_sql_ty)
      && left_sql_ty != SqlType::Unknown
      && !is_text_like(right_sql_ty)
      && right_sql_ty != SqlType::Unknown
    {
      return Err(Error::Unsupported("operator does not exist"));
    }
    let left = self.cast_expr(left, SqlType::Text, CastContext::Assignment)?;
    let right = self.cast_expr(right, SqlType::Text, CastContext::Assignment)?;
    let left_ty = self.ty_of(left);
    let right_ty = self.ty_of(right);
    self.make_expr(
      ExprNode::Binary {
        op: BinaryOp::Concat,
        left,
        right,
      },
      ExprTy {
        sql_type: SqlType::Text,
        nullable: left_ty.nullable || right_ty.nullable,
      },
    )
  }

  pub(in crate::binder::expr) fn emit_plugin_binary_op(
    &mut self,
    left: ExprId,
    right: ExprId,
    op_def: PluginOpDef,
  ) -> Result<ExprId> {
    let left = match op_def.left_ty {
      Some(ty)
        if !matches!(
          ty,
          SqlType::AnyElement | SqlType::AnyArray | SqlType::Unknown
        ) =>
      {
        self.cast_expr(left, ty, CastContext::Implicit)?
      }
      _ => left,
    };
    let right_ty = op_def.right_ty;
    let right = if !matches!(
      right_ty,
      SqlType::AnyElement | SqlType::AnyArray | SqlType::Unknown
    ) {
      self.cast_expr(right, right_ty, CastContext::Implicit)?
    } else {
      right
    };
    let left_ty = self.ty_of(left);
    let right_ty = self.ty_of(right);
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(left);
    self.plan.expr_arg_li.push(right);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li,
      },
      ExprTy {
        sql_type: op_def.ret_ty,
        nullable: left_ty.nullable || right_ty.nullable,
      },
    )?;
    self.canonicalize(node, &op_def.func_name)?;
    Ok(node)
  }

  /// Concatenates two `bytea` values through hex text so the shared `text`
  /// concatenation kernel carries every byte without lossy text conversion.
  fn bind_bytea_concat(
    &mut self,
    left: ExprId,
    right: ExprId,
    left_sql_ty: SqlType,
    right_sql_ty: SqlType,
  ) -> Result<ExprId> {
    let left = if left_sql_ty == SqlType::Bytea {
      left
    } else {
      self.cast_expr(left, SqlType::Bytea, CastContext::Implicit)?
    };
    let right = if right_sql_ty == SqlType::Bytea {
      right
    } else {
      self.cast_expr(right, SqlType::Bytea, CastContext::Implicit)?
    };
    let left_hex = self.emit_bytea_hex_call(FuncId::Encode, left, SqlType::Text)?;
    let right_hex = self.emit_bytea_hex_call(FuncId::Encode, right, SqlType::Text)?;
    let nullable = self.ty_of(left_hex).nullable || self.ty_of(right_hex).nullable;
    let joined = self.make_expr(
      ExprNode::Binary {
        op: BinaryOp::Concat,
        left: left_hex,
        right: right_hex,
      },
      ExprTy {
        sql_type: SqlType::Text,
        nullable,
      },
    )?;
    self.emit_bytea_hex_call(FuncId::Decode, joined, SqlType::Bytea)
  }

  /// Emits an `encode(value, 'hex')` or `decode(value, 'hex')` call.
  fn emit_bytea_hex_call(&mut self, id: FuncId, value: ExprId, result: SqlType) -> Result<ExprId> {
    let nullable = self.ty_of(value).nullable;
    let format = self.make_expr(
      ExprNode::Text("hex"),
      ExprTy {
        sql_type: SqlType::Text,
        nullable: false,
      },
    )?;
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(value);
    self.plan.expr_arg_li.push(format);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall { id, arg_li },
      ExprTy {
        sql_type: result,
        nullable,
      },
    )?;
    self.canonicalize(node, &format!("pg_catalog.{}", id.sql_name()))?;
    Ok(node)
  }

  /// Binds exact `numeric` exponentiation without routing through `float8`.
  ///
  /// A constant base and integer exponent fold to one exact decimal literal.
  /// A non-constant base with a small integer exponent expands to repeated
  /// numeric multiplication, while unsupported non-integer exponents are
  /// rejected instead of silently losing precision.
  pub(in crate::binder::expr) fn bind_numeric_power(
    &mut self,
    base: ExprId,
    exponent: ExprId,
  ) -> Result<ExprId> {
    let Some(exp_value) = self
      .const_decimal(exponent)
      .as_ref()
      .and_then(integral_decimal)
    else {
      return Err(Error::Unsupported(
        "numeric exponentiation requires an integer exponent",
      ));
    };
    let exp_abs = exp_value.unsigned_abs();
    if let Some(base_value) = self.const_decimal(base) {
      if exp_abs > MAX_EXACT_POWER {
        return Err(Error::Unsupported(
          "numeric exponentiation exponent is out of range",
        ));
      }
      let Some(result) = decimal_pow(&base_value, exp_value) else {
        return Err(Error::Unsupported(
          "numeric exponentiation is not defined for these operands",
        ));
      };
      return self.make_numeric_literal(&result.to_string());
    }
    if exp_abs > MAX_EXPANDED_POWER {
      return Err(Error::Unsupported(
        "numeric exponentiation exponent is out of range",
      ));
    }
    // Repeated multiplication expects numeric operands, so an integer or
    // floating base is promoted once instead of reusing its narrow type.
    let base = if self.ty_of(base).sql_type == SqlType::Numeric {
      base
    } else {
      self.cast_expr(base, SqlType::Numeric, CastContext::Implicit)?
    };
    let count = usize::try_from(exp_abs)
      .map_err(|_| Error::Unsupported("numeric exponentiation exponent is out of range"))?;
    if count == 0 {
      // `x ^ 0` is one for a non-null base and still propagates `NULL`.
      let zero = self.make_numeric_literal("0")?;
      let one = self.make_numeric_literal("1")?;
      let zeroed = self.make_numeric_binary(BinaryOp::Mul, base, zero)?;
      return self.make_numeric_binary(BinaryOp::Add, zeroed, one);
    }
    let mut result = base;
    for _ in 1..count {
      result = self.make_numeric_binary(BinaryOp::Mul, result, base)?;
    }
    if exp_value < 0 {
      let one = self.make_numeric_literal("1")?;
      result = self.make_numeric_binary(BinaryOp::Div, one, result)?;
    }
    Ok(result)
  }

  /// Builds one `numeric` binary operation carrying the operand nullability.
  fn make_numeric_binary(&mut self, op: BinaryOp, left: ExprId, right: ExprId) -> Result<ExprId> {
    let nullable = self.ty_of(left).nullable || self.ty_of(right).nullable;
    self.make_expr(
      ExprNode::Binary { op, left, right },
      ExprTy {
        sql_type: SqlType::Numeric,
        nullable,
      },
    )
  }

  /// Builds one non-null `numeric` literal node from canonical decimal text.
  fn make_numeric_literal(&mut self, text: &str) -> Result<ExprId> {
    let slot = self.make_slot(Slot::Literal(BoundValue::Numeric(text.to_owned())))?;
    self.make_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: SqlType::Numeric,
        nullable: false,
      },
    )
  }

  /// Reads a compile-time decimal literal through casts and unary negation.
  fn const_decimal(&self, expr: ExprId) -> Option<SqlDecimal> {
    match self.plan.expr_node_li.get(expr.index())? {
      ExprNode::Int1(value) => decimal_from_text(&value.to_string()),
      ExprNode::Int2(value) => decimal_from_text(&value.to_string()),
      ExprNode::Int4(value) => decimal_from_text(&value.to_string()),
      ExprNode::Int8(value) => decimal_from_text(&value.to_string()),
      ExprNode::Int128(value) => decimal_from_text(&value.get().to_string()),
      ExprNode::Uint1(value) => decimal_from_text(&value.to_string()),
      ExprNode::Uint2(value) => decimal_from_text(&value.to_string()),
      ExprNode::Uint4(value) => decimal_from_text(&value.to_string()),
      ExprNode::Uint8(value) => decimal_from_text(&value.to_string()),
      ExprNode::Uint128(value) => decimal_from_text(&value.get().to_string()),
      ExprNode::Param(slot) => match self.plan.slot_li.get(*slot as usize)? {
        Slot::Literal(BoundValue::Numeric(text)) => text.parse::<SqlDecimal>().ok(),
        _ => None,
      },
      ExprNode::Unary {
        op: UnaryOp::Neg,
        arg,
      } => self.const_decimal(*arg).map(|value| value.neg_val()),
      ExprNode::Cast { arg, to, .. } if *to == SqlType::Numeric || to.is_integer() => {
        let value = self.const_decimal(*arg)?;
        if *to == SqlType::Numeric || integral_decimal(&value).is_some() {
          Some(value)
        } else {
          None
        }
      }
      _ => None,
    }
  }

  /// Emits one JSON builtin call whose result type depends on the operator.
  pub(super) fn emit_json_func(
    &mut self,
    id: FuncId,
    left: ExprId,
    right: ExprId,
    result: SqlType,
    nullable: bool,
  ) -> Result<ExprId> {
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(left);
    self.plan.expr_arg_li.push(right);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall { id, arg_li },
      ExprTy {
        sql_type: result,
        nullable,
      },
    )?;
    self.canonicalize(node, &format!("pg_catalog.{}", id.sql_name()))?;
    Ok(node)
  }

  /// Binds `->` and `->>` for both `json` and `jsonb` operands.
  pub(in crate::binder::expr) fn bind_json_get(
    &mut self,
    op: &str,
    left: ExprId,
    right: ExprId,
    left_ty: SqlType,
  ) -> Result<ExprId> {
    let index = self.ty_of(right).sql_type.is_integer();
    let target = if index { SqlType::Int4 } else { SqlType::Text };
    let right = self.cast_expr(right, target, CastContext::Assignment)?;
    let text = op == "->>";
    let func = match (index, text) {
      (false, false) => FuncId::JsonbGet,
      (false, true) => FuncId::JsonbGetText,
      (true, false) => FuncId::JsonbGetIndex,
      (true, true) => FuncId::JsonbGetIndexText,
    };
    // Missing entries and mismatched containers yield NULL even with non-null inputs.
    self.emit_json_func(
      func,
      left,
      right,
      if text { SqlType::Text } else { left_ty },
      true,
    )
  }

  /// Binds the array containment, overlap and concatenation operators.
  pub(in crate::binder::expr) fn bind_array_binary(
    &mut self,
    op: &str,
    left: ExprId,
    right: ExprId,
    left_ty: SqlType,
    right_ty: SqlType,
  ) -> Result<ExprId> {
    let common = if left_ty.is_array() && right_ty.is_array() {
      common_type(left_ty, right_ty)?
    } else if left_ty.is_array() {
      left_ty
    } else if right_ty.is_array() {
      right_ty
    } else {
      return Err(Error::Unsupported("array operator"));
    };
    let left = self.cast_expr(left, common, CastContext::Implicit)?;
    let right = self.cast_expr(right, common, CastContext::Implicit)?;
    let nullable = self.ty_of(left).nullable || self.ty_of(right).nullable;
    let (func, result) = match op {
      "@>" => (FuncId::ArrayContains, SqlType::Bool),
      "<@" => (FuncId::ArrayContained, SqlType::Bool),
      "&&" => (FuncId::ArrayOverlap, SqlType::Bool),
      _ => (FuncId::ArrayConcat, common),
    };
    let start = self.plan.expr_arg_li.len();
    self.plan.expr_arg_li.push(left);
    self.plan.expr_arg_li.push(right);
    let arg_li = self.plan.range_to(start, self.plan.expr_arg_li.len())?;
    let node = self.make_expr(
      ExprNode::FuncCall { id: func, arg_li },
      ExprTy {
        sql_type: result,
        nullable,
      },
    )?;
    self.canonicalize(node, &format!("pg_catalog.{}", func.sql_name()))?;
    Ok(node)
  }
}

/// Largest exact constant exponentiation folded during binding.
const MAX_EXACT_POWER: u128 = 4096;

/// Largest integer exponent expanded for a non-constant numeric base.
const MAX_EXPANDED_POWER: u128 = 128;

/// Parses decimal text into the shared exact decimal representation.
fn decimal_from_text(text: &str) -> Option<SqlDecimal> {
  text.parse::<SqlDecimal>().ok()
}

/// Returns the integer value when the decimal has no fractional digits.
fn integral_decimal(value: &SqlDecimal) -> Option<i128> {
  if !value.is_finite() {
    return None;
  }
  let truncated = value.to_i128_trunc()?;
  let whole = SqlDecimal::small(truncated, 0);
  value.sub_ref(&whole).is_zero().then_some(truncated)
}

/// Computes an exact decimal power by squaring, with negative exponents
/// expressed as the reciprocal of the positive power.
fn decimal_pow(base: &SqlDecimal, exponent: i128) -> Option<SqlDecimal> {
  let negative = exponent < 0;
  let mut remaining = exponent.unsigned_abs();
  let mut result = SqlDecimal::small(1, 0);
  let mut factor = base.clone();
  while remaining > 0 {
    if remaining & 1 == 1 {
      result = result.mul_ref(&factor);
    }
    remaining >>= 1;
    if remaining > 0 {
      factor = factor.mul_ref(&factor);
    }
  }
  if negative {
    if result.is_zero() {
      return None;
    }
    return SqlDecimal::small(1, 0).div_ref(&result);
  }
  Some(result)
}

/// Whether a type stores a JSON document.
pub(super) fn is_json(ty: SqlType) -> bool {
  matches!(ty, SqlType::Json | SqlType::Jsonb)
}

/// Whether a type belongs to PostgreSQL's character string category.
fn is_text_like(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text
      | SqlType::Varchar
      | SqlType::Char
      | SqlType::Bpchar
      | SqlType::Name
      | SqlType::Cstring
      | SqlType::Citext
      | SqlType::Clob
  )
}

/// Resolves the result type of PostgreSQL calendar arithmetic.
///
/// Only `+` and `-` reach here; unsupported pairs fall through to the numeric
/// coercion path so the usual type error is reported.
pub(in crate::binder::expr) fn temporal_binary_type(
  op: &str,
  left: SqlType,
  right: SqlType,
) -> Option<SqlType> {
  let add = op == "+";
  let sub = op == "-";
  match (left, right) {
    (SqlType::Date, SqlType::Date) if sub => Some(SqlType::Int4),
    (SqlType::Time, SqlType::Time) if sub => Some(SqlType::Interval),
    (SqlType::TimeTz, SqlType::TimeTz) if sub => Some(SqlType::Interval),
    (SqlType::Date, SqlType::Time) if add => Some(SqlType::Timestamp),
    (SqlType::Time, SqlType::Date) if add => Some(SqlType::Timestamp),
    (SqlType::Date, SqlType::TimeTz) if add => Some(SqlType::TimestampTz),
    (SqlType::TimeTz, SqlType::Date) if add => Some(SqlType::TimestampTz),
    (SqlType::Date, SqlType::Timestamp) if sub => Some(SqlType::Interval),
    (SqlType::Timestamp, SqlType::Date) if sub => Some(SqlType::Interval),
    (SqlType::Date, SqlType::TimestampTz) if sub => Some(SqlType::Interval),
    (SqlType::TimestampTz, SqlType::Date) if sub => Some(SqlType::Interval),
    (SqlType::Timestamp, SqlType::TimestampTz) if sub => Some(SqlType::Interval),
    (SqlType::TimestampTz, SqlType::Timestamp) if sub => Some(SqlType::Interval),
    (SqlType::Date, other) if other.is_integer() => Some(SqlType::Date),
    (other, SqlType::Date) if add && other.is_integer() => Some(SqlType::Date),
    (SqlType::Date, SqlType::Interval) => Some(SqlType::Timestamp),
    (SqlType::Interval, SqlType::Date) if add => Some(SqlType::Timestamp),
    (SqlType::Timestamp, SqlType::Timestamp) if sub => Some(SqlType::Interval),
    (SqlType::TimestampTz, SqlType::TimestampTz) if sub => Some(SqlType::Interval),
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
