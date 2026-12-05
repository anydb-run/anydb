//! One slice of the scalar operator kernel.

use core::cmp::Ordering;

use anydb_base::{Datum, SqlDecimal, SqlType};
use anydb_int::{ExtInt, Int128 as Ext128, Uint128 as ExtU128};

use super::{super::EvalCtx, *};
use crate::{
  error::{Error, Result},
  ir::{BinaryOp, UnaryOp},
  text,
};

/// Applies one unary operator.
pub(crate) fn eval_unary<'a>(
  op: UnaryOp,
  value: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  match op {
    UnaryOp::IsNull => return Ok(Datum::Bool(value.is_null())),
    UnaryOp::IsNotNull => return Ok(Datum::Bool(!value.is_null())),
    UnaryOp::IsTrue => return Ok(Datum::Bool(matches!(value, Datum::Bool(true)))),
    UnaryOp::IsFalse => return Ok(Datum::Bool(matches!(value, Datum::Bool(false)))),
    UnaryOp::IsUnknown => return Ok(Datum::Bool(value.is_null())),
    _ => {}
  }
  if value.is_null() {
    return Ok(Datum::Null);
  }
  match op {
    UnaryOp::Not => match value {
      Datum::Bool(flag) => Ok(Datum::Bool(!flag)),
      other => Err(Error::TypeMismatch {
        expected: "bool",
        actual: type_name(other),
      }),
    },
    UnaryOp::Neg => negate(value, ctx),
    UnaryOp::Abs => absolute(value, ctx),
    UnaryOp::BitNot => bit_not(value),
    UnaryOp::IsNull
    | UnaryOp::IsNotNull
    | UnaryOp::IsTrue
    | UnaryOp::IsFalse
    | UnaryOp::IsUnknown => Ok(Datum::Null),
  }
}

/// Arithmetic negation.
///
/// The most negative value of a signed type has no positive counterpart; it
/// saturates to the type maximum under the MariaDB overflow policy and raises
/// `22003` otherwise.
pub(crate) fn negate<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let saturate = ctx.policy().overflow_saturate;
  let datum = match value {
    Datum::Int1(v) => Datum::Int1(neg_or_saturate(v.checked_neg(), saturate, i8::MAX)?),
    Datum::Int2(v) => Datum::Int2(neg_or_saturate(v.checked_neg(), saturate, i16::MAX)?),
    Datum::Int4(v) => Datum::Int4(neg_or_saturate(v.checked_neg(), saturate, i32::MAX)?),
    Datum::Int8(v) => Datum::Int8(neg_or_saturate(v.checked_neg(), saturate, i64::MAX)?),
    Datum::Int128(v) => Datum::Int128(neg_or_saturate(v.checked_neg(), saturate, i128::MAX)?),
    // The negated value cannot fit an unsigned type; saturation clamps it to
    // zero, the minimum of every unsigned width.
    Datum::Uint1(v) => Datum::Uint1(unsigned_neg(v, saturate)?),
    Datum::Uint2(v) => Datum::Uint2(unsigned_neg(v, saturate)?),
    Datum::Uint4(v) => Datum::Uint4(unsigned_neg(v, saturate)?),
    Datum::Uint8(v) => Datum::Uint8(unsigned_neg(v, saturate)?),
    Datum::Uint128(v) => Datum::Uint128(unsigned_neg(v, saturate)?),
    Datum::Float4(v) => Datum::Float4(-v),
    Datum::Float8(v) => Datum::Float8(-v),
    Datum::Numeric(v) => Datum::Numeric(ctx.alloc_numeric(v.neg_val())),
    other => {
      return Err(Error::TypeMismatch {
        expected: "numeric",
        actual: type_name(other),
      });
    }
  };
  Ok(datum)
}

/// Resolves a signed checked negation under the overflow policy.
fn neg_or_saturate<T: Copy>(value: Option<T>, saturate: bool, max: T) -> Result<T> {
  match value {
    Some(value) => Ok(value),
    None if saturate => Ok(max),
    None => Err(out_of_range()),
  }
}

/// Negates one unsigned value, saturating a non-zero input to zero.
fn unsigned_neg<T: Copy + Default + PartialEq>(value: T, saturate: bool) -> Result<T> {
  if value == T::default() || saturate {
    Ok(T::default())
  } else {
    Err(out_of_range())
  }
}

/// Absolute value.
///
/// `abs` of the most negative signed value saturates to the type maximum under
/// the MariaDB overflow policy.
pub(crate) fn absolute<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let saturate = ctx.policy().overflow_saturate;
  let datum = match value {
    Datum::Int1(v) => Datum::Int1(neg_or_saturate(v.checked_abs(), saturate, i8::MAX)?),
    Datum::Int2(v) => Datum::Int2(neg_or_saturate(v.checked_abs(), saturate, i16::MAX)?),
    Datum::Int4(v) => Datum::Int4(neg_or_saturate(v.checked_abs(), saturate, i32::MAX)?),
    Datum::Int8(v) => Datum::Int8(neg_or_saturate(v.checked_abs(), saturate, i64::MAX)?),
    Datum::Int128(v) => Datum::Int128(neg_or_saturate(v.checked_abs(), saturate, i128::MAX)?),
    Datum::Uint1(v) => Datum::Uint1(v),
    Datum::Uint2(v) => Datum::Uint2(v),
    Datum::Uint4(v) => Datum::Uint4(v),
    Datum::Uint8(v) => Datum::Uint8(v),
    Datum::Uint128(v) => Datum::Uint128(v),
    Datum::Float4(v) => Datum::Float4(v.abs()),
    Datum::Float8(v) => Datum::Float8(v.abs()),
    Datum::Numeric(v) => Datum::Numeric(ctx.alloc_numeric(v.abs_val())),
    other => {
      return Err(Error::TypeMismatch {
        expected: "numeric",
        actual: type_name(other),
      });
    }
  };
  Ok(datum)
}

/// Bitwise complement.
pub(crate) fn bit_not<'a>(value: Datum<'a>) -> Result<Datum<'a>> {
  let datum = match value {
    Datum::Int1(v) => Datum::Int1(!v),
    Datum::Int2(v) => Datum::Int2(!v),
    Datum::Int4(v) => Datum::Int4(!v),
    Datum::Int8(v) => Datum::Int8(!v),
    Datum::Int128(v) => Datum::Int128(!v),
    Datum::Uint1(v) => Datum::Uint1(!v),
    Datum::Uint2(v) => Datum::Uint2(!v),
    Datum::Uint4(v) => Datum::Uint4(!v),
    Datum::Uint8(v) => Datum::Uint8(!v),
    Datum::Uint128(v) => Datum::Uint128(!v),
    other => {
      return Err(Error::TypeMismatch {
        expected: "integer",
        actual: type_name(other),
      });
    }
  };
  Ok(datum)
}

/// Applies one binary operator.
pub(crate) fn eval_binary<'a>(
  op: BinaryOp,
  left: Datum<'a>,
  right: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let policy = ctx.policy();
  // Oracle treats `''` exactly like `NULL` for every operator.
  let left = if policy.empty_str_is_null {
    empty_as_null(left)
  } else {
    left
  };
  let right = if policy.empty_str_is_null {
    empty_as_null(right)
  } else {
    right
  };
  if left.is_null() || right.is_null() {
    if op == BinaryOp::Concat && !policy.concat_null_propagates {
      return concat_non_propagating(left, right, ctx);
    }
    return Ok(Datum::Null);
  }
  if op.is_predicate() {
    return predicate(op, left, right, ctx);
  }
  match op {
    BinaryOp::Concat => {
      let mut joined = String::new();
      append_concat(&mut joined, left)?;
      append_concat(&mut joined, right)?;
      Ok(Datum::Text(ctx.alloc_text_owned(joined)))
    }
    BinaryOp::Add
    | BinaryOp::Sub
    | BinaryOp::Mul
    | BinaryOp::Div
    | BinaryOp::Mod
    | BinaryOp::BitAnd
    | BinaryOp::BitOr
    | BinaryOp::BitXor
    | BinaryOp::Shl
    | BinaryOp::Shr => arithmetic(op, left, right, ctx),
    _ => Err(Error::InvalidArgument("unknown operator")),
  }
}

/// Maps an empty text operand to SQL `NULL` under Oracle semantics.
#[inline]
pub(crate) fn empty_as_null(value: Datum<'_>) -> Datum<'_> {
  match value {
    Datum::Text("") => Datum::Null,
    other => other,
  }
}

/// Appends one concatenation operand without copying an existing text value.
fn append_concat(out: &mut String, datum: Datum<'_>) -> Result<()> {
  match datum {
    Datum::Text(part) => text::push_bounded(out, part)
      .map_err(|_| Error::InvalidArgument("concat result is too large")),
    other => {
      let part = text::datum_to_text(other).ok_or(Error::InvalidArgument("concat is null"))?;
      text::push_bounded(out, &part)
        .map_err(|_| Error::InvalidArgument("concat result is too large"))
    }
  }
}

/// Concatenates when `NULL` acts as the empty string (Oracle `||`).
pub(crate) fn concat_non_propagating<'a>(
  left: Datum<'a>,
  right: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  if (left.is_null() || matches!(left, Datum::Text("")))
    && (right.is_null() || matches!(right, Datum::Text("")))
  {
    return Ok(Datum::Null);
  }
  let mut joined = String::new();
  for datum in [left, right] {
    if !datum.is_null() {
      append_concat(&mut joined, datum)?;
    }
  }
  Ok(Datum::Text(ctx.alloc_text_owned(joined)))
}

/// Whether one non-`NULL` numeric datum is exactly zero.
pub(crate) fn is_zero(value: Datum<'_>) -> bool {
  match value {
    Datum::Int1(value) => value == 0,
    Datum::Int2(value) => value == 0,
    Datum::Int4(value) => value == 0,
    Datum::Int8(value) => value == 0,
    Datum::Int128(value) => value == 0,
    Datum::Uint1(value) => value == 0,
    Datum::Uint2(value) => value == 0,
    Datum::Uint4(value) => value == 0,
    Datum::Uint8(value) => value == 0,
    Datum::Uint128(value) => value == 0,
    Datum::Float4(value) => value == 0.0,
    Datum::Float8(value) => value == 0.0,
    Datum::Numeric(value) => value.is_zero(),
    Datum::Null => false,
    _ => false,
  }
}

/// Applies an arithmetic operator.
pub(crate) fn arithmetic<'a>(
  op: BinaryOp,
  left: Datum<'a>,
  right: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  if let Some(value) = temporal_arithmetic(op, left, right)? {
    return Ok(value);
  }
  if is_integer(left) && is_integer(right) {
    return int_binary(op, left, right, ctx);
  }
  if matches!(
    op,
    BinaryOp::BitAnd | BinaryOp::BitOr | BinaryOp::BitXor | BinaryOp::Shl | BinaryOp::Shr
  ) {
    return Err(missing_operator(op, left, right));
  }
  if matches!(left, Datum::Float4(_) | Datum::Float8(_))
    || matches!(right, Datum::Float4(_) | Datum::Float8(_))
  {
    return float_binary(op, left, right, ctx);
  }
  if matches!(left, Datum::Numeric(_)) || matches!(right, Datum::Numeric(_)) {
    return numeric_binary(op, left, right, ctx);
  }
  Err(missing_operator(op, left, right))
}

/// Builds PostgreSQL's missing-operator diagnostic for two operand types.
pub(crate) fn missing_operator(op: BinaryOp, left: Datum<'_>, right: Datum<'_>) -> Error {
  let symbol = match op {
    BinaryOp::Add => "+",
    BinaryOp::Sub => "-",
    BinaryOp::Mul => "*",
    BinaryOp::Div => "/",
    BinaryOp::Mod => "%",
    BinaryOp::BitAnd => "&",
    BinaryOp::BitOr => "|",
    BinaryOp::BitXor => "#",
    BinaryOp::Shl => "<<",
    BinaryOp::Shr => ">>",
    _ => "?",
  };
  Error::MissingOperator {
    left: type_name(left),
    op: symbol,
    right: type_name(right),
  }
}

/// PostgreSQL `greatest`/`least`: `NULL` arguments are ignored and an
/// all-`NULL` input yields `NULL`. On a tie the earlier argument wins.
pub(crate) fn greatest_least<'a>(greatest: bool, arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let mut best = None;
  for value in arg_li.iter().copied().filter(|value| !value.is_null()) {
    best = Some(match best {
      None => value,
      Some(current) => {
        let ordering = compare_datum(current, value)?;
        let replace = if greatest {
          ordering == Ordering::Less
        } else {
          ordering == Ordering::Greater
        };
        if replace { value } else { current }
      }
    });
  }
  Ok(best.unwrap_or(Datum::Null))
}

/// Integer arithmetic through the checked `anydb_int` core.
///
/// When `EvalPolicy::overflow_saturate` is set, `ADD`/`SUB`/`MUL` clamp to the
/// target type bound instead of reporting `22003`.
pub(crate) fn int_binary<'a>(
  op: BinaryOp,
  left: Datum<'a>,
  right: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  if matches!(op, BinaryOp::Shl | BinaryOp::Shr) {
    return int_shift(op, left, right);
  }
  // The operands are known integers here, so a zero divisor really is a
  // division by zero rather than a hidden type error.
  if matches!(op, BinaryOp::Div | BinaryOp::Mod) && ctx.policy().div_by_zero_null && is_zero(right)
  {
    return Ok(Datum::Null);
  }
  let saturate = ctx.policy().overflow_saturate;
  if is_signed(left) && is_signed(right) {
    let target = wider_signed(left, right);
    let left = Ext128::new(signed_value(left).ok_or_else(out_of_range)?);
    let right = Ext128::new(signed_value(right).ok_or_else(out_of_range)?);
    let value = match op {
      BinaryOp::Add => left.try_add(right).map(Ext128::get),
      BinaryOp::Sub => left.try_sub(right).map(Ext128::get),
      BinaryOp::Mul => left.try_mul(right).map(Ext128::get),
      BinaryOp::Div => left.try_div(right).map(Ext128::get),
      BinaryOp::Mod => left.try_rem(right).map(Ext128::get),
      BinaryOp::BitAnd => Ok(left.get() & right.get()),
      BinaryOp::BitOr => Ok(left.get() | right.get()),
      BinaryOp::BitXor => Ok(left.get() ^ right.get()),
      _ => return Err(Error::InvalidArgument("unsupported integer operator")),
    };
    return match value {
      Ok(value) => match signed_datum(target, value) {
        Ok(datum) => Ok(datum),
        Err(_) if saturate && matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul) => {
          signed_datum(target, clamp_signed(target, value))
        }
        Err(err) => Err(err),
      },
      Err(_) if saturate && matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul) => {
        let raw = saturating_i128(op, left.get(), right.get());
        signed_datum(target, clamp_signed(target, raw))
      }
      Err(err) => Err(err.into()),
    };
  }
  if is_unsigned(left) && is_unsigned(right) {
    let target = wider_unsigned(left, right);
    let left = ExtU128::new(unsigned_value(left).ok_or_else(out_of_range)?);
    let right = ExtU128::new(unsigned_value(right).ok_or_else(out_of_range)?);
    let value = match op {
      BinaryOp::Add => left.try_add(right).map(ExtU128::get),
      BinaryOp::Sub => left.try_sub(right).map(ExtU128::get),
      BinaryOp::Mul => left.try_mul(right).map(ExtU128::get),
      BinaryOp::Div => left.try_div(right).map(ExtU128::get),
      BinaryOp::Mod => left.try_rem(right).map(ExtU128::get),
      BinaryOp::BitAnd => Ok(left.get() & right.get()),
      BinaryOp::BitOr => Ok(left.get() | right.get()),
      BinaryOp::BitXor => Ok(left.get() ^ right.get()),
      _ => return Err(Error::InvalidArgument("unsupported integer operator")),
    };
    return match value {
      Ok(value) => match unsigned_datum(target, value) {
        Ok(datum) => Ok(datum),
        Err(_) if saturate && matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul) => {
          unsigned_datum(target, clamp_unsigned(target, value))
        }
        Err(err) => Err(err),
      },
      Err(_) if saturate && matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul) => {
        let raw = saturating_u128(op, left.get(), right.get());
        unsigned_datum(target, clamp_unsigned(target, raw))
      }
      Err(err) => Err(err.into()),
    };
  }
  // Mixed signedness promotes to signed 128-bit, refusing values that exceed
  // the signed range.
  let left = integer_value(left).ok_or_else(out_of_range)?;
  let right = integer_value(right).ok_or_else(out_of_range)?;
  let value = match op {
    BinaryOp::Add => left.checked_add(right),
    BinaryOp::Sub => left.checked_sub(right),
    BinaryOp::Mul => left.checked_mul(right),
    BinaryOp::Div if right == 0 => return Err(Error::DivisionByZero),
    BinaryOp::Div => left.checked_div(right),
    BinaryOp::Mod if right == 0 => return Err(Error::DivisionByZero),
    BinaryOp::Mod => left.checked_rem(right),
    BinaryOp::BitAnd => Some(left & right),
    BinaryOp::BitOr => Some(left | right),
    BinaryOp::BitXor => Some(left ^ right),
    _ => return Err(Error::InvalidArgument("unsupported integer operator")),
  };
  match value {
    Some(value) => signed_datum(SqlType::Int128, value),
    None if saturate && matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul) => {
      signed_datum(SqlType::Int128, saturating_i128(op, left, right))
    }
    None => Err(out_of_range()),
  }
}

/// Saturating `i128` arithmetic used by the MariaDB overflow policy.
pub(crate) fn saturating_i128(op: BinaryOp, left: i128, right: i128) -> i128 {
  match op {
    BinaryOp::Add => left.saturating_add(right),
    BinaryOp::Sub => left.saturating_sub(right),
    BinaryOp::Mul => left.saturating_mul(right),
    _ => left,
  }
}

/// Saturating `u128` arithmetic used by the MariaDB overflow policy.
pub(crate) fn saturating_u128(op: BinaryOp, left: u128, right: u128) -> u128 {
  match op {
    BinaryOp::Add => left.saturating_add(right),
    BinaryOp::Sub => left.saturating_sub(right),
    BinaryOp::Mul => left.saturating_mul(right),
    _ => left,
  }
}

/// Bounds of one signed integer SQL type.
pub(crate) const fn signed_bound(kind: SqlType) -> (i128, i128) {
  match kind {
    SqlType::Int1 => (i8::MIN as i128, i8::MAX as i128),
    SqlType::Int2 => (i16::MIN as i128, i16::MAX as i128),
    SqlType::Int4 => (i32::MIN as i128, i32::MAX as i128),
    SqlType::Int8 => (i64::MIN as i128, i64::MAX as i128),
    _ => (i128::MIN, i128::MAX),
  }
}

/// Clamps a saturated value to the target signed type.
pub(crate) fn clamp_signed(kind: SqlType, value: i128) -> i128 {
  let (min, max) = signed_bound(kind);
  value.clamp(min, max)
}

/// Maximum of one unsigned integer SQL type.
pub(crate) const fn unsigned_bound(kind: SqlType) -> u128 {
  match kind {
    SqlType::Uint1 => u8::MAX as u128,
    SqlType::Uint2 => u16::MAX as u128,
    SqlType::Uint4 => u32::MAX as u128,
    SqlType::Uint8 => u64::MAX as u128,
    _ => u128::MAX,
  }
}

/// Clamps a saturated value to the target unsigned type.
pub(crate) fn clamp_unsigned(kind: SqlType, value: u128) -> u128 {
  value.min(unsigned_bound(kind))
}

/// Width of the wider signed operand.
pub(crate) fn wider_signed(left: Datum<'_>, right: Datum<'_>) -> SqlType {
  let left_width = left.sql_type().and_then(signed_width).unwrap_or(8);
  let right_width = right.sql_type().and_then(signed_width).unwrap_or(8);
  match left_width.max(right_width) {
    8 => SqlType::Int1,
    16 => SqlType::Int2,
    32 => SqlType::Int4,
    64 => SqlType::Int8,
    _ => SqlType::Int128,
  }
}

/// Width of the wider unsigned operand.
pub(crate) fn wider_unsigned(left: Datum<'_>, right: Datum<'_>) -> SqlType {
  let left_width = left.sql_type().and_then(unsigned_width).unwrap_or(8);
  let right_width = right.sql_type().and_then(unsigned_width).unwrap_or(8);
  match left_width.max(right_width) {
    8 => SqlType::Uint1,
    16 => SqlType::Uint2,
    32 => SqlType::Uint4,
    64 => SqlType::Uint8,
    _ => SqlType::Uint128,
  }
}

/// Bit-width-preserving integer shift; the result type is the left operand type.
///
/// PostgreSQL shifts inside the operand width and truncates the result, so
/// `1::int4 << 31` is `-2147483648` rather than an overflow error. A negative
/// count reverses the direction.
pub(crate) fn int_shift<'a>(op: BinaryOp, left: Datum<'a>, right: Datum<'a>) -> Result<Datum<'a>> {
  let mut op = op;
  // An unsigned count may exceed `i128::MAX`; it needs no negation and any
  // count at or above the operand width clears a left shift and saturates an
  // arithmetic right shift, so clamping to `u32::MAX` is safe.
  let shift = if let Some(value) = unsigned_value(right) {
    u32::try_from(value).unwrap_or(u32::MAX)
  } else {
    let mut count = signed_value(right).ok_or(Error::TypeMismatch {
      expected: "integer",
      actual: type_name(right),
    })?;
    if count < 0 {
      count = count.checked_neg().unwrap_or(i128::MAX);
      op = match op {
        BinaryOp::Shl => BinaryOp::Shr,
        BinaryOp::Shr => BinaryOp::Shl,
        _ => return Err(Error::InvalidArgument("unsupported shift")),
      };
    }
    u32::try_from(count).unwrap_or(u32::MAX)
  };
  macro_rules! shift_signed {
    ($value:expr, $variant:ident, $unsigned:ty, $width:expr) => {{
      let value = $value;
      let width = $width as u32;
      if op == BinaryOp::Shl {
        Datum::$variant(if shift >= width {
          0
        } else {
          ((value as $unsigned) << shift) as _
        })
      } else {
        Datum::$variant(if shift >= width {
          if value < 0 { -1 } else { 0 }
        } else {
          value >> shift
        })
      }
    }};
  }
  macro_rules! shift_unsigned {
    ($value:expr, $variant:ident, $width:expr) => {{
      let value = $value;
      let width = $width as u32;
      Datum::$variant(if shift >= width {
        0
      } else if op == BinaryOp::Shl {
        value << shift
      } else {
        value >> shift
      })
    }};
  }
  let datum = match left {
    Datum::Int1(value) => shift_signed!(value, Int1, u8, 8),
    Datum::Int2(value) => shift_signed!(value, Int2, u16, 16),
    Datum::Int4(value) => shift_signed!(value, Int4, u32, 32),
    Datum::Int8(value) => shift_signed!(value, Int8, u64, 64),
    Datum::Int128(value) => shift_signed!(value, Int128, u128, 128),
    Datum::Uint1(value) => shift_unsigned!(value, Uint1, 8),
    Datum::Uint2(value) => shift_unsigned!(value, Uint2, 16),
    Datum::Uint4(value) => shift_unsigned!(value, Uint4, 32),
    Datum::Uint8(value) => shift_unsigned!(value, Uint8, 64),
    Datum::Uint128(value) => shift_unsigned!(value, Uint128, 128),
    other => {
      return Err(Error::TypeMismatch {
        expected: "integer",
        actual: type_name(other),
      });
    }
  };
  Ok(datum)
}

/// Floating-point arithmetic with PostgreSQL overflow and underflow checks.
pub(crate) fn float_binary<'a>(
  op: BinaryOp,
  left: Datum<'a>,
  right: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let result_f32 = matches!(left, Datum::Float4(_)) && matches!(right, Datum::Float4(_));
  let left = numeric_as_f64(left)?;
  let right = numeric_as_f64(right)?;
  // Both operands converted, so a zero divisor is a real division by zero.
  // PostgreSQL has no floating modulo overload, so `%` must keep raising the
  // binder's `42883` instead of being hidden by the NULL-on-zero policy.
  if op == BinaryOp::Div && ctx.policy().div_by_zero_null && right == 0.0 {
    return Ok(Datum::Null);
  }
  let saturate = ctx.policy().overflow_saturate;
  let value = match op {
    BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul => {
      let result = match op {
        BinaryOp::Add => left + right,
        BinaryOp::Sub => left - right,
        _ => left * right,
      };
      if !saturate && result.is_infinite() && left.is_finite() && right.is_finite() {
        return Err(Error::NumericOutOfRange("floating point overflow"));
      }
      if !saturate && op == BinaryOp::Mul && result == 0.0 && left != 0.0 && right != 0.0 {
        return Err(Error::NumericOutOfRange("floating point underflow"));
      }
      result
    }
    BinaryOp::Div => {
      if right == 0.0 && !left.is_nan() {
        return Err(Error::DivisionByZero);
      }
      let result = left / right;
      if !saturate {
        if result.is_infinite() && left.is_finite() && right.is_finite() {
          return Err(Error::NumericOutOfRange("floating point overflow"));
        }
        if result == 0.0 && left != 0.0 && right.is_finite() && right != 0.0 {
          return Err(Error::NumericOutOfRange("floating point underflow"));
        }
      }
      result
    }
    _ => {
      // PostgreSQL has no modulo overload for floating point operands, so the
      // binder's 42883 `MissingOperator` is the exact error to raise.
      let name = if result_f32 {
        "real"
      } else {
        "double precision"
      };
      return Err(Error::MissingOperator {
        left: name,
        op: "%",
        right: name,
      });
    }
  };
  if result_f32 {
    let narrowed = value as f32;
    if !saturate {
      if narrowed.is_infinite() && value.is_finite() {
        return Err(Error::NumericOutOfRange("floating point overflow"));
      }
      if narrowed == 0.0 && value != 0.0 {
        return Err(Error::NumericOutOfRange("floating point underflow"));
      }
    }
    Ok(Datum::Float4(narrowed))
  } else {
    Ok(Datum::Float8(value))
  }
}

/// Arbitrary-precision `numeric` arithmetic.
pub(crate) fn numeric_binary<'a>(
  op: BinaryOp,
  left: Datum<'a>,
  right: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let left = to_numeric(left)?;
  let right = to_numeric(right)?;
  // Both operands converted, so a zero divisor is a real division by zero.
  if matches!(op, BinaryOp::Div | BinaryOp::Mod) && ctx.policy().div_by_zero_null && right.is_zero()
  {
    return Ok(Datum::Null);
  }
  let value = numeric_apply(op, left, right)?;
  Ok(Datum::Numeric(ctx.alloc_numeric(value)))
}

/// Applies `numeric` arithmetic with PostgreSQL special-value rules.
pub(crate) fn numeric_apply(
  op: BinaryOp,
  left: SqlDecimal,
  right: SqlDecimal,
) -> Result<SqlDecimal> {
  if left.is_nan() || right.is_nan() {
    return Ok(SqlDecimal::NaN);
  }
  if !left.is_finite() || !right.is_finite() {
    return numeric_special(op, &left, &right);
  }
  match op {
    BinaryOp::Add => Ok(left.add_ref(&right)),
    BinaryOp::Sub => Ok(left.sub_ref(&right)),
    BinaryOp::Mul => Ok(left.mul_ref(&right)),
    BinaryOp::Div => left.div_ref(&right).ok_or(Error::DivisionByZero),
    BinaryOp::Mod => left.rem_ref(&right).ok_or(Error::DivisionByZero),
    _ => Err(Error::InvalidArgument("unsupported numeric operator")),
  }
}

/// Infinity of the requested sign.
pub(crate) fn infinity(negative: bool) -> SqlDecimal {
  if negative {
    SqlDecimal::NegInfinity
  } else {
    SqlDecimal::Infinity
  }
}

/// Sign of one infinite operand, or `None` for a finite value.
pub(crate) fn infinity_sign(value: &SqlDecimal) -> Option<bool> {
  match value {
    SqlDecimal::Infinity => Some(false),
    SqlDecimal::NegInfinity => Some(true),
    _ => None,
  }
}

/// Applies an operator when at least one `numeric` operand is infinite.
pub(crate) fn numeric_special(
  op: BinaryOp,
  left: &SqlDecimal,
  right: &SqlDecimal,
) -> Result<SqlDecimal> {
  let left_inf = infinity_sign(left);
  let right_inf = infinity_sign(right);
  match op {
    BinaryOp::Add => match (left_inf, right_inf) {
      (Some(left), Some(right)) if left != right => Ok(SqlDecimal::NaN),
      (Some(left), _) => Ok(infinity(left)),
      (_, Some(right)) => Ok(infinity(right)),
      _ => Err(Error::InvalidArgument("numeric special add")),
    },
    BinaryOp::Sub => match (left_inf, right_inf) {
      (Some(left), Some(right)) if left == right => Ok(SqlDecimal::NaN),
      (Some(left), _) => Ok(infinity(left)),
      // `finite - Infinity` flips the right sign.
      (_, Some(right)) => Ok(infinity(!right)),
      _ => Err(Error::InvalidArgument("numeric special sub")),
    },
    BinaryOp::Mul => {
      if left.is_zero() || right.is_zero() {
        return Ok(SqlDecimal::NaN);
      }
      Ok(infinity(left.is_negative() ^ right.is_negative()))
    }
    BinaryOp::Div => {
      if right.is_zero() {
        return Err(Error::DivisionByZero);
      }
      if right_inf.is_some() {
        return if left_inf.is_some() {
          Ok(SqlDecimal::NaN)
        } else {
          Ok(SqlDecimal::from(0_i32))
        };
      }
      Ok(infinity(left.is_negative() ^ right.is_negative()))
    }
    BinaryOp::Mod => {
      if right.is_zero() {
        return Err(Error::DivisionByZero);
      }
      if left_inf.is_some() {
        Ok(SqlDecimal::NaN)
      } else {
        Ok(left.clone())
      }
    }
    _ => Err(Error::InvalidArgument("unsupported numeric operator")),
  }
}
