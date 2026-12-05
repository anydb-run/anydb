//! Unary, binary, comparison and cast semantics.
//!
//! Integer arithmetic is delegated to [`anydb_int::ExtInt`] through the
//! 128-bit checked wrappers; the result is then narrowed to the wider operand
//! type so overflow keeps PostgreSQL's `22003` behaviour.

use core::{
  cmp::Ordering,
  str::{FromStr, from_utf8},
};
use std::{
  borrow::Cow,
  net::{Ipv4Addr, Ipv6Addr},
};

use anydb_base::{
  Datum, JsonbDoc, JsonbRef, PgArrayBuilder, PgInterval, PgNumeric, SqlType, parse_array_text,
};
use anydb_fts_core::{TsConfig, parse_or_tokenize_vector, to_tsquery};
use anydb_int::{ExtInt, ExtIntError, Int128 as Ext128, Uint128 as ExtU128};
use ipnet::IpNet;
use jiff::{
  Span, Timestamp,
  civil::{Date as CivilDate, DateTime as CivilDateTime, Time as CivilTime},
  tz::TimeZone,
};
use uuid::Uuid;
use zmij::Buffer;

use super::{CompiledRegex, EvalCtx};
use crate::{
  cast::{CastContext, cast_kind},
  error::{Error, Result},
  ir::{BinaryOp, UnaryOp},
  text,
};

/// Microseconds in one day.
const MICROS_PER_DAY: i64 = 86_400_000_000;

/// SQL type name of a datum, for diagnostics.
pub(crate) fn type_name(datum: Datum<'_>) -> &'static str {
  datum.sql_type().map_or("null", SqlType::name)
}

/// Whether a datum is a signed integer.
const fn is_signed(datum: Datum<'_>) -> bool {
  matches!(
    datum,
    Datum::Int1(_) | Datum::Int2(_) | Datum::Int4(_) | Datum::Int8(_) | Datum::Int128(_)
  )
}

/// Whether a datum is an unsigned integer.
const fn is_unsigned(datum: Datum<'_>) -> bool {
  matches!(
    datum,
    Datum::Uint1(_) | Datum::Uint2(_) | Datum::Uint4(_) | Datum::Uint8(_) | Datum::Uint128(_)
  )
}

/// Whether a datum is an integer of either signedness.
const fn is_integer(datum: Datum<'_>) -> bool {
  is_signed(datum) || is_unsigned(datum)
}

/// Whether a datum participates in numeric comparison.
const fn is_numeric(datum: Datum<'_>) -> bool {
  is_integer(datum)
    || matches!(
      datum,
      Datum::Float4(_) | Datum::Float8(_) | Datum::Numeric(_)
    )
}

/// Signed integer value of any signed datum.
fn signed_value(datum: Datum<'_>) -> Option<i128> {
  match datum {
    Datum::Int1(value) => Some(value as i128),
    Datum::Int2(value) => Some(value as i128),
    Datum::Int4(value) => Some(value as i128),
    Datum::Int8(value) => Some(value as i128),
    Datum::Int128(value) => Some(value),
    _ => None,
  }
}

/// Unsigned integer value of any unsigned datum.
fn unsigned_value(datum: Datum<'_>) -> Option<u128> {
  match datum {
    Datum::Uint1(value) => Some(value as u128),
    Datum::Uint2(value) => Some(value as u128),
    Datum::Uint4(value) => Some(value as u128),
    Datum::Uint8(value) => Some(value as u128),
    Datum::Uint128(value) => Some(value),
    _ => None,
  }
}

/// Integer value of either signedness.
fn integer_value(datum: Datum<'_>) -> Option<i128> {
  signed_value(datum).or_else(|| unsigned_value(datum).and_then(|value| i128::try_from(value).ok()))
}

/// Narrows an `i128` to a signed SQL type.
fn signed_datum(kind: SqlType, value: i128) -> Result<Datum<'static>> {
  let datum = match kind {
    SqlType::Int1 => Datum::Int1(i8::try_from(value).map_err(|_| out_of_range())?),
    SqlType::Int2 => Datum::Int2(i16::try_from(value).map_err(|_| out_of_range())?),
    SqlType::Int4 => Datum::Int4(i32::try_from(value).map_err(|_| out_of_range())?),
    SqlType::Int8 => Datum::Int8(i64::try_from(value).map_err(|_| out_of_range())?),
    SqlType::Int128 => Datum::Int128(value),
    _ => {
      return Err(Error::InvalidCast {
        from: SqlType::Int128.name(),
        to: kind.name(),
      });
    }
  };
  Ok(datum)
}

/// Narrows a `u128` to an unsigned SQL type.
fn unsigned_datum(kind: SqlType, value: u128) -> Result<Datum<'static>> {
  let datum = match kind {
    SqlType::Uint1 => Datum::Uint1(u8::try_from(value).map_err(|_| out_of_range())?),
    SqlType::Uint2 => Datum::Uint2(u16::try_from(value).map_err(|_| out_of_range())?),
    SqlType::Uint4 => Datum::Uint4(u32::try_from(value).map_err(|_| out_of_range())?),
    SqlType::Uint8 => Datum::Uint8(u64::try_from(value).map_err(|_| out_of_range())?),
    SqlType::Uint128 => Datum::Uint128(value),
    _ => {
      return Err(Error::InvalidCast {
        from: SqlType::Uint128.name(),
        to: kind.name(),
      });
    }
  };
  Ok(datum)
}

/// Width in bits of a signed SQL type.
const fn signed_width(kind: SqlType) -> Option<u32> {
  match kind {
    SqlType::Int1 => Some(8),
    SqlType::Int2 => Some(16),
    SqlType::Int4 => Some(32),
    SqlType::Int8 => Some(64),
    SqlType::Int128 => Some(128),
    _ => None,
  }
}

/// Width in bits of an unsigned SQL type.
const fn unsigned_width(kind: SqlType) -> Option<u32> {
  match kind {
    SqlType::Uint1 => Some(8),
    SqlType::Uint2 => Some(16),
    SqlType::Uint4 => Some(32),
    SqlType::Uint8 => Some(64),
    SqlType::Uint128 => Some(128),
    _ => None,
  }
}

/// `22003` for an arithmetic overflow.
fn out_of_range() -> Error {
  Error::NumericOutOfRange("arithmetic")
}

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
fn negate<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let datum = match value {
    Datum::Int1(v) => Datum::Int1(v.checked_neg().ok_or_else(out_of_range)?),
    Datum::Int2(v) => Datum::Int2(v.checked_neg().ok_or_else(out_of_range)?),
    Datum::Int4(v) => Datum::Int4(v.checked_neg().ok_or_else(out_of_range)?),
    Datum::Int8(v) => Datum::Int8(v.checked_neg().ok_or_else(out_of_range)?),
    Datum::Int128(v) => Datum::Int128(v.checked_neg().ok_or_else(out_of_range)?),
    Datum::Uint1(v) => Datum::Uint1(if v == 0 {
      0
    } else {
      return Err(out_of_range());
    }),
    Datum::Uint2(v) => Datum::Uint2(if v == 0 {
      0
    } else {
      return Err(out_of_range());
    }),
    Datum::Uint4(v) => Datum::Uint4(if v == 0 {
      0
    } else {
      return Err(out_of_range());
    }),
    Datum::Uint8(v) => Datum::Uint8(if v == 0 {
      0
    } else {
      return Err(out_of_range());
    }),
    Datum::Uint128(v) => Datum::Uint128(if v == 0 {
      0
    } else {
      return Err(out_of_range());
    }),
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

/// Absolute value.
fn absolute<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let datum = match value {
    Datum::Int1(v) => Datum::Int1(v.checked_abs().ok_or_else(out_of_range)?),
    Datum::Int2(v) => Datum::Int2(v.checked_abs().ok_or_else(out_of_range)?),
    Datum::Int4(v) => Datum::Int4(v.checked_abs().ok_or_else(out_of_range)?),
    Datum::Int8(v) => Datum::Int8(v.checked_abs().ok_or_else(out_of_range)?),
    Datum::Int128(v) => Datum::Int128(v.checked_abs().ok_or_else(out_of_range)?),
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
fn bit_not<'a>(value: Datum<'a>) -> Result<Datum<'a>> {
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
      let left_text = text::datum_to_text(left).ok_or(Error::InvalidArgument("concat"))?;
      let right_text = text::datum_to_text(right).ok_or(Error::InvalidArgument("concat"))?;
      let mut joined = String::with_capacity(left_text.len() + right_text.len());
      joined.push_str(&left_text);
      joined.push_str(&right_text);
      Ok(Datum::Text(ctx.alloc_text(&joined)))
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
fn empty_as_null(value: Datum<'_>) -> Datum<'_> {
  match value {
    Datum::Text("") => Datum::Null,
    other => other,
  }
}

/// Concatenates when `NULL` acts as the empty string (Oracle `||`).
fn concat_non_propagating<'a>(
  left: Datum<'a>,
  right: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let left_text = if left.is_null() {
    String::new()
  } else {
    text::datum_to_text(left).ok_or(Error::InvalidArgument("concat"))?
  };
  let right_text = if right.is_null() {
    String::new()
  } else {
    text::datum_to_text(right).ok_or(Error::InvalidArgument("concat"))?
  };
  if left_text.is_empty() && right_text.is_empty() {
    return Ok(Datum::Null);
  }
  let mut joined = String::with_capacity(left_text.len() + right_text.len());
  joined.push_str(&left_text);
  joined.push_str(&right_text);
  Ok(Datum::Text(ctx.alloc_text(&joined)))
}

/// Whether one non-`NULL` numeric datum is exactly zero.
fn is_zero(value: Datum<'_>) -> bool {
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

/// Evaluates a predicate operator.
fn predicate<'a>(
  op: BinaryOp,
  left: Datum<'a>,
  right: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  match op {
    BinaryOp::Like | BinaryOp::LikeInsensitive => {
      let (Datum::Text(text_value), Datum::Text(pattern)) = (left, right) else {
        return Err(Error::TypeMismatch {
          expected: "text",
          actual: type_name(left),
        });
      };
      let matched = if matches!(op, BinaryOp::Like) {
        text::like_match(text_value, pattern)
      } else {
        text::like_match_insensitive(text_value, pattern)
      };
      Ok(Datum::Bool(matched))
    }
    BinaryOp::SimilarTo => {
      let (Datum::Text(text_value), Datum::Text(pattern)) = (left, right) else {
        return Err(Error::TypeMismatch {
          expected: "text",
          actual: type_name(left),
        });
      };
      let regex = text::similar_to_regex(pattern);
      let matched = ctx.with_compiled_regex(&regex, "", |compiled| match compiled {
        CompiledRegex::Fast(regex) => Ok(regex.is_match(text_value)),
        CompiledRegex::Fancy(regex) => Ok(regex.is_match(text_value)?),
      })?;
      Ok(Datum::Bool(matched))
    }
    BinaryOp::RegexMatch | BinaryOp::RegexMatchInsensitive => {
      let (Datum::Text(text_value), Datum::Text(pattern)) = (left, right) else {
        return Err(Error::TypeMismatch {
          expected: "text",
          actual: type_name(left),
        });
      };
      let flag = if matches!(op, BinaryOp::RegexMatchInsensitive) {
        "i"
      } else {
        ""
      };
      let matched = ctx.with_compiled_regex(pattern, flag, |compiled| match compiled {
        CompiledRegex::Fast(regex) => Ok(regex.is_match(text_value)),
        CompiledRegex::Fancy(regex) => Ok(regex.is_match(text_value)?),
      })?;
      Ok(Datum::Bool(matched))
    }
    BinaryOp::Eq | BinaryOp::Ne | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge => {
      let ordering = compare_datum(left, right)?;
      let result = match op {
        BinaryOp::Eq => ordering == Ordering::Equal,
        BinaryOp::Ne => ordering != Ordering::Equal,
        BinaryOp::Lt => ordering == Ordering::Less,
        BinaryOp::Le => ordering != Ordering::Greater,
        BinaryOp::Gt => ordering == Ordering::Greater,
        BinaryOp::Ge => ordering != Ordering::Less,
        _ => return Err(Error::InvalidArgument("unknown predicate")),
      };
      Ok(Datum::Bool(result))
    }
    _ => Err(Error::InvalidArgument("unknown predicate")),
  }
}

/// Whether two values compare equal, treating two `NULL`s as equal.
pub(crate) fn value_equal<'a>(
  left: Datum<'a>,
  right: Datum<'a>,
  _ctx: &'a EvalCtx<'a>,
) -> Result<bool> {
  match (left, right) {
    (Datum::Null, Datum::Null) => Ok(true),
    (Datum::Null, _) | (_, Datum::Null) => Ok(false),
    _ => Ok(compare_datum(left, right)? == Ordering::Equal),
  }
}

/// Compares two non-null values.
fn compare_datum(left: Datum<'_>, right: Datum<'_>) -> Result<Ordering> {
  if is_numeric(left) && is_numeric(right) {
    return compare_numeric(left, right);
  }
  let ordering = match (left, right) {
    (Datum::Bool(a), Datum::Bool(b)) => a.cmp(&b),
    (Datum::Oid(a), Datum::Oid(b)) => a.cmp(&b),
    (Datum::Oid(a), other) if is_integer(other) => {
      let b = integer_value(other).unwrap_or(i128::MAX);
      i128::from(a).cmp(&b)
    }
    (other, Datum::Oid(b)) if is_integer(other) => {
      let a = integer_value(other).unwrap_or(i128::MIN);
      a.cmp(&i128::from(b))
    }
    (Datum::Text(a), Datum::Text(b)) => a.cmp(b),
    (Datum::Bytea(a), Datum::Bytea(b)) => a.cmp(b),
    (Datum::Uuid(a), Datum::Uuid(b)) => a.cmp(&b),
    (Datum::Timestamp(a), Datum::Timestamp(b)) => a.cmp(&b),
    (Datum::Date(a), Datum::Date(b)) => a.cmp(&b),
    (Datum::Time(a), Datum::Time(b)) => a.cmp(&b),
    (Datum::Date(days), Datum::Timestamp(b)) => date_to_timestamp(days)?.cmp(&b),
    (Datum::Timestamp(a), Datum::Date(days)) => a.cmp(&date_to_timestamp(days)?),
    (Datum::Inet(a), Datum::Inet(b)) => a.cmp(&b),
    (Datum::Numeric(a), Datum::Numeric(b)) => a.cmp(b),
    (Datum::Array(a), Datum::Array(b)) => a.cmp(&b),
    (Datum::Jsonb(a), Datum::Jsonb(b)) => compare_jsonb(a, b)?,
    _ => {
      return Err(Error::TypeMismatch {
        expected: type_name(left),
        actual: type_name(right),
      });
    }
  };
  Ok(ordering)
}

/// Compares two numeric values, including special floats and `numeric`.
fn compare_numeric(left: Datum<'_>, right: Datum<'_>) -> Result<Ordering> {
  let left_special = special_float(left);
  let right_special = special_float(right);
  if left_special
    || right_special
    || matches!(left, Datum::Float4(_) | Datum::Float8(_))
    || matches!(right, Datum::Float4(_) | Datum::Float8(_))
  {
    let left = numeric_as_f64(left)?;
    let right = numeric_as_f64(right)?;
    return Ok(float_ordering(left, right));
  }
  let left = to_numeric(left)?;
  let right = to_numeric(right)?;
  Ok(left.cmp(&right))
}

/// Whether a float carries `NaN` or an infinity.
fn special_float(datum: Datum<'_>) -> bool {
  match datum {
    Datum::Float4(value) => !value.is_finite(),
    Datum::Float8(value) => !value.is_finite(),
    Datum::Numeric(value) => !value.is_finite(),
    _ => false,
  }
}

/// Orders floats with PostgreSQL semantics: `NaN` sorts above everything.
fn float_ordering(left: f64, right: f64) -> Ordering {
  match (left.is_nan(), right.is_nan()) {
    (true, true) => Ordering::Equal,
    (true, false) => Ordering::Greater,
    (false, true) => Ordering::Less,
    (false, false) => left.partial_cmp(&right).unwrap_or(Ordering::Equal),
  }
}

/// Converts a numeric datum to `f64`.
fn numeric_as_f64(datum: Datum<'_>) -> Result<f64> {
  let value = match datum {
    Datum::Float4(value) => f64::from(value),
    Datum::Float8(value) => value,
    Datum::Numeric(num) => num
      .to_f64_lossy()
      .ok_or_else(|| Error::NumericOutOfRange("float conversion"))?,
    other => {
      let integer = integer_value(other).ok_or(Error::TypeMismatch {
        expected: "numeric",
        actual: type_name(other),
      })?;
      integer as f64
    }
  };
  Ok(value)
}

/// Applies an arithmetic operator.
fn arithmetic<'a>(
  op: BinaryOp,
  left: Datum<'a>,
  right: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  if matches!(op, BinaryOp::Div | BinaryOp::Mod) && ctx.policy().div_by_zero_null && is_zero(right)
  {
    return Ok(Datum::Null);
  }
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
  if matches!(left, Datum::Numeric(_)) || matches!(right, Datum::Numeric(_)) {
    return numeric_binary(op, left, right, ctx);
  }
  if matches!(left, Datum::Float4(_) | Datum::Float8(_))
    || matches!(right, Datum::Float4(_) | Datum::Float8(_))
  {
    return float_binary(op, left, right, ctx);
  }
  Err(missing_operator(op, left, right))
}

/// Builds PostgreSQL's missing-operator diagnostic for two operand types.
fn missing_operator(op: BinaryOp, left: Datum<'_>, right: Datum<'_>) -> Error {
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

/// PostgreSQL calendar arithmetic.
///
/// Returns `None` when the operand pair is not a temporal overload, letting
/// the numeric path report the usual type error.
fn temporal_arithmetic(
  op: BinaryOp,
  left: Datum<'_>,
  right: Datum<'_>,
) -> Result<Option<Datum<'static>>> {
  let add = op == BinaryOp::Add;
  let sub = op == BinaryOp::Sub;
  let sign = if add { 1_i128 } else { -1_i128 };
  let value = match (left, right) {
    (Datum::Date(left), Datum::Date(right)) if sub => {
      let days = left
        .checked_sub(right)
        .ok_or_else(|| Error::NumericOutOfRange("date"))?;
      Datum::Int4(days)
    }
    (Datum::Time(left), Datum::Time(right)) if sub => Datum::Interval(PgInterval {
      month: 0,
      day: 0,
      micro: left
        .checked_sub(right)
        .ok_or_else(|| Error::NumericOutOfRange("time"))?,
    }),
    (Datum::Date(days), other) if (add || sub) && is_integer(other) => {
      let delta = integer_value(other).ok_or_else(|| Error::NumericOutOfRange("date"))?;
      Datum::Date(narrow_days(i128::from(days) + sign * delta)?)
    }
    (other, Datum::Date(days)) if add && is_integer(other) => {
      let delta = integer_value(other).ok_or_else(|| Error::NumericOutOfRange("date"))?;
      Datum::Date(narrow_days(i128::from(days) + delta)?)
    }
    (Datum::Timestamp(left), Datum::Timestamp(right)) if sub => {
      let micro = left
        .as_microsecond()
        .checked_sub(right.as_microsecond())
        .ok_or_else(|| Error::NumericOutOfRange("interval"))?;
      let day = i32::try_from(micro.div_euclid(MICROS_PER_DAY))
        .map_err(|_| Error::NumericOutOfRange("interval"))?;
      Datum::Interval(PgInterval {
        month: 0,
        day,
        micro: micro.rem_euclid(MICROS_PER_DAY),
      })
    }
    (Datum::Timestamp(left), Datum::Date(right)) if sub => {
      let right = date_to_timestamp(right)?;
      interval_diff(&left, &right)?
    }
    (Datum::Date(left), Datum::Timestamp(right)) if sub => {
      let left = date_to_timestamp(left)?;
      interval_diff(&left, &right)?
    }
    (Datum::Date(days), Datum::Interval(interval)) if add || sub => {
      Datum::Timestamp(interval_shift(date_to_timestamp(days)?, &interval, sign)?)
    }
    (Datum::Interval(interval), Datum::Date(days)) if add => {
      Datum::Timestamp(interval_shift(date_to_timestamp(days)?, &interval, 1)?)
    }
    (Datum::Timestamp(stamp), Datum::Interval(interval)) if add || sub => {
      Datum::Timestamp(interval_shift(stamp, &interval, sign)?)
    }
    (Datum::Interval(interval), Datum::Timestamp(stamp)) if add => {
      Datum::Timestamp(interval_shift(stamp, &interval, 1)?)
    }
    (Datum::Time(micros), Datum::Interval(interval)) if add || sub => {
      Datum::Time(time_shift(micros, &interval, sign)?)
    }
    (Datum::Interval(interval), Datum::Time(micros)) if add => {
      Datum::Time(time_shift(micros, &interval, 1)?)
    }
    (Datum::Interval(left), Datum::Interval(right)) if add || sub => {
      Datum::Interval(interval_combine(&left, &right, sign)?)
    }
    _ => return Ok(None),
  };
  Ok(Some(value))
}

/// Shifts a `time` value by an interval, wrapping inside one day.
fn time_shift(micros: i64, interval: &PgInterval, sign: i128) -> Result<i64> {
  let delta = i128::from(interval.micro) + i128::from(interval.day) * i128::from(MICROS_PER_DAY);
  let total = i128::from(micros) + sign * delta;
  i64::try_from(total.rem_euclid(i128::from(MICROS_PER_DAY)))
    .map_err(|_| Error::NumericOutOfRange("time"))
}

/// Narrows a day count to `i32`.
fn narrow_days(value: i128) -> Result<i32> {
  i32::try_from(value).map_err(|_| Error::NumericOutOfRange("date"))
}

/// Difference between two timestamps as a day/microsecond interval.
fn interval_diff(left: &Timestamp, right: &Timestamp) -> Result<Datum<'static>> {
  let micro = left
    .as_microsecond()
    .checked_sub(right.as_microsecond())
    .ok_or_else(|| Error::NumericOutOfRange("interval"))?;
  let day = i32::try_from(micro.div_euclid(MICROS_PER_DAY))
    .map_err(|_| Error::NumericOutOfRange("interval"))?;
  Ok(Datum::Interval(PgInterval {
    month: 0,
    day,
    micro: micro.rem_euclid(MICROS_PER_DAY),
  }))
}

/// Adds two intervals and normalizes the time part to one day range, matching
/// PostgreSQL's `interval_justify_hours`.
fn interval_combine(left: &PgInterval, right: &PgInterval, sign: i128) -> Result<PgInterval> {
  let micro = left
    .micro
    .checked_add(scaled_i64(right.micro, sign)?)
    .ok_or_else(|| Error::NumericOutOfRange("interval"))?;
  let carry = i32::try_from(micro.div_euclid(MICROS_PER_DAY))
    .map_err(|_| Error::NumericOutOfRange("interval"))?;
  let day = left
    .day
    .checked_add(scaled_i32(right.day, sign)?)
    .and_then(|value| value.checked_add(carry))
    .ok_or_else(|| Error::NumericOutOfRange("interval"))?;
  Ok(PgInterval {
    month: left
      .month
      .checked_add(scaled_i32(right.month, sign)?)
      .ok_or_else(|| Error::NumericOutOfRange("interval"))?,
    day,
    micro: micro.rem_euclid(MICROS_PER_DAY),
  })
}

/// Multiplies an interval component by the operation sign and narrows to `i32`.
fn scaled_i32(value: i32, sign: i128) -> Result<i32> {
  i32::try_from(sign * i128::from(value)).map_err(|_| Error::NumericOutOfRange("interval"))
}

/// Multiplies an interval component by the operation sign and narrows to `i64`.
fn scaled_i64(value: i64, sign: i128) -> Result<i64> {
  i64::try_from(sign * i128::from(value)).map_err(|_| Error::NumericOutOfRange("interval"))
}

/// Adds or subtracts a calendar interval in UTC.
fn interval_shift(stamp: Timestamp, interval: &PgInterval, sign: i128) -> Result<Timestamp> {
  let span = Span::new()
    .months(i64::from(scaled_i32(interval.month, sign)?))
    .days(i64::from(scaled_i32(interval.day, sign)?))
    .microseconds(scaled_i64(interval.micro, sign)?);
  Ok(
    stamp
      .to_zoned_datetime(TimeZone::UTC)
      .checked_add(span)?
      .timestamp(),
  )
}

/// PostgreSQL `greatest`/`least`: `NULL` arguments are ignored.
pub(crate) fn greatest_least<'a>(greatest: bool, arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let mut best: Option<Datum<'a>> = None;
  for &value in arg_li {
    if value.is_null() {
      continue;
    }
    best = Some(match best {
      None => value,
      Some(current) => {
        let ordering = compare_datum(current, value)?;
        let keep = if greatest {
          ordering != Ordering::Less
        } else {
          ordering != Ordering::Greater
        };
        if keep { current } else { value }
      }
    });
  }
  Ok(best.unwrap_or(Datum::Null))
}

/// Integer arithmetic through the checked `anydb_int` core.
///
/// When `EvalPolicy::overflow_saturate` is set, `ADD`/`SUB`/`MUL` clamp to the
/// target type bound instead of reporting `22003`.
fn int_binary<'a>(
  op: BinaryOp,
  left: Datum<'a>,
  right: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  if matches!(op, BinaryOp::Shl | BinaryOp::Shr) {
    return int_shift(op, left, right);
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
fn saturating_i128(op: BinaryOp, left: i128, right: i128) -> i128 {
  match op {
    BinaryOp::Add => left.saturating_add(right),
    BinaryOp::Sub => left.saturating_sub(right),
    BinaryOp::Mul => left.saturating_mul(right),
    _ => left,
  }
}

/// Saturating `u128` arithmetic used by the MariaDB overflow policy.
fn saturating_u128(op: BinaryOp, left: u128, right: u128) -> u128 {
  match op {
    BinaryOp::Add => left.saturating_add(right),
    BinaryOp::Sub => left.saturating_sub(right),
    BinaryOp::Mul => left.saturating_mul(right),
    _ => left,
  }
}

/// Bounds of one signed integer SQL type.
const fn signed_bound(kind: SqlType) -> (i128, i128) {
  match kind {
    SqlType::Int1 => (i8::MIN as i128, i8::MAX as i128),
    SqlType::Int2 => (i16::MIN as i128, i16::MAX as i128),
    SqlType::Int4 => (i32::MIN as i128, i32::MAX as i128),
    SqlType::Int8 => (i64::MIN as i128, i64::MAX as i128),
    _ => (i128::MIN, i128::MAX),
  }
}

/// Clamps a saturated value to the target signed type.
fn clamp_signed(kind: SqlType, value: i128) -> i128 {
  let (min, max) = signed_bound(kind);
  value.clamp(min, max)
}

/// Maximum of one unsigned integer SQL type.
const fn unsigned_bound(kind: SqlType) -> u128 {
  match kind {
    SqlType::Uint1 => u8::MAX as u128,
    SqlType::Uint2 => u16::MAX as u128,
    SqlType::Uint4 => u32::MAX as u128,
    SqlType::Uint8 => u64::MAX as u128,
    _ => u128::MAX,
  }
}

/// Clamps a saturated value to the target unsigned type.
fn clamp_unsigned(kind: SqlType, value: u128) -> u128 {
  value.min(unsigned_bound(kind))
}

/// Width of the wider signed operand.
fn wider_signed(left: Datum<'_>, right: Datum<'_>) -> SqlType {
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
fn wider_unsigned(left: Datum<'_>, right: Datum<'_>) -> SqlType {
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

/// Checked integer shift; the result type is the left operand type.
fn int_shift<'a>(op: BinaryOp, left: Datum<'a>, right: Datum<'a>) -> Result<Datum<'a>> {
  let shift = integer_value(right).ok_or(Error::TypeMismatch {
    expected: "integer",
    actual: type_name(right),
  })?;
  // A shift count outside `u32` (or past the operand width) shifts every set
  // bit out of the value, which PostgreSQL renders as zero rather than an
  // overflow error.
  let shift = u32::try_from(shift).ok();
  if is_signed(left) {
    let target = left.sql_type().ok_or_else(out_of_range)?;
    let width = signed_width(target).unwrap_or(128);
    let Some(shift) = shift.filter(|shift| *shift < width) else {
      return signed_datum(target, 0);
    };
    let value = Ext128::new(signed_value(left).ok_or_else(out_of_range)?);
    let shifted = match op {
      BinaryOp::Shl => value.try_shl(shift)?,
      BinaryOp::Shr => value.try_shr(shift)?,
      _ => return Err(Error::InvalidArgument("unsupported shift")),
    };
    return signed_datum(target, shifted.get());
  }
  let target = left.sql_type().ok_or_else(out_of_range)?;
  let width = unsigned_width(target).unwrap_or(128);
  let Some(shift) = shift.filter(|shift| *shift < width) else {
    return unsigned_datum(target, 0);
  };
  let value = ExtU128::new(unsigned_value(left).ok_or_else(out_of_range)?);
  let shifted = match op {
    BinaryOp::Shl => value.try_shl(shift)?,
    BinaryOp::Shr => value.try_shr(shift)?,
    _ => return Err(Error::InvalidArgument("unsupported shift")),
  };
  unsigned_datum(target, shifted.get())
}

/// Floating-point arithmetic.
fn float_binary<'a>(
  op: BinaryOp,
  left: Datum<'a>,
  right: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let result_f32 = matches!(left, Datum::Float4(_)) && matches!(right, Datum::Float4(_));
  let left = numeric_as_f64(left)?;
  let right = numeric_as_f64(right)?;
  let value = match op {
    BinaryOp::Add => left + right,
    BinaryOp::Sub => left - right,
    BinaryOp::Mul => left * right,
    BinaryOp::Div => {
      if right == 0.0 && !left.is_nan() {
        return Err(Error::DivisionByZero);
      }
      let result = left / right;
      if ctx.policy().overflow_saturate {
        // MariaDB saturates to the IEEE infinity instead of raising.
        result
      } else {
        if result.is_infinite() && !left.is_infinite() {
          return Err(Error::NumericOutOfRange("floating point overflow"));
        }
        if result == 0.0 && left != 0.0 && !right.is_infinite() {
          return Err(Error::NumericOutOfRange("floating point underflow"));
        }
        result
      }
    }
    _ => {
      // PostgreSQL rejects `%` on float operands with this wording, which the
      // fuzz suites match as an expected error.
      return Err(Error::InvalidArgument(
        "operator does not exist: double precision % double precision",
      ));
    }
  };
  if result_f32 {
    Ok(Datum::Float4(value as f32))
  } else {
    Ok(Datum::Float8(value))
  }
}

/// Arbitrary-precision `numeric` arithmetic.
fn numeric_binary<'a>(
  op: BinaryOp,
  left: Datum<'a>,
  right: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let left = to_numeric(left)?;
  let right = to_numeric(right)?;
  let value = numeric_apply(op, left, right)?;
  Ok(Datum::Numeric(ctx.alloc_numeric(value)))
}

/// Casts a numeric or text datum to `f64`.
fn cast_to_f64(datum: Datum<'_>) -> Result<f64> {
  match datum {
    Datum::Text(raw) => raw.trim().parse::<f64>().map_err(|_| Error::InvalidText {
      ty: "double precision",
      value: String::from(raw.trim()),
    }),
    other => numeric_as_f64(other),
  }
}

/// Widens a numeric datum to `PgNumeric`.
pub(super) fn to_numeric(datum: Datum<'_>) -> Result<PgNumeric> {
  let value = match datum {
    Datum::Numeric(value) => value.clone(),
    Datum::Text(raw) => PgNumeric::from_str(raw.trim()).map_err(|_| Error::InvalidText {
      ty: "numeric",
      value: String::from(raw.trim()),
    })?,
    Datum::Float4(value) => float4_to_numeric(value)?,
    Datum::Float8(value) => float8_to_numeric(value)?,
    other => {
      let integer = integer_value(other).ok_or(Error::TypeMismatch {
        expected: "numeric",
        actual: type_name(other),
      })?;
      PgNumeric::from(integer)
    }
  };
  Ok(value)
}

/// Converts a datum to the numeric payload that backs `money`.
///
/// Money values are modelled as fixed-precision numerics, so integer, float
/// and numeric inputs convert exactly like `numeric`, while text accepts the
/// PostgreSQL money spellings (`$1,234.56`, `(1,234.56)`, `-$1.00`).
fn to_money(datum: Datum<'_>) -> Result<PgNumeric> {
  match datum {
    Datum::Text(raw) => parse_money_text(raw),
    other => to_numeric(other),
  }
}

/// Parses one PostgreSQL `money` input literal.
fn parse_money_text(raw: &str) -> Result<PgNumeric> {
  let mut text = raw.trim_ascii();
  let mut negative = false;
  if let Some(inner) = text
    .strip_prefix('(')
    .and_then(|rest| rest.strip_suffix(')'))
  {
    negative = true;
    text = inner.trim_ascii();
  }
  let mut digits = String::with_capacity(text.len());
  for ch in text.chars() {
    match ch {
      '$' | ',' | '_' | ' ' => {}
      '-' => negative = !negative,
      '+' => {}
      other => digits.push(other),
    }
  }
  if negative {
    digits.insert(0, '-');
  }
  PgNumeric::from_str(&digits).map_err(|_| Error::InvalidText {
    ty: "money",
    value: String::from(raw.trim()),
  })
}

/// Converts a finite float text into a `numeric` value.
fn parse_float_numeric(text: &str) -> Result<PgNumeric> {
  PgNumeric::from_str(text).map_err(|_| Error::NumericInvalid("float conversion"))
}

/// Maps a float infinity to its `numeric` counterpart.
fn float_infinity(negative: bool) -> PgNumeric {
  if negative {
    PgNumeric::NegInfinity
  } else {
    PgNumeric::Infinity
  }
}

/// Converts `float4` to `numeric`, keeping PostgreSQL's special values.
fn float4_to_numeric(value: f32) -> Result<PgNumeric> {
  if value.is_nan() {
    return Ok(PgNumeric::NaN);
  }
  if value.is_infinite() {
    return Ok(float_infinity(value.is_sign_negative()));
  }
  parse_float_numeric(Buffer::new().format(value))
}

/// Converts `float8` to `numeric`, keeping PostgreSQL's special values.
fn float8_to_numeric(value: f64) -> Result<PgNumeric> {
  if value.is_nan() {
    return Ok(PgNumeric::NaN);
  }
  if value.is_infinite() {
    return Ok(float_infinity(value.is_sign_negative()));
  }
  parse_float_numeric(Buffer::new().format(value))
}

/// Applies `numeric` arithmetic with PostgreSQL special-value rules.
fn numeric_apply(op: BinaryOp, left: PgNumeric, right: PgNumeric) -> Result<PgNumeric> {
  if left.is_nan() || right.is_nan() {
    return Ok(PgNumeric::NaN);
  }
  if !left.is_finite() || !right.is_finite() {
    return Ok(numeric_special(op, &left, &right));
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

/// Applies an operator when at least one `numeric` operand is infinite.
fn numeric_special(op: BinaryOp, left: &PgNumeric, right: &PgNumeric) -> PgNumeric {
  use PgNumeric::{Infinity, NegInfinity};
  let is_infinity = |value: &PgNumeric| matches!(value, Infinity | NegInfinity);
  match op {
    BinaryOp::Add => {
      if matches!(
        (left, right),
        (Infinity, NegInfinity) | (NegInfinity, Infinity)
      ) {
        PgNumeric::NaN
      } else {
        numeric_sign_product(left, right)
      }
    }
    BinaryOp::Sub => {
      if matches!(
        (left, right),
        (Infinity, Infinity) | (NegInfinity, NegInfinity)
      ) {
        PgNumeric::NaN
      } else {
        numeric_sign_product(left, right)
      }
    }
    BinaryOp::Mul => {
      if left.is_zero() || right.is_zero() {
        PgNumeric::NaN
      } else {
        numeric_sign_product(left, right)
      }
    }
    BinaryOp::Div => {
      if is_infinity(right) {
        if is_infinity(left) {
          PgNumeric::NaN
        } else {
          PgNumeric::from(0_i32)
        }
      } else {
        numeric_sign_product(left, right)
      }
    }
    _ => numeric_sign_product(left, right),
  }
}

/// Sign of a product or quotient, used when an operand is infinite.
fn numeric_sign_product(left: &PgNumeric, right: &PgNumeric) -> PgNumeric {
  use PgNumeric::{Infinity, NegInfinity};
  let negative = matches!(left, NegInfinity) ^ matches!(right, NegInfinity);
  if negative { NegInfinity } else { Infinity }
}

/// Casts a value to `to`.
pub(crate) fn cast_value<'a>(
  value: Datum<'a>,
  to: SqlType,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  if value.is_null() {
    return Ok(Datum::Null);
  }
  if matches!(to, SqlType::Bit | SqlType::VarBit) {
    return cast_to_bit(value, to, ctx);
  }
  let from = value.sql_type().ok_or(Error::InvalidCast {
    from: "null",
    to: to.name(),
  })?;
  if from == to {
    return Ok(value);
  }
  if !cast_kind(from, to).allows(CastContext::Explicit) {
    return Err(Error::InvalidCast {
      from: from.name(),
      to: to.name(),
    });
  }
  if to.is_array() {
    return cast_to_array(value, to, ctx);
  }
  if to.is_integer() {
    return cast_to_integer(value, to);
  }
  if to == SqlType::Oid
    && let Datum::Uint4(oid) = cast_to_integer(value, SqlType::Uint4)?
  {
    return Ok(Datum::Oid(oid));
  }
  if matches!(
    to,
    SqlType::Regclass
      | SqlType::Regproc
      | SqlType::Regtype
      | SqlType::Regnamespace
      | SqlType::Regrole
      | SqlType::Regconfig
  ) {
    return cast_to_integer(value, SqlType::Int8);
  }
  match to {
    SqlType::Float4 => Ok(Datum::Float4(cast_to_f64(value)? as f32)),
    SqlType::Float8 => Ok(Datum::Float8(cast_to_f64(value)?)),
    SqlType::Numeric => Ok(Datum::Numeric(ctx.alloc_numeric(to_numeric(value)?))),
    SqlType::Bool => cast_to_bool(value),
    SqlType::Text
    | SqlType::Varchar
    | SqlType::Bpchar
    | SqlType::Char
    | SqlType::Name
    | SqlType::Cstring => {
      let rendered = text::datum_to_text(value).ok_or(Error::InvalidCast {
        from: from.name(),
        to: to.name(),
      })?;
      Ok(Datum::Text(ctx.alloc_text(&rendered)))
    }
    SqlType::Bytea => cast_to_bytea(value, ctx),
    SqlType::Uuid => cast_to_uuid(value),
    SqlType::Json | SqlType::Jsonb => cast_to_json(value, to, ctx),
    SqlType::Interval => cast_to_interval(value),
    SqlType::Inet | SqlType::Cidr => cast_to_inet(value),
    SqlType::Vector => cast_to_vector(value, ctx),
    SqlType::Date => cast_to_date(value),
    SqlType::Time => cast_to_time(value),
    SqlType::Money => Ok(Datum::Numeric(ctx.alloc_numeric(to_money(value)?))),
    SqlType::Timestamp | SqlType::TimestampTz => Ok(Datum::Timestamp(cast_to_timestamp(value)?)),
    SqlType::TsVector => {
      let Datum::Text(raw) = value else {
        return Err(Error::InvalidCast {
          from: from.name(),
          to: to.name(),
        });
      };
      let rendered = parse_or_tokenize_vector(raw, TsConfig::Auto).to_string();
      Ok(Datum::Text(ctx.alloc_text(&rendered)))
    }
    SqlType::TsQuery => {
      let Datum::Text(raw) = value else {
        return Err(Error::InvalidCast {
          from: from.name(),
          to: to.name(),
        });
      };
      let rendered = to_tsquery(raw, TsConfig::Auto)?.to_string();
      Ok(Datum::Text(ctx.alloc_text(&rendered)))
    }
    _ => Err(Error::InvalidCast {
      from: from.name(),
      to: to.name(),
    }),
  }
}

/// Casts a PostgreSQL array text literal into a typed array.
///
/// Each element is decoded with the same cast rules as its scalar type, so
/// `'{1,2,3}'::int2[]` and `'{2018-01-01}'::date[]` share one implementation.
fn cast_to_array<'a>(value: Datum<'a>, to: SqlType, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let elem_ty = to.array_element().ok_or(Error::InvalidCast {
    from: type_name(value),
    to: to.name(),
  })?;
  match value {
    Datum::Array(arr) => {
      if arr.elem_type() == elem_ty {
        return Ok(value);
      }
      let ndim = arr.ndim();
      let mut dim_li = Vec::with_capacity(ndim);
      let mut lbound_li = Vec::with_capacity(ndim);
      for index in 0..ndim {
        dim_li.push(arr.dim_len(index).unwrap_or(0));
        lbound_li.push(arr.lbound(index).unwrap_or(1));
      }
      let mut builder =
        PgArrayBuilder::with_dim_li(elem_ty, &dim_li, &lbound_li, arr.has_null(), 0)?;
      for index in 0..arr.len() {
        if arr.is_null(index) {
          builder.push_null();
          continue;
        }
        let owned = arr.get_owned(index).ok_or(Error::InvalidCast {
          from: "anyarray",
          to: to.name(),
        })?;
        let cast = cast_value(owned.as_datum(), elem_ty, ctx)?;
        builder.push_datum(cast)?;
      }
      store_array(builder, ctx)
    }
    Datum::Text(raw) => {
      let parsed = parse_array_text(raw)?;
      let has_null = parsed.item_li.iter().any(Option::is_none);
      let mut builder =
        PgArrayBuilder::with_dim_li(elem_ty, &parsed.dim_li, &parsed.lbound_li, has_null, 0)?;
      for item in parsed.item_li {
        match item {
          None => builder.push_null(),
          Some(raw_elem) => {
            let cast = cast_value(Datum::Text(raw_elem.as_str()), elem_ty, ctx)?;
            builder.push_datum(cast)?;
          }
        }
      }
      store_array(builder, ctx)
    }
    other => Err(Error::InvalidCast {
      from: type_name(other),
      to: to.name(),
    }),
  }
}

/// Copies a finished array builder into the expression arena.
fn store_array<'a>(builder: PgArrayBuilder, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let built = builder.finish();
  let stored = ctx
    .alloc_array(built.as_bytes())
    .ok_or(Error::InvalidArgument("corrupt array literal"))?;
  Ok(Datum::Array(stored))
}

/// Builds a timestamp from microseconds, mapping failures to a range error.
fn timestamp_from_micros(micros: i64) -> Result<jiff::Timestamp> {
  Timestamp::from_microsecond(micros).map_err(|_| Error::NumericOutOfRange("timestamp"))
}

/// Casts to an integer target.
/// Casts a value to `bit`/`varbit` text representation.
///
/// Bit values are stored as `'0'`/`'1'` text. Integer sources render in
/// big-endian binary; `bit` pads to eight bits, the width River's bitmask
/// columns use, while `varbit` trims leading zeroes.
fn cast_to_bit<'a>(value: Datum<'a>, to: SqlType, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let rendered = match value {
    Datum::Text(text) => {
      if text.is_empty() || !text.bytes().all(|byte| matches!(byte, b'0' | b'1')) {
        return Err(Error::InvalidCast {
          from: "text",
          to: to.name(),
        });
      }
      text.to_owned()
    }
    other => {
      let Datum::Int8(number) = cast_to_integer(other, SqlType::Int8)? else {
        return Err(Error::InvalidCast {
          from: other.sql_type().map_or("unknown", SqlType::name),
          to: to.name(),
        });
      };
      if to == SqlType::VarBit {
        format!("{number:b}")
      } else {
        format!("{:08b}", number as u8)
      }
    }
  };
  Ok(Datum::Text(ctx.alloc_text(&rendered)))
}

fn cast_to_integer(value: Datum<'_>, to: SqlType) -> Result<Datum<'static>> {
  if let Datum::Text(raw) = value {
    return parse_integer(raw, to);
  }
  if let Datum::Bool(flag) = value {
    let number = i128::from(flag);
    return signed_datum(to, number);
  }
  if to == SqlType::Uint128
    || to == SqlType::Uint8
    || to == SqlType::Uint4
    || to == SqlType::Uint2
    || to == SqlType::Uint1
  {
    let number = match value {
      Datum::Float4(v) => float_to_u128(f64::from(v))?,
      Datum::Float8(v) => float_to_u128(v)?,
      Datum::Numeric(numeric) => numeric_to_u128(numeric)?,
      Datum::Uint1(v) => u128::from(v),
      Datum::Uint2(v) => u128::from(v),
      Datum::Uint4(v) => u128::from(v),
      Datum::Uint8(v) => u128::from(v),
      Datum::Uint128(v) => v,
      Datum::Oid(v) => u128::from(v),
      other => {
        let signed = integer_value(other).ok_or_else(out_of_range)?;
        u128::try_from(signed).map_err(|_| out_of_range())?
      }
    };
    return unsigned_datum(to, number);
  }
  let number = match value {
    Datum::Float4(v) => float_to_i128(f64::from(v))?,
    Datum::Float8(v) => float_to_i128(v)?,
    Datum::Numeric(numeric) => numeric_to_i128(numeric)?,
    Datum::Uint1(v) => v as i128,
    Datum::Uint2(v) => v as i128,
    Datum::Uint4(v) => v as i128,
    Datum::Uint8(v) => i128::from(v),
    Datum::Uint128(v) => i128::try_from(v).map_err(|_| out_of_range())?,
    Datum::Oid(v) => i128::from(v),
    other => signed_value(other).ok_or_else(out_of_range)?,
  };
  signed_datum(to, number)
}

/// PostgreSQL display name of one integer target width.
const fn integer_type_name(to: SqlType) -> &'static str {
  match to {
    SqlType::Int1 | SqlType::Uint1 => "smallint",
    SqlType::Int2 | SqlType::Uint2 => "smallint",
    SqlType::Int8 | SqlType::Uint8 => "bigint",
    SqlType::Int128 | SqlType::Uint128 => "numeric",
    _ => "integer",
  }
}

/// Maps an integer parse failure to PostgreSQL's text-representation error.
fn integer_text_error(error: anydb_int::ExtIntError, raw: &str, to: SqlType) -> Error {
  match error {
    ExtIntError::InvalidInput => Error::InvalidText {
      ty: integer_type_name(to),
      value: String::from(raw.trim()),
    },
    other => Error::from(other),
  }
}

/// Parses integer text for a target width.
fn parse_integer(raw: &str, to: SqlType) -> Result<Datum<'static>> {
  if matches!(
    to,
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Uint128
  ) {
    let value = ExtU128::parse_text(raw).map_err(|err| integer_text_error(err, raw, to))?;
    return unsigned_datum(to, value.get());
  }
  let value = Ext128::parse_text(raw).map_err(|err| integer_text_error(err, raw, to))?;
  signed_datum(to, value.get())
}

/// Rounds a float to `i128`.
fn float_to_i128(value: f64) -> Result<i128> {
  let rounded = value.round();
  // `i128::MAX as f64` rounds to 2^127, so the exclusive bound is the exact
  // magnitude of `i128::MIN`; otherwise `2^127` would saturate silently.
  if !rounded.is_finite() || rounded < i128::MIN as f64 || rounded >= -(i128::MIN as f64) {
    return Err(out_of_range());
  }
  Ok(rounded as i128)
}

/// Rounds a float to `u128`.
fn float_to_u128(value: f64) -> Result<u128> {
  let rounded = value.round();
  // `u128::MAX as f64` rounds to 2^128; `exp2(128.0)` is exact in IEEE-754.
  if !rounded.is_finite() || rounded < 0.0 || rounded >= 128.0_f64.exp2() {
    return Err(out_of_range());
  }
  Ok(rounded as u128)
}

/// Truncates a `numeric` to `i128`.
fn numeric_to_i128(value: &PgNumeric) -> Result<i128> {
  if !value.is_finite() {
    return Err(Error::NumericOutOfRange("numeric is not finite"));
  }
  value
    .to_i128_trunc()
    .ok_or_else(|| Error::NumericOutOfRange("numeric to integer"))
}

/// Truncates a `numeric` to `u128`, preserving values above `i128::MAX`.
fn numeric_to_u128(value: &PgNumeric) -> Result<u128> {
  if !value.is_finite() {
    return Err(Error::NumericOutOfRange("numeric is not finite"));
  }
  value
    .to_u128_trunc()
    .ok_or_else(|| Error::NumericOutOfRange("numeric to integer"))
}

/// Parses `[x,y,z]` text into a normalized finite `vector` inside `ctx`.
fn cast_to_vector<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  match value {
    Datum::Vector(raw) => {
      let mut out = Vec::with_capacity(raw.len());
      for &item in raw {
        if !item.is_finite() {
          return Err(Error::InvalidArgument("vector element must be finite"));
        }
        out.push(if item == 0.0 { 0.0 } else { item });
      }
      Ok(Datum::Vector(ctx.alloc_vector(&out)))
    }
    Datum::Text(raw) => {
      let inner = raw
        .trim_ascii()
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .ok_or(Error::InvalidCast {
          from: "text",
          to: "vector",
        })?;
      if inner.trim_ascii().is_empty() {
        return Ok(Datum::Vector(ctx.alloc_vector(&[])));
      }
      let mut out = Vec::new();
      for part in inner.split(',') {
        let val = part
          .trim_ascii()
          .parse::<f32>()
          .map_err(|_| Error::InvalidCast {
            from: "text",
            to: "vector",
          })?;
        if !val.is_finite() {
          return Err(Error::InvalidArgument("vector element must be finite"));
        }
        out.push(if val == 0.0 { 0.0 } else { val });
      }
      Ok(Datum::Vector(ctx.alloc_vector(&out)))
    }
    other => Err(Error::TypeMismatch {
      expected: "vector",
      actual: type_name(other),
    }),
  }
}

/// Parses PostgreSQL boolean text without allocating a lowercased copy.
fn parse_bool_text(raw: &str) -> Option<bool> {
  const TRUE_TEXT: [&str; 6] = ["t", "true", "yes", "y", "on", "1"];
  const FALSE_TEXT: [&str; 6] = ["f", "false", "no", "n", "off", "0"];
  let raw = raw.trim();
  if TRUE_TEXT.iter().any(|word| raw.eq_ignore_ascii_case(word)) {
    Some(true)
  } else if FALSE_TEXT.iter().any(|word| raw.eq_ignore_ascii_case(word)) {
    Some(false)
  } else {
    None
  }
}

/// Casts to `bool`.
fn cast_to_bool(value: Datum<'_>) -> Result<Datum<'static>> {
  let flag = match value {
    Datum::Bool(flag) => flag,
    Datum::Int1(v) => v != 0,
    Datum::Int2(v) => v != 0,
    Datum::Int4(v) => v != 0,
    Datum::Int8(v) => v != 0,
    Datum::Int128(v) => v != 0,
    Datum::Uint1(v) => v != 0,
    Datum::Uint2(v) => v != 0,
    Datum::Uint4(v) => v != 0,
    Datum::Uint8(v) => v != 0,
    Datum::Uint128(v) => v != 0,
    Datum::Text(raw) => parse_bool_text(raw).ok_or_else(|| Error::InvalidText {
      ty: "boolean",
      value: String::from(raw.trim()),
    })?,
    other => {
      return Err(Error::TypeMismatch {
        expected: "bool",
        actual: type_name(other),
      });
    }
  };
  Ok(Datum::Bool(flag))
}

/// Casts to `bytea`.
fn cast_to_bytea<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  match value {
    Datum::Bytea(raw) => Ok(Datum::Bytea(raw)),
    Datum::Text(raw) => {
      let raw = text::bytea_decode(raw).ok_or_else(|| Error::InvalidText {
        ty: "bytea",
        value: String::from(raw),
      })?;
      Ok(Datum::Bytea(ctx.alloc_bytes(&raw)))
    }
    Datum::Uuid(value) => Ok(Datum::Bytea(ctx.alloc_bytes(value.as_bytes()))),
    other => Err(Error::TypeMismatch {
      expected: "bytea",
      actual: type_name(other),
    }),
  }
}

/// Casts to `uuid`.
fn cast_to_uuid(value: Datum<'_>) -> Result<Datum<'static>> {
  match value {
    Datum::Uuid(value) => Ok(Datum::Uuid(value)),
    Datum::Text(raw) => {
      Uuid::parse_str(raw.trim())
        .map(Datum::Uuid)
        .map_err(|_| Error::InvalidText {
          ty: "uuid",
          value: String::from(raw.trim()),
        })
    }
    Datum::Bytea(raw) => Uuid::from_slice(raw)
      .map(Datum::Uuid)
      .map_err(|_| Error::NumericInvalid("invalid uuid bytes")),
    other => Err(Error::TypeMismatch {
      expected: "uuid",
      actual: type_name(other),
    }),
  }
}

/// Validates and converts a JSON or JSONB document.
fn cast_to_json<'a>(value: Datum<'a>, to: SqlType, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  match (to, value) {
    (SqlType::Jsonb, Datum::Jsonb(raw)) => {
      if JsonbRef::from_bytes(raw).is_some() {
        return Ok(Datum::Jsonb(raw));
      }
      let doc = JsonbDoc::from_json_bytes(raw).map_err(|_| Error::Json("malformed document"))?;
      Ok(Datum::Jsonb(ctx.alloc_bytes(doc.as_bytes())))
    }
    (SqlType::Jsonb, Datum::Text(raw)) => {
      let doc = JsonbDoc::from_json_str(raw).map_err(|_| Error::Json("malformed document"))?;
      Ok(Datum::Jsonb(ctx.alloc_bytes(doc.as_bytes())))
    }
    (_, Datum::Text(raw)) => {
      sonic_rs::from_str::<sonic_rs::Value>(raw).map_err(|_| Error::Json("malformed document"))?;
      Ok(Datum::Text(raw))
    }
    (_, Datum::Jsonb(raw)) => {
      if let Some(jb) = JsonbRef::from_bytes(raw) {
        let mut out = Vec::with_capacity(raw.len());
        jb.write_json(&mut out);
        let text = from_utf8(&out).map_err(|_| Error::Json("malformed document"))?;
        Ok(Datum::Text(ctx.alloc_text(text)))
      } else {
        let text = from_utf8(raw).map_err(|_| Error::Json("malformed document"))?;
        sonic_rs::from_str::<sonic_rs::Value>(text)
          .map_err(|_| Error::Json("malformed document"))?;
        Ok(Datum::Text(text))
      }
    }
    (_, other) => Err(Error::TypeMismatch {
      expected: "jsonb",
      actual: type_name(other),
    }),
  }
}

fn cast_to_interval(value: Datum<'_>) -> Result<Datum<'static>> {
  if let Datum::Interval(interval) = value {
    return Ok(Datum::Interval(interval));
  }
  let Datum::Text(raw) = value else {
    return Err(Error::InvalidCast {
      from: type_name(value),
      to: SqlType::Interval.name(),
    });
  };
  Ok(Datum::Interval(parse_interval_text(raw)?))
}

pub(crate) fn parse_interval_text(raw: &str) -> Result<PgInterval> {
  let text = raw.trim().trim_start_matches('@').trim();
  if text.is_empty() {
    return Ok(PgInterval {
      month: 0,
      day: 0,
      micro: 0,
    });
  }
  let mut out = PgInterval {
    month: 0,
    day: 0,
    micro: 0,
  };
  let mut token_li = text.split_whitespace().peekable();
  while let Some(token) = token_li.next() {
    let token = token.trim_end_matches(',');
    if token.is_empty() {
      continue;
    }
    if token.contains(':') {
      out.micro = out
        .micro
        .checked_add(parse_clock_text(token)?)
        .ok_or(Error::NumericOutOfRange("interval"))?;
      continue;
    }
    let value: f64 = token
      .parse()
      .map_err(|_| Error::InvalidArgument("invalid interval literal"))?;
    let unit = token_li.next().unwrap_or("second");
    accumulate_interval(&mut out, value, unit)?;
  }
  Ok(out)
}

fn parse_clock_segment(segment: &str) -> Result<f64> {
  if segment.is_empty() || segment.starts_with(['+', '-']) {
    return Err(Error::InvalidArgument("invalid interval time"));
  }
  let value = segment
    .parse::<f64>()
    .map_err(|_| Error::InvalidArgument("invalid interval time"))?;
  if !value.is_finite() {
    return Err(Error::InvalidArgument("invalid interval time"));
  }
  Ok(value)
}

fn parse_clock_text(text: &str) -> Result<i64> {
  let (negative, body) = if let Some(rest) = text.strip_prefix('-') {
    (true, rest)
  } else if let Some(rest) = text.strip_prefix('+') {
    (false, rest)
  } else {
    (false, text)
  };
  let mut seg_iter = body.split(':');
  let first = seg_iter
    .next()
    .ok_or(Error::InvalidArgument("invalid interval time"))?;
  let second_opt = seg_iter.next();
  let third_opt = seg_iter.next();
  if seg_iter.next().is_some() {
    return Err(Error::InvalidArgument("invalid interval time"));
  }
  let (hour, minute, second) = match (second_opt, third_opt) {
    (Some(minute), Some(second)) => (
      parse_clock_segment(first)?,
      parse_clock_segment(minute)?,
      parse_clock_segment(second)?,
    ),
    (Some(second), None) => (
      0.0,
      parse_clock_segment(first)?,
      parse_clock_segment(second)?,
    ),
    (None, None) => (0.0, 0.0, parse_clock_segment(first)?),
    (None, Some(_)) => return Err(Error::InvalidArgument("invalid interval time")),
  };
  let micros = (hour * 3_600.0 + minute * 60.0 + second) * 1_000_000.0;
  if !micros.is_finite() {
    return Err(Error::NumericOutOfRange("interval"));
  }
  let rounded = micros.round();
  if rounded < i64::MIN as f64 || rounded >= -(i64::MIN as f64) {
    return Err(Error::NumericOutOfRange("interval"));
  }
  let val = rounded as i64;
  if negative {
    val
      .checked_neg()
      .ok_or(Error::NumericOutOfRange("interval"))
  } else {
    Ok(val)
  }
}

fn accumulate_interval(out: &mut PgInterval, value: f64, unit: &str) -> Result<()> {
  if !value.is_finite() {
    return Err(Error::InvalidArgument("invalid interval literal"));
  }
  let eq = |singular: &str, plural: &str| {
    unit.eq_ignore_ascii_case(singular) || unit.eq_ignore_ascii_case(plural)
  };
  let micros = if eq("year", "years") || eq("yr", "yrs") || unit.eq_ignore_ascii_case("y") {
    out.month = out
      .month
      .checked_add((value * 12.0).round() as i32)
      .ok_or(Error::NumericOutOfRange("interval"))?;
    return Ok(());
  } else if eq("month", "months") || eq("mon", "mons") {
    out.month = out
      .month
      .checked_add(value.round() as i32)
      .ok_or(Error::NumericOutOfRange("interval"))?;
    return Ok(());
  } else if eq("week", "weeks") || unit.eq_ignore_ascii_case("w") {
    out.day = out
      .day
      .checked_add((value * 7.0).round() as i32)
      .ok_or(Error::NumericOutOfRange("interval"))?;
    return Ok(());
  } else if eq("day", "days") || unit.eq_ignore_ascii_case("d") {
    out.day = out
      .day
      .checked_add(value.round() as i32)
      .ok_or(Error::NumericOutOfRange("interval"))?;
    return Ok(());
  } else if eq("hour", "hours") || eq("hr", "hrs") || unit.eq_ignore_ascii_case("h") {
    value * 3_600_000_000.0
  } else if eq("minute", "minutes") || eq("min", "mins") || unit.eq_ignore_ascii_case("m") {
    value * 60_000_000.0
  } else if eq("second", "seconds") || eq("sec", "secs") || unit.eq_ignore_ascii_case("s") {
    value * 1_000_000.0
  } else if eq("millisecond", "milliseconds") || unit.eq_ignore_ascii_case("ms") {
    value * 1_000.0
  } else if eq("microsecond", "microseconds") || unit.eq_ignore_ascii_case("us") {
    value
  } else {
    return Err(Error::InvalidArgument("unsupported interval unit"));
  };
  out.micro = out
    .micro
    .checked_add(micros.round() as i64)
    .ok_or(Error::NumericOutOfRange("interval"))?;
  Ok(())
}

fn compare_jsonb(a: &[u8], b: &[u8]) -> Result<Ordering> {
  match (JsonbRef::from_bytes(a), JsonbRef::from_bytes(b)) {
    (Some(la), Some(rb)) => Ok(la.cmp(&rb)),
    (Some(la), None) => {
      let db = JsonbDoc::from_json_bytes(b).map_err(|_| Error::Json("malformed document"))?;
      Ok(la.cmp(&db.as_ref()))
    }
    (None, Some(rb)) => {
      let da = JsonbDoc::from_json_bytes(a).map_err(|_| Error::Json("malformed document"))?;
      Ok(da.as_ref().cmp(&rb))
    }
    (None, None) => {
      let da = JsonbDoc::from_json_bytes(a).map_err(|_| Error::Json("malformed document"))?;
      let db = JsonbDoc::from_json_bytes(b).map_err(|_| Error::Json("malformed document"))?;
      Ok(da.as_ref().cmp(&db.as_ref()))
    }
  }
}

/// Parses PostgreSQL `inet` text, where a bare address implies a host prefix.
fn parse_inet_text(raw: &str) -> Option<IpNet> {
  let trimmed = raw.trim();
  if let Ok(net) = IpNet::from_str(trimmed) {
    return Some(net);
  }
  if let Ok(addr) = trimmed.parse::<Ipv4Addr>() {
    return IpNet::new(addr.into(), 32).ok();
  }
  if let Ok(addr) = trimmed.parse::<Ipv6Addr>() {
    return IpNet::new(addr.into(), 128).ok();
  }
  None
}

/// Casts to `inet` or `cidr`.
fn cast_to_inet(value: Datum<'_>) -> Result<Datum<'static>> {
  match value {
    Datum::Inet(value) => Ok(Datum::Inet(value)),
    Datum::Text(raw) => parse_inet_text(raw)
      .map(Datum::Inet)
      .ok_or_else(|| Error::InvalidText {
        ty: "inet",
        value: String::from(raw.trim()),
      }),
    other => Err(Error::TypeMismatch {
      expected: "inet",
      actual: type_name(other),
    }),
  }
}

/// Extracts text from a datum.
pub(crate) fn as_text<'a>(datum: Datum<'a>) -> Result<&'a str> {
  match datum {
    Datum::Text(value) => Ok(value),
    other => Err(Error::TypeMismatch {
      expected: "text",
      actual: type_name(other),
    }),
  }
}

/// Extracts an `i64` from an integer datum.
pub(crate) fn as_i64(datum: Datum<'_>) -> Result<i64> {
  if let Some(value) = signed_value(datum) {
    return i64::try_from(value).map_err(|_| out_of_range());
  }
  if let Some(value) = unsigned_value(datum) {
    return i64::try_from(value).map_err(|_| out_of_range());
  }
  Err(Error::TypeMismatch {
    expected: "integer",
    actual: type_name(datum),
  })
}

/// Extracts an `f64` from a numeric datum.
pub(crate) fn as_f64(datum: Datum<'_>) -> Result<f64> {
  if is_numeric(datum) {
    return numeric_as_f64(datum);
  }
  Err(Error::TypeMismatch {
    expected: "numeric",
    actual: type_name(datum),
  })
}

/// Rewrites a trailing PostgreSQL time-zone offset to RFC 3339 form.
///
/// PostgreSQL accepts `+0000` and a space before the offset (`... +00:00`);
/// the RFC 3339 parser needs `+00:00` directly attached.
fn tz_suffix_normalize(text: &str) -> Cow<'_, str> {
  let trailing = text.trim_end();
  let Some(sign_idx) = trailing.rfind(['+', '-']) else {
    return Cow::Borrowed(text);
  };
  let (head, offset) = trailing.split_at(sign_idx);
  let digits = &offset[1..];
  if digits.len() < 2
    || !digits
      .bytes()
      .all(|byte| byte.is_ascii_digit() || byte == b':')
  {
    return Cow::Borrowed(text);
  }
  let head = head.strip_suffix(' ').unwrap_or(head);
  let mut out = String::with_capacity(trailing.len() + 1);
  out.push_str(head);
  if digits.len() == 4 && !digits.contains(':') {
    out.push_str(&offset[..3]);
    out.push(':');
    out.push_str(&offset[3..]);
  } else {
    out.push_str(offset);
  }
  Cow::Owned(out)
}

/// Parses PostgreSQL date, timestamp and RFC 3339 text.
fn parse_timestamp_text(raw: &str) -> Result<jiff::Timestamp> {
  let trimmed = raw.trim();
  let trimmed = tz_suffix_normalize(trimmed);
  let trimmed = trimmed.as_ref();
  if let Ok(stamp) = Timestamp::from_str(trimmed) {
    return Ok(stamp);
  }
  let spaced = trimmed.split_once(' ').map(|(date, time)| {
    let mut joined = String::with_capacity(trimmed.len());
    joined.push_str(date);
    joined.push('T');
    joined.push_str(time);
    joined
  });
  if let Some(spaced) = &spaced
    && let Ok(stamp) = Timestamp::from_str(spaced)
  {
    return Ok(stamp);
  }
  if let Ok(datetime) = CivilDateTime::from_str(trimmed) {
    return Ok(datetime.to_zoned_datetime(TimeZone::UTC)?.timestamp());
  }
  if let Some(spaced) = &spaced
    && let Ok(datetime) = CivilDateTime::from_str(spaced)
  {
    return Ok(datetime.to_zoned_datetime(TimeZone::UTC)?.timestamp());
  }
  if let Ok(date) = CivilDate::from_str(trimmed) {
    return Ok(date.to_zoned_datetime(TimeZone::UTC)?.timestamp());
  }
  Err(Error::NumericInvalid("invalid timestamp text"))
}

/// Converts days since the Unix epoch into a UTC midnight `Timestamp`.
fn date_to_timestamp(days: i32) -> Result<jiff::Timestamp> {
  let micros = i64::from(days)
    .checked_mul(MICROS_PER_DAY)
    .ok_or(Error::NumericOutOfRange("timestamp"))?;
  timestamp_from_micros(micros)
}

/// Casts to `date` (days since the Unix epoch, matching PostgreSQL wire/storage conventions).
fn cast_to_date(value: Datum<'_>) -> Result<Datum<'static>> {
  match value {
    Datum::Date(days) => Ok(Datum::Date(days)),
    other => {
      let stamp = cast_to_timestamp(other)?;
      let days = stamp.as_microsecond().div_euclid(MICROS_PER_DAY);
      let days = i32::try_from(days).map_err(|_| Error::NumericOutOfRange("date"))?;
      Ok(Datum::Date(days))
    }
  }
}

/// Casts to `time` (microseconds since midnight).
fn cast_to_time(value: Datum<'_>) -> Result<Datum<'static>> {
  if let Datum::Time(micros) = value {
    return Ok(Datum::Time(micros));
  }
  if let Datum::Text(raw) = value
    && let Ok(parsed) = CivilTime::from_str(raw.trim())
  {
    let micros = i64::from(parsed.hour()) * 3_600_000_000
      + i64::from(parsed.minute()) * 60_000_000
      + i64::from(parsed.second()) * 1_000_000
      + i64::from(parsed.subsec_nanosecond() / 1_000);
    return Ok(Datum::Time(micros));
  }
  let stamp = cast_to_timestamp(value)?;
  Ok(Datum::Time(
    stamp.as_microsecond().rem_euclid(MICROS_PER_DAY),
  ))
}

/// Casts to `timestamp`.
fn cast_to_timestamp(value: Datum<'_>) -> Result<jiff::Timestamp> {
  match value {
    Datum::Timestamp(value) => Ok(value),
    Datum::Date(days) => date_to_timestamp(days),
    Datum::Text(raw) => parse_timestamp_text(raw),
    Datum::Int8(micros) => timestamp_from_micros(micros),
    Datum::Numeric(numeric) => {
      let micros = i64::try_from(numeric_to_i128(numeric)?)
        .map_err(|_| Error::NumericOutOfRange("timestamp"))?;
      timestamp_from_micros(micros)
    }
    other => Err(Error::TypeMismatch {
      expected: "timestamp",
      actual: type_name(other),
    }),
  }
}
