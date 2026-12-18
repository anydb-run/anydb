//! One slice of the scalar operator kernel.

use core::str::FromStr;
use std::borrow::Cow;

use anydb_base::{Datum, SqlDecimal, SqlType};
use zmij::Buffer;

use crate::error::{CastPairData, Error, InvalidTextData, Result, TypeMismatchData};

/// SQL type name of a datum, for diagnostics.
pub(crate) fn type_name(datum: Datum<'_>) -> &'static str {
  datum.sql_type().map_or("null", SqlType::name)
}

/// Whether a datum is a signed integer.
pub(crate) const fn is_signed(datum: Datum<'_>) -> bool {
  matches!(
    datum,
    Datum::Int1(_) | Datum::Int2(_) | Datum::Int4(_) | Datum::Int8(_) | Datum::Int128(_)
  )
}

/// Whether a datum is an unsigned integer.
pub(crate) const fn is_unsigned(datum: Datum<'_>) -> bool {
  matches!(
    datum,
    Datum::Uint1(_) | Datum::Uint2(_) | Datum::Uint4(_) | Datum::Uint8(_) | Datum::Uint128(_)
  )
}

/// Whether a datum is an integer of either signedness.
pub(crate) const fn is_integer(datum: Datum<'_>) -> bool {
  is_signed(datum) || is_unsigned(datum)
}

/// Whether a datum participates in numeric comparison.
pub(crate) const fn is_numeric(datum: Datum<'_>) -> bool {
  is_integer(datum)
    || matches!(
      datum,
      Datum::Float4(_) | Datum::Float8(_) | Datum::Numeric(_)
    )
}

/// Signed integer value of any signed datum.
pub(crate) fn signed_value(datum: Datum<'_>) -> Option<i128> {
  match datum {
    Datum::Int1(value) => Some(value as i128),
    Datum::Int2(value) => Some(value as i128),
    Datum::Int4(value) => Some(value as i128),
    Datum::Int8(value) => Some(value as i128),
    Datum::Int128(value) => Some(value.get()),
    _ => None,
  }
}

/// Unsigned integer value of any unsigned datum.
pub(crate) fn unsigned_value(datum: Datum<'_>) -> Option<u128> {
  match datum {
    Datum::Uint1(value) => Some(value as u128),
    Datum::Uint2(value) => Some(value as u128),
    Datum::Uint4(value) => Some(value as u128),
    Datum::Uint8(value) => Some(value as u128),
    Datum::Uint128(value) => Some(value.get()),
    _ => None,
  }
}

/// Integer value of either signedness.
pub(crate) fn integer_value(datum: Datum<'_>) -> Option<i128> {
  signed_value(datum).or_else(|| unsigned_value(datum).and_then(|value| i128::try_from(value).ok()))
}

/// Narrows an `i128` to a signed SQL type.
pub(crate) fn signed_datum(kind: SqlType, value: i128) -> Result<Datum<'static>> {
  let datum = match kind {
    SqlType::Int1 => Datum::Int1(i8::try_from(value).map_err(|_| out_of_range())?),
    SqlType::Int2 => Datum::Int2(i16::try_from(value).map_err(|_| out_of_range())?),
    SqlType::Int4 => Datum::Int4(i32::try_from(value).map_err(|_| out_of_range())?),
    SqlType::Int8 => Datum::Int8(i64::try_from(value).map_err(|_| out_of_range())?),
    SqlType::Int128 => Datum::Int128(value.into()),
    // `year` shares the `int2` storage width.
    SqlType::Year => Datum::Int2(i16::try_from(value).map_err(|_| out_of_range())?),
    _ => {
      return Err(Error::InvalidCast(Box::new(CastPairData {
        from: SqlType::Int128.name(),
        to: kind.name(),
      })));
    }
  };
  Ok(datum)
}

/// Narrows a `u128` to an unsigned SQL type.
pub(crate) fn unsigned_datum(kind: SqlType, value: u128) -> Result<Datum<'static>> {
  let datum = match kind {
    SqlType::Uint1 => Datum::Uint1(u8::try_from(value).map_err(|_| out_of_range())?),
    SqlType::Uint2 => Datum::Uint2(u16::try_from(value).map_err(|_| out_of_range())?),
    SqlType::Uint4 => Datum::Uint4(u32::try_from(value).map_err(|_| out_of_range())?),
    SqlType::Uint8 => Datum::Uint8(u64::try_from(value).map_err(|_| out_of_range())?),
    SqlType::Uint128 => Datum::Uint128(value.into()),
    _ => {
      return Err(Error::InvalidCast(Box::new(CastPairData {
        from: SqlType::Uint128.name(),
        to: kind.name(),
      })));
    }
  };
  Ok(datum)
}

/// Width in bits of a signed SQL type.
pub(crate) const fn signed_width(kind: SqlType) -> Option<u32> {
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
pub(crate) const fn unsigned_width(kind: SqlType) -> Option<u32> {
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
pub(crate) fn out_of_range() -> Error {
  Error::NumericOutOfRange("arithmetic")
}

/// Converts a numeric datum to `f64`.
pub(crate) fn numeric_as_f64(datum: Datum<'_>) -> Result<f64> {
  let value = match datum {
    Datum::Float4(value) => f64::from(value),
    Datum::Float8(value) => value,
    Datum::Numeric(num) => num
      .to_f64_lossy()
      .ok_or_else(|| Error::NumericOutOfRange("float conversion"))?,
    // `integer_value` cannot hold a value above `i128::MAX`, so widen the
    // unsigned 128-bit type directly instead of reporting a type mismatch.
    Datum::Uint128(value) => value.get() as f64,
    other => {
      let integer =
        integer_value(other).ok_or(Error::TypeMismatch(Box::new(TypeMismatchData {
          expected: "numeric",
          actual: type_name(other),
        })))?;
      integer as f64
    }
  };
  Ok(value)
}

/// Widens a numeric datum to `SqlDecimal`.
///
/// A `Datum::Numeric` is borrowed so comparisons and arithmetic never clone its
/// coefficient; every other input is converted into an owned decimal.
pub(crate) fn to_numeric(datum: Datum<'_>) -> Result<Cow<'_, SqlDecimal>> {
  let value = match datum {
    Datum::Numeric(value) => return Ok(Cow::Borrowed(value)),
    Datum::Text(raw) => SqlDecimal::from_str(raw.trim()).map_err(|_| {
      Error::InvalidText(Box::new(InvalidTextData {
        ty: "numeric",
        value: String::from(raw.trim()),
      }))
    })?,
    Datum::Float4(value) => float4_to_numeric(value)?,
    Datum::Float8(value) => float8_to_numeric(value)?,
    Datum::Uint128(value) => SqlDecimal::from(value.get()),
    Datum::Bool(flag) => SqlDecimal::from(i128::from(flag)),
    other => {
      let integer =
        integer_value(other).ok_or(Error::TypeMismatch(Box::new(TypeMismatchData {
          expected: "numeric",
          actual: type_name(other),
        })))?;
      SqlDecimal::from(integer)
    }
  };
  Ok(Cow::Owned(value))
}

/// Converts a finite float text into a `numeric` value.
pub(crate) fn parse_float_numeric(text: &str) -> Result<SqlDecimal> {
  SqlDecimal::from_str(text).map_err(|_| Error::NumericInvalid("float conversion"))
}

/// Maps a float infinity to its `numeric` counterpart.
pub(crate) fn float_infinity(negative: bool) -> SqlDecimal {
  if negative {
    SqlDecimal::NegInfinity
  } else {
    SqlDecimal::Infinity
  }
}

/// Converts `float4` to `numeric`, keeping PostgreSQL's special values.
pub(crate) fn float4_to_numeric(value: f32) -> Result<SqlDecimal> {
  if value.is_nan() {
    return Ok(SqlDecimal::NaN);
  }
  if value.is_infinite() {
    return Ok(float_infinity(value.is_sign_negative()));
  }
  parse_float_numeric(Buffer::new().format(value))
}

/// Converts `float8` to `numeric`, keeping PostgreSQL's special values.
pub(crate) fn float8_to_numeric(value: f64) -> Result<SqlDecimal> {
  if value.is_nan() {
    return Ok(SqlDecimal::NaN);
  }
  if value.is_infinite() {
    return Ok(float_infinity(value.is_sign_negative()));
  }
  parse_float_numeric(Buffer::new().format(value))
}

/// Extracts text from a datum.
pub(crate) fn as_text<'a>(datum: Datum<'a>) -> Result<&'a str> {
  match datum {
    Datum::Text(value) => Ok(value),
    other => Err(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "text",
      actual: type_name(other),
    }))),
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
  Err(Error::TypeMismatch(Box::new(TypeMismatchData {
    expected: "integer",
    actual: type_name(datum),
  })))
}

/// Extracts an `f64` from a numeric datum.
pub(crate) fn as_f64(datum: Datum<'_>) -> Result<f64> {
  if is_numeric(datum) {
    return numeric_as_f64(datum);
  }
  Err(Error::TypeMismatch(Box::new(TypeMismatchData {
    expected: "numeric",
    actual: type_name(datum),
  })))
}

/// Casts a numeric or text datum to `f64`.
pub(crate) fn cast_to_f64(datum: Datum<'_>) -> Result<f64> {
  match datum {
    Datum::Text(raw) => raw.trim().parse::<f64>().map_err(|_| {
      Error::InvalidText(Box::new(InvalidTextData {
        ty: "double precision",
        value: String::from(raw.trim()),
      }))
    }),
    other => numeric_as_f64(other),
  }
}

/// Casts to `float4`, rejecting an overflow or underflow of the narrow type.
pub(crate) fn cast_to_f32(value: Datum<'_>) -> Result<f32> {
  let wide = cast_to_f64(value)?;
  let narrow = wide as f32;
  if narrow.is_infinite() && wide.is_finite() {
    return Err(Error::NumericOutOfRange("floating point overflow"));
  }
  if narrow == 0.0 && wide != 0.0 {
    return Err(Error::NumericOutOfRange("floating point underflow"));
  }
  Ok(narrow)
}
