//! One slice of the scalar operator kernel.

use core::str::{self, FromStr};
use std::borrow::Cow;

use anydb_base::{Datum, SqlDecimal};
use anydb_spi_type::SqlType;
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

/// Extracts raw bytes from a `bytea` datum.
pub(crate) fn as_bytea<'a>(datum: Datum<'a>) -> Result<&'a [u8]> {
  match datum {
    Datum::Bytea(value) => Ok(value),
    other => Err(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "bytea",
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

/// Binary float target used by text parsing and numeric conversion.
trait FloatTarget: Copy {
  const TYPE_NAME: &'static str;

  fn parse_text(text: &str) -> Option<Self>;
  fn is_infinite(self) -> bool;
  fn is_nan(self) -> bool;
  fn is_zero(self) -> bool;
}

impl FloatTarget for f32 {
  const TYPE_NAME: &'static str = "real";

  fn parse_text(text: &str) -> Option<Self> {
    text.parse().ok()
  }

  fn is_infinite(self) -> bool {
    f32::is_infinite(self)
  }

  fn is_nan(self) -> bool {
    f32::is_nan(self)
  }

  fn is_zero(self) -> bool {
    self == 0.0
  }
}

impl FloatTarget for f64 {
  const TYPE_NAME: &'static str = "double precision";

  fn parse_text(text: &str) -> Option<Self> {
    text.parse().ok()
  }

  fn is_infinite(self) -> bool {
    f64::is_infinite(self)
  }

  fn is_nan(self) -> bool {
    f64::is_nan(self)
  }

  fn is_zero(self) -> bool {
    self == 0.0
  }
}

/// Whether a literal explicitly names `NaN` or an infinity.
fn is_special_float_text(text: &str) -> bool {
  let body = text
    .strip_prefix('+')
    .or_else(|| text.strip_prefix('-'))
    .unwrap_or(text);
  body.eq_ignore_ascii_case("nan")
    || body.eq_ignore_ascii_case("inf")
    || body.eq_ignore_ascii_case("infinity")
}

/// Whether a numeric literal has a nonzero significand digit.
fn mantissa_has_nonzero_digit(text: &str) -> bool {
  let mantissa = text.split(['e', 'E']).next().unwrap_or(text);
  mantissa.bytes().any(|byte| matches!(byte, b'1'..=b'9'))
}

/// Builds the invalid-text error for one float target.
fn invalid_float_text<T: FloatTarget>(raw: &str) -> Error {
  Error::InvalidText(Box::new(InvalidTextData {
    ty: T::TYPE_NAME,
    value: String::from(raw),
  }))
}

/// Parses text directly at the target precision, rejecting finite overflow
/// and underflow while keeping explicit NaN and infinity literals.
fn parse_float_text<T: FloatTarget>(raw: &str) -> Result<T> {
  let trimmed = raw.trim();
  let value = T::parse_text(trimmed).ok_or_else(|| invalid_float_text::<T>(trimmed))?;
  if is_special_float_text(trimmed) {
    return Ok(value);
  }
  if value.is_nan() {
    return Err(invalid_float_text::<T>(trimmed));
  }
  if value.is_infinite() {
    return Err(Error::NumericOutOfRange("floating point overflow"));
  }
  if value.is_zero() && mantissa_has_nonzero_digit(trimmed) {
    return Err(Error::NumericOutOfRange("floating point underflow"));
  }
  Ok(value)
}

/// Converts a finite decimal to `f64` with overflow and underflow checks.
fn numeric_to_f64_checked(value: &SqlDecimal) -> Result<f64> {
  if value.is_nan() {
    return Ok(f64::NAN);
  }
  if value.is_infinite() {
    return Ok(if value.is_negative() {
      f64::NEG_INFINITY
    } else {
      f64::INFINITY
    });
  }
  let wide = value
    .to_f64_lossy()
    .ok_or(Error::NumericOutOfRange("floating point conversion"))?;
  if wide.is_infinite() {
    return Err(Error::NumericOutOfRange("floating point overflow"));
  }
  if wide == 0.0 && !value.is_zero() {
    return Err(Error::NumericOutOfRange("floating point underflow"));
  }
  Ok(wide)
}

/// Converts a finite decimal directly to `f32` without an `f64` round trip.
fn numeric_to_f32_checked(value: &SqlDecimal) -> Result<f32> {
  if value.is_nan() {
    return Ok(f32::NAN);
  }
  if value.is_infinite() {
    return Ok(if value.is_negative() {
      f32::NEG_INFINITY
    } else {
      f32::INFINITY
    });
  }
  let mut text = Vec::new();
  value.write_text_bytes(&mut text);
  let text =
    str::from_utf8(&text).map_err(|_| Error::NumericInvalid("floating point conversion"))?;
  parse_float_text::<f32>(text)
}

/// Narrows an `f64` to `f32`, rejecting finite overflow and underflow.
fn narrow_f64_to_f32(value: f64) -> Result<f32> {
  let narrow = value as f32;
  if narrow.is_infinite() && value.is_finite() {
    return Err(Error::NumericOutOfRange("floating point overflow"));
  }
  if narrow == 0.0 && value != 0.0 {
    return Err(Error::NumericOutOfRange("floating point underflow"));
  }
  Ok(narrow)
}

/// Casts a numeric or text datum to `f64`.
pub(crate) fn cast_to_f64(datum: Datum<'_>) -> Result<f64> {
  match datum {
    Datum::Text(raw) => parse_float_text::<f64>(raw),
    Datum::Numeric(value) => numeric_to_f64_checked(value),
    other => numeric_as_f64(other),
  }
}

/// Casts to `float4` at its own precision, rejecting overflow and underflow.
pub(crate) fn cast_to_f32(value: Datum<'_>) -> Result<f32> {
  match value {
    Datum::Text(raw) => parse_float_text::<f32>(raw),
    Datum::Numeric(value) => numeric_to_f32_checked(value),
    Datum::Float4(value) => Ok(value),
    Datum::Float8(value) => narrow_f64_to_f32(value),
    other => narrow_f64_to_f32(numeric_as_f64(other)?),
  }
}
