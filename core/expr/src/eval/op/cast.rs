//! One slice of the scalar operator kernel.

use core::{
  iter::repeat_n,
  str::{FromStr, from_utf8},
};
use std::net::{Ipv4Addr, Ipv6Addr};

use anydb_base::{
  Datum, JsonbDoc, JsonbRef, SqlArrayBuilder, SqlDecimal, SqlType, parse_array_text,
};
use anydb_fts_core::{TsConfig, parse_or_tokenize_vector, to_tsquery};
use anydb_int::{ExtInt, ExtIntError, Int128 as Ext128, Uint128 as ExtU128};
use ipnet::IpNet;
use uuid::Uuid;

use super::{super::EvalCtx, *};
use crate::{
  cast::{CastContext, cast_kind},
  error::{Error, Result},
  text,
};

/// Casts a value to `to`.
pub(crate) fn cast_value<'a>(
  value: Datum<'a>,
  to: SqlType,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  cast_value_mod(value, to, -1, ctx)
}

/// Casts a value to `to` under an optional type modifier such as `bit(8)`.
pub(crate) fn cast_value_mod<'a>(
  value: Datum<'a>,
  to: SqlType,
  type_mod: i32,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  if value.is_null() {
    return Ok(Datum::Null);
  }
  // `Datum::Array` reports the generic `anyarray` tag; resolve the concrete
  // array type from the element tag so the element pair drives the matrix.
  let from = match value {
    Datum::Array(arr) => arr.elem_type().array_of(),
    other => other.sql_type().ok_or(Error::InvalidCast {
      from: "null",
      to: to.name(),
    })?,
  };
  // Validate the source/target pair before the bit renderer runs, so a float,
  // boolean or date cannot be turned into a bit mask behind the matrix.
  if from != to && !cast_kind(from, to).allows(CastContext::Explicit) {
    return Err(Error::InvalidCast {
      from: from.name(),
      to: to.name(),
    });
  }
  if matches!(to, SqlType::Bit | SqlType::VarBit) {
    return cast_to_bit(value, to, type_mod, ctx);
  }
  if matches!(from, SqlType::Bit | SqlType::VarBit) && to.is_integer() {
    return cast_bit_to_integer(value, to);
  }
  if from == to {
    return Ok(value);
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
    // The multi-engine spellings share the PostgreSQL storage classes.
    SqlType::Float4 | SqlType::BinaryFloat => Ok(Datum::Float4(cast_to_f32(value)?)),
    SqlType::Float8 | SqlType::BinaryDouble => Ok(Datum::Float8(cast_to_f64(value)?)),
    SqlType::Numeric => Ok(Datum::Numeric(ctx.alloc_numeric(to_numeric(value)?))),
    SqlType::Bool => cast_to_bool(value),
    SqlType::Text
    | SqlType::Varchar
    | SqlType::Bpchar
    | SqlType::Char
    | SqlType::Name
    | SqlType::Cstring
    | SqlType::Clob => {
      let rendered = text::datum_to_text(value).ok_or(Error::InvalidCast {
        from: from.name(),
        to: to.name(),
      })?;
      Ok(Datum::Text(ctx.alloc_text_owned(rendered)))
    }
    SqlType::Bytea | SqlType::Raw | SqlType::Blob => cast_to_bytea(value, ctx),
    SqlType::Set64 => cast_to_integer(value, SqlType::Uint8),
    // `xid` and `cid` are 32-bit unsigned identifiers with no dedicated
    // `Datum` payload; they convert exactly like `u32`.
    SqlType::Xid | SqlType::Cid => cast_to_integer(value, SqlType::Uint4),
    SqlType::Uuid => cast_to_uuid(value),
    SqlType::Json | SqlType::Jsonb => cast_to_json(value, to, ctx),
    SqlType::Interval => cast_to_interval(value),
    SqlType::Inet | SqlType::Cidr => cast_to_inet(value),
    SqlType::Vector => cast_to_vector(value, ctx),
    SqlType::Date => cast_to_date(value),
    SqlType::Time => cast_to_time(value),
    SqlType::TimeTz => cast_to_time_tz(value),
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
      Ok(Datum::Text(ctx.alloc_text_owned(rendered)))
    }
    SqlType::TsQuery => {
      let Datum::Text(raw) = value else {
        return Err(Error::InvalidCast {
          from: from.name(),
          to: to.name(),
        });
      };
      let rendered = to_tsquery(raw, TsConfig::Auto)?.to_string();
      Ok(Datum::Text(ctx.alloc_text_owned(rendered)))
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
pub(crate) fn cast_to_array<'a>(
  value: Datum<'a>,
  to: SqlType,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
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
        SqlArrayBuilder::with_dim_li(elem_ty, &dim_li, &lbound_li, arr.has_null(), 0)?;
      for index in 0..arr.len() {
        if arr.is_null(index) {
          builder.push_null()?;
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
        SqlArrayBuilder::with_dim_li(elem_ty, &parsed.dim_li, &parsed.lbound_li, has_null, 0)?;
      for item in parsed.item_li {
        match item {
          None => builder.push_null()?,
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
pub(crate) fn store_array<'a>(builder: SqlArrayBuilder, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let built = builder.finish()?;
  let stored = ctx
    .alloc_array(built.as_bytes())
    .ok_or(Error::InvalidArgument("corrupt array literal"))?;
  Ok(Datum::Array(stored))
}

/// Casts a value to `bit`/`varbit` text representation.
///
/// Bit values are stored as `'0'`/`'1'` text. Integer sources are reduced to
/// their two's-complement low `n` bits, so `5::bit(8)` is `00000101` and
/// `-1::bit(4)` is `1111`. Without a modifier `bit` defaults to one bit while
/// `varbit` keeps the minimal representation.
fn cast_to_bit<'a>(
  value: Datum<'a>,
  to: SqlType,
  type_mod: i32,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let width = bit_width_of(type_mod, to);
  match value {
    Datum::Text(text) => {
      if text.is_empty() || !text.bytes().all(|byte| matches!(byte, b'0' | b'1')) {
        return Err(Error::InvalidCast {
          from: "text",
          to: to.name(),
        });
      }
      let rendered = fit_bit_text(text, to, width)?;
      Ok(Datum::Text(ctx.alloc_text_owned(rendered)))
    }
    other => {
      let Datum::Int8(number) = cast_to_integer(other, SqlType::Int8)? else {
        return Err(Error::InvalidCast {
          from: type_name(other),
          to: to.name(),
        });
      };
      let width = match width {
        Some(width) => width,
        None => minimal_bit_width(number),
      };
      Ok(Datum::Text(
        ctx.alloc_text_owned(bit_pattern(number, width)),
      ))
    }
  }
}

/// Fixed width requested by a `bit`/`varbit` modifier.
fn bit_width_of(type_mod: i32, to: SqlType) -> Option<usize> {
  match type_mod {
    width if width > 0 => Some(width as usize),
    _ if to == SqlType::Bit => Some(1),
    _ => None,
  }
}

/// Applies PostgreSQL's right zero padding and truncation to a bit string.
///
/// Both `bit(n)` and `varbit(n)` drop excess bits on the right, but only
/// `bit(n)` zero-pads a shorter value to the declared width.
fn fit_bit_text(text: &str, to: SqlType, width: Option<usize>) -> Result<String> {
  let Some(width) = width else {
    return Ok(String::from(text));
  };
  let len = text.len();
  if len == width {
    return Ok(String::from(text));
  }
  if len > width {
    return Ok(String::from(&text[..width]));
  }
  if to == SqlType::VarBit {
    return Ok(String::from(text));
  }
  let mut out = String::with_capacity(width);
  out.push_str(text);
  out.extend(repeat_n('0', width - len));
  Ok(out)
}

/// Width of the minimal two's-complement spelling of one integer.
fn minimal_bit_width(value: i64) -> usize {
  if value < 0 {
    64
  } else {
    (64 - (value as u64).leading_zeros()).max(1) as usize
  }
}

/// Renders the low `width` bits of one integer, most significant first.
fn bit_pattern(value: i64, width: usize) -> String {
  let raw = value as u128;
  let width = width.min(128);
  let mut out = String::with_capacity(width);
  for shift in (0..width).rev() {
    out.push(if (raw >> shift) & 1 == 1 { '1' } else { '0' });
  }
  out
}

/// Parses a `bit`/`varbit` text value as an unsigned binary integer.
fn cast_bit_to_integer(value: Datum<'_>, to: SqlType) -> Result<Datum<'static>> {
  let Datum::Text(text) = value else {
    return Err(Error::InvalidCast {
      from: type_name(value),
      to: to.name(),
    });
  };
  let mut acc = 0_u128;
  for byte in text.bytes() {
    if !matches!(byte, b'0' | b'1') {
      return Err(Error::InvalidCast {
        from: "bit",
        to: to.name(),
      });
    }
    acc = acc
      .checked_mul(2)
      .and_then(|value| value.checked_add(u128::from(byte == b'1')))
      .ok_or_else(out_of_range)?;
  }
  // A bit string wider than the target cannot be represented.
  if let Some(width) = signed_width(to).or_else(|| unsigned_width(to))
    && u32::try_from(text.len()).is_ok_and(|len| len > width)
  {
    return Err(out_of_range());
  }
  if matches!(
    to,
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Uint128
  ) {
    return unsigned_datum(to, acc);
  }
  // A value exactly as wide as the signed target is a two's-complement
  // pattern, so a set most significant bit yields a negative value.
  let len = u32::try_from(text.len()).ok();
  let value = match signed_width(to) {
    Some(width) if len == Some(width) => {
      if width == 128 {
        acc as i128
      } else if (acc >> (width - 1)) & 1 == 1 {
        (acc | (!0_u128 << width)) as i128
      } else {
        acc as i128
      }
    }
    _ => i128::try_from(acc).map_err(|_| out_of_range())?,
  };
  signed_datum(to, value)
}

/// Casts to an integer target.
pub(crate) fn cast_to_integer(value: Datum<'_>, to: SqlType) -> Result<Datum<'static>> {
  if let Datum::Text(raw) = value {
    return parse_integer(raw, to);
  }
  if let Datum::Bool(flag) = value {
    let number = if flag { 1_i128 } else { 0 };
    if matches!(
      to,
      SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Uint128
    ) {
      return unsigned_datum(to, number as u128);
    }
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
      Datum::Uint128(v) => v.get(),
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
    Datum::Uint128(v) => i128::try_from(v.get()).map_err(|_| out_of_range())?,
    Datum::Oid(v) => i128::from(v),
    other => signed_value(other).ok_or_else(out_of_range)?,
  };
  signed_datum(to, number)
}

/// PostgreSQL display name of one integer target width.
pub(crate) const fn integer_type_name(to: SqlType) -> &'static str {
  match to {
    SqlType::Int1 | SqlType::Uint1 => "smallint",
    SqlType::Int2 | SqlType::Uint2 => "smallint",
    SqlType::Int8 | SqlType::Uint8 => "bigint",
    SqlType::Int128 | SqlType::Uint128 => "numeric",
    _ => "integer",
  }
}

/// Maps an integer parse failure to PostgreSQL's text-representation error.
pub(crate) fn integer_text_error(error: anydb_int::ExtIntError, raw: &str, to: SqlType) -> Error {
  match error {
    ExtIntError::InvalidInput => Error::InvalidText {
      ty: integer_type_name(to),
      value: String::from(raw.trim()),
    },
    other => Error::from(other),
  }
}

/// Parses integer text for a target width.
pub(crate) fn parse_integer(raw: &str, to: SqlType) -> Result<Datum<'static>> {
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
pub(crate) fn float_to_i128(value: f64) -> Result<i128> {
  let rounded = value.round();
  // `i128::MAX as f64` rounds to 2^127, so the exclusive bound is the exact
  // magnitude of `i128::MIN`; otherwise `2^127` would saturate silently.
  if !rounded.is_finite() || rounded < i128::MIN as f64 || rounded >= -(i128::MIN as f64) {
    return Err(out_of_range());
  }
  Ok(rounded as i128)
}

/// Rounds a float to `u128`.
pub(crate) fn float_to_u128(value: f64) -> Result<u128> {
  let rounded = value.round();
  // `u128::MAX as f64` rounds to 2^128; `exp2(128.0)` is exact in IEEE-754.
  if !rounded.is_finite() || rounded < 0.0 || rounded >= 128.0_f64.exp2() {
    return Err(out_of_range());
  }
  Ok(rounded as u128)
}

/// Rounds a `numeric` to the nearest `i128`, half away from zero.
///
/// PostgreSQL rounds when casting `numeric` to an integer, so `1.5::int` is
/// `2` and `-1.5::int` is `-2`.
pub(crate) fn numeric_to_i128(value: &SqlDecimal) -> Result<i128> {
  if !value.is_finite() {
    return Err(Error::NumericOutOfRange("numeric is not finite"));
  }
  value
    .round(0)
    .to_i128_trunc()
    .ok_or_else(|| Error::NumericOutOfRange("numeric to integer"))
}

/// Rounds a `numeric` to the nearest `u128`, preserving values above `i128::MAX`.
pub(crate) fn numeric_to_u128(value: &SqlDecimal) -> Result<u128> {
  if !value.is_finite() {
    return Err(Error::NumericOutOfRange("numeric is not finite"));
  }
  value
    .round(0)
    .to_u128_trunc()
    .ok_or_else(|| Error::NumericOutOfRange("numeric to integer"))
}

/// Parses `[x,y,z]` text into a normalized finite `vector` inside `ctx`.
pub(crate) fn cast_to_vector<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  match value {
    Datum::Vector(raw) => {
      let mut out = Vec::with_capacity(raw.len());
      for &item in raw {
        if !item.is_finite() {
          return Err(Error::InvalidArgument("vector element must be finite"));
        }
        out.push(if item == 0.0 { 0.0 } else { item });
      }
      Ok(Datum::Vector(ctx.alloc_vector_owned(out)))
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
      Ok(Datum::Vector(ctx.alloc_vector_owned(out)))
    }
    other => Err(Error::TypeMismatch {
      expected: "vector",
      actual: type_name(other),
    }),
  }
}

/// Parses PostgreSQL boolean text without allocating a lowercased copy.
pub(crate) fn parse_bool_text(raw: &str) -> Option<bool> {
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
pub(crate) fn cast_to_bool(value: Datum<'_>) -> Result<Datum<'static>> {
  let flag = match value {
    Datum::Bool(flag) => flag,
    Datum::Int1(v) => v != 0,
    Datum::Int2(v) => v != 0,
    Datum::Int4(v) => v != 0,
    Datum::Int8(v) => v != 0,
    Datum::Int128(v) => v.get() != 0,
    Datum::Uint1(v) => v != 0,
    Datum::Uint2(v) => v != 0,
    Datum::Uint4(v) => v != 0,
    Datum::Uint8(v) => v != 0,
    Datum::Uint128(v) => v.get() != 0,
    Datum::Numeric(value) => !value.is_zero(),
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
pub(crate) fn cast_to_bytea<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  match value {
    Datum::Bytea(raw) => Ok(Datum::Bytea(raw)),
    Datum::Text(raw) => {
      let raw = text::bytea_decode(raw).ok_or_else(|| Error::InvalidText {
        ty: "bytea",
        value: String::from(raw),
      })?;
      Ok(Datum::Bytea(ctx.alloc_raw_owned(raw)))
    }
    Datum::Uuid(value) => Ok(Datum::Bytea(ctx.alloc_raw(value.as_bytes()))),
    other => Err(Error::TypeMismatch {
      expected: "bytea",
      actual: type_name(other),
    }),
  }
}

/// Casts to `uuid`.
pub(crate) fn cast_to_uuid(value: Datum<'_>) -> Result<Datum<'static>> {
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
pub(crate) fn cast_to_json<'a>(
  value: Datum<'a>,
  to: SqlType,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  match (to, value) {
    (SqlType::Jsonb, Datum::Jsonb(raw)) => {
      if JsonbRef::from_bytes(raw).is_some() {
        return Ok(Datum::Jsonb(raw));
      }
      let doc = JsonbDoc::from_json_bytes(raw).map_err(|_| Error::Json("malformed document"))?;
      Ok(Datum::Jsonb(ctx.alloc_raw_owned(doc.into_bytes().into())))
    }
    (SqlType::Jsonb, Datum::Text(raw)) => {
      let doc = JsonbDoc::from_json_str(raw).map_err(|_| Error::Json("malformed document"))?;
      Ok(Datum::Jsonb(ctx.alloc_raw_owned(doc.into_bytes().into())))
    }
    (_, Datum::Text(raw)) => {
      sonic_rs::from_str::<sonic_rs::Value>(raw).map_err(|_| Error::Json("malformed document"))?;
      Ok(Datum::Text(raw))
    }
    (_, Datum::Jsonb(raw)) => {
      if let Some(jb) = JsonbRef::from_bytes(raw) {
        let mut out = Vec::with_capacity(raw.len());
        jb.write_json(&mut out);
        let text = String::from_utf8(out).map_err(|_| Error::Json("malformed document"))?;
        Ok(Datum::Text(ctx.alloc_text_owned(text)))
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

pub(crate) fn cast_to_interval(value: Datum<'_>) -> Result<Datum<'static>> {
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

/// Parses PostgreSQL `inet` text, where a bare address implies a host prefix.
pub(crate) fn parse_inet_text(raw: &str) -> Option<IpNet> {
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
pub(crate) fn cast_to_inet(value: Datum<'_>) -> Result<Datum<'static>> {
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

/// Converts a datum to the numeric payload that backs `money`.
///
/// Money values are modelled as fixed-precision numerics, so integer, float
/// and numeric inputs convert exactly like `numeric`, while text accepts the
/// PostgreSQL money spellings (`$1,234.56`, `(1,234.56)`, `-$1.00`).
pub(crate) fn to_money(datum: Datum<'_>) -> Result<SqlDecimal> {
  match datum {
    Datum::Text(raw) => parse_money_text(raw),
    other => to_numeric(other),
  }
}

/// Parses one PostgreSQL `money` input literal.
pub(crate) fn parse_money_text(raw: &str) -> Result<SqlDecimal> {
  let mut text = raw.trim_ascii();
  let mut negative = false;
  if let Some(inner) = text
    .strip_prefix('(')
    .and_then(|rest| rest.strip_suffix(')'))
  {
    negative = true;
    text = inner.trim_ascii();
  }
  let mut digit_text = String::with_capacity(text.len() + 1);
  let mut seen_digit = false;
  let mut seen_sign = false;
  for ch in text.chars() {
    match ch {
      '$' | ',' | '_' | ' ' => {}
      '-' | '+' if !seen_digit && !seen_sign => {
        seen_sign = true;
        if ch == '-' {
          negative = !negative;
        }
      }
      // A second sign or an interior sign is not a money literal.
      '-' | '+' => {
        return Err(Error::InvalidText {
          ty: "money",
          value: String::from(raw.trim()),
        });
      }
      other => {
        seen_digit = true;
        digit_text.push(other);
      }
    }
  }
  if negative {
    digit_text.insert(0, '-');
  }
  SqlDecimal::from_str(&digit_text).map_err(|_| Error::InvalidText {
    ty: "money",
    value: String::from(raw.trim()),
  })
}
