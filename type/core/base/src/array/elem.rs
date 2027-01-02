//! Element encoding, decoding and PostgreSQL comparison semantics.

mod text_fmt;

use core::{cmp::Ordering, str::from_utf8};

use anydb_hash::Hash16;
use anydb_spi_type::{BitRef, SqlType, TsQueryRef, TsVectorRef, bit_cmp};
use jiff::Timestamp;
use text_fmt::cmp_vector;
pub(super) use text_fmt::write_fixed_elem_text;
use uuid::Uuid;

use super::temporal::interval_cmp_micro;
use crate::{
  datum::{
    Datum, MAX_TZ_OFFSET_SEC, MICRO_PER_DAY, OwnedDatum, SqlInterval, decode_inet_bytes,
    encode_inet_bytes, inet_cmp, timetz_cmp, timetz_utc,
  },
  error::Error,
  json::{JsonbDoc, JsonbRef},
  numeric::{CompactI128, CompactU128, SqlDecimal},
};

/// Fixed byte width of `ty` when stored directly in a packed [`SqlArray`](super::SqlArray).
#[inline]
#[must_use]
pub const fn fixed_elem_width(ty: SqlType) -> Option<usize> {
  match ty {
    SqlType::Bool | SqlType::Int1 | SqlType::Uint1 => Some(1),
    SqlType::Int2 | SqlType::Uint2 | SqlType::Year => Some(2),
    SqlType::Int4
    | SqlType::Uint4
    | SqlType::Xid
    | SqlType::Cid
    | SqlType::Float4
    | SqlType::BinaryFloat
    | SqlType::Date
    | SqlType::Oid
    | SqlType::Regclass
    | SqlType::Regtype
    | SqlType::Regproc
    | SqlType::Regnamespace
    | SqlType::Regrole => Some(4),
    SqlType::Int8
    | SqlType::Uint8
    | SqlType::PgLsn
    | SqlType::Float8
    | SqlType::Set64
    | SqlType::BinaryDouble
    | SqlType::Timestamp
    | SqlType::TimestampTz
    | SqlType::Time => Some(8),
    SqlType::MacAddr => Some(6),
    SqlType::MacAddr8 => Some(8),
    SqlType::TimeTz => Some(12),
    SqlType::Int128 | SqlType::Uint128 | SqlType::Uuid | SqlType::Hash16 | SqlType::Interval => {
      Some(16)
    }
    SqlType::Hash32 => Some(32),
    _ => None,
  }
}

/// Whether `ty` stores a UTF-8 text-compatible payload in a packed [`SqlArray`](super::SqlArray).
#[inline]
#[must_use]
pub const fn is_text_like_elem(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Name
      | SqlType::Char
      | SqlType::Cstring
      | SqlType::Unknown
      | SqlType::Clob
      | SqlType::Json
      | SqlType::Citext
      | SqlType::Hstore
  )
}

/// Whether `ty` stores an opaque byte string in the varlen payload.
#[inline]
pub(super) const fn is_bytea_like_elem(ty: SqlType) -> bool {
  matches!(ty, SqlType::Bytea | SqlType::Raw | SqlType::Blob)
}

/// Whether `ty` may occupy the varlen element layout.
///
/// The whitelist is explicit so pseudo types (`void`, `trigger`, `any*`) and
/// array type ids cannot silently degrade into an opaque byte string.
#[inline]
pub(super) const fn is_valid_varlen_elem(ty: SqlType) -> bool {
  is_text_like_elem(ty)
    || is_bytea_like_elem(ty)
    || matches!(
      ty,
      SqlType::Numeric
        | SqlType::Inet
        | SqlType::Cidr
        | SqlType::Jsonb
        | SqlType::Vector
        | SqlType::Bit
        | SqlType::VarBit
        | SqlType::TsVector
        | SqlType::TsQuery
    )
}

#[inline]
pub(super) const fn is_byte_comparable(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Bool
      | SqlType::Int1
      | SqlType::Uint1
      | SqlType::Int2
      | SqlType::Uint2
      | SqlType::Int4
      | SqlType::Uint4
      | SqlType::Xid
      | SqlType::Cid
      | SqlType::Int8
      | SqlType::Uint8
      | SqlType::Int128
      | SqlType::Uint128
      | SqlType::Oid
      | SqlType::Regclass
      | SqlType::Regtype
      | SqlType::Regproc
      | SqlType::Regnamespace
      | SqlType::Regrole
      | SqlType::PgLsn
      | SqlType::Year
      | SqlType::Set64
      | SqlType::Date
      | SqlType::Time
      | SqlType::Timestamp
      | SqlType::TimestampTz
      | SqlType::Uuid
      | SqlType::Hash16
      | SqlType::Hash32
      | SqlType::Text
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Clob
      | SqlType::Hstore
      | SqlType::Json
      | SqlType::Bytea
      | SqlType::Raw
      | SqlType::Blob
      | SqlType::Name
      | SqlType::Char
      | SqlType::Cstring
      | SqlType::Unknown
      | SqlType::VarBit
      | SqlType::Bit
      | SqlType::MacAddr
      | SqlType::MacAddr8
      | SqlType::TsVector
      | SqlType::TsQuery
  )
}

pub(super) fn encode_fixed_datum(
  ty: SqlType,
  datum: Datum<'_>,
  dst: &mut [u8],
) -> Result<(), Error> {
  match (ty, datum) {
    (SqlType::Bool, Datum::Bool(v)) => dst[0] = u8::from(v),
    (SqlType::Int1, Datum::Int1(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Uint1, Datum::Uint1(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Int2 | SqlType::Year, Datum::Int2(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Uint2, Datum::Uint2(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Int4, Datum::Int4(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Uint4 | SqlType::Xid | SqlType::Cid, Datum::Uint4(v)) => {
      dst.copy_from_slice(&v.to_le_bytes());
    }
    (SqlType::Oid, Datum::Oid(v) | Datum::Uint4(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (
      SqlType::Regclass
      | SqlType::Regtype
      | SqlType::Regproc
      | SqlType::Regnamespace
      | SqlType::Regrole,
      Datum::Oid(v) | Datum::Uint4(v),
    ) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Float4 | SqlType::BinaryFloat, Datum::Float4(v)) => {
      dst.copy_from_slice(&v.to_le_bytes());
    }
    (SqlType::Date, Datum::Date(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Int8, Datum::Int8(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Uint8 | SqlType::PgLsn | SqlType::Set64, Datum::Uint8(v)) => {
      dst.copy_from_slice(&v.to_le_bytes());
    }
    (SqlType::Float8 | SqlType::BinaryDouble, Datum::Float8(v)) => {
      dst.copy_from_slice(&v.to_le_bytes());
    }
    (SqlType::Time, Datum::Time(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Timestamp | SqlType::TimestampTz, Datum::Timestamp(v)) => {
      dst.copy_from_slice(&v.as_microsecond().to_le_bytes());
    }
    (SqlType::TimeTz, Datum::TimeTz(micro, offset)) => {
      dst[..8].copy_from_slice(&micro.to_le_bytes());
      dst[8..12].copy_from_slice(&offset.to_le_bytes());
    }
    (SqlType::Int128, Datum::Int128(v)) => dst.copy_from_slice(&v.get().to_le_bytes()),
    (SqlType::Uint128, Datum::Uint128(v)) => dst.copy_from_slice(&v.get().to_le_bytes()),
    (SqlType::Uuid, Datum::Uuid(v)) => dst.copy_from_slice(v.as_bytes()),
    (SqlType::Hash16, Datum::Hash16(v)) => dst.copy_from_slice(v.as_bytes()),
    (SqlType::Hash32, Datum::Hash32(v)) => dst.copy_from_slice(v),
    (SqlType::Interval, Datum::Interval(v)) => {
      dst[..4].copy_from_slice(&v.month.to_le_bytes());
      dst[4..8].copy_from_slice(&v.day.to_le_bytes());
      dst[8..16].copy_from_slice(&v.micro.to_le_bytes());
    }
    (SqlType::MacAddr, Datum::MacAddr(v)) => dst.copy_from_slice(&v),
    (SqlType::MacAddr8, Datum::MacAddr8(v)) => dst.copy_from_slice(&v),
    _ => return Err(Error::DatumType),
  }
  Ok(())
}

pub(super) fn decode_zero_copy_elem<'a>(ty: SqlType, slice: &'a [u8]) -> Option<Datum<'a>> {
  match ty {
    SqlType::Bool => match slice {
      [0] => Some(Datum::Bool(false)),
      [1] => Some(Datum::Bool(true)),
      _ => None,
    },
    SqlType::Int1 => slice.first().map(|&b| Datum::Int1(b as i8)),
    SqlType::Uint1 => slice.first().map(|&b| Datum::Uint1(b)),
    SqlType::Int2 | SqlType::Year => Some(Datum::Int2(i16::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Uint2 => Some(Datum::Uint2(u16::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Int4 => Some(Datum::Int4(i32::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Uint4 | SqlType::Xid | SqlType::Cid => {
      Some(Datum::Uint4(u32::from_le_bytes(slice.try_into().ok()?)))
    }
    SqlType::Oid => Some(Datum::Oid(u32::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Regclass
    | SqlType::Regtype
    | SqlType::Regproc
    | SqlType::Regnamespace
    | SqlType::Regrole => Some(Datum::Oid(u32::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Float4 | SqlType::BinaryFloat => {
      Some(Datum::Float4(f32::from_le_bytes(slice.try_into().ok()?)))
    }
    SqlType::Date => Some(Datum::Date(i32::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Int8 => Some(Datum::Int8(i64::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Uint8 | SqlType::PgLsn | SqlType::Set64 => {
      Some(Datum::Uint8(u64::from_le_bytes(slice.try_into().ok()?)))
    }
    SqlType::Float8 | SqlType::BinaryDouble => {
      Some(Datum::Float8(f64::from_le_bytes(slice.try_into().ok()?)))
    }
    SqlType::Time => {
      let micro = i64::from_le_bytes(slice.try_into().ok()?);
      (0..=MICRO_PER_DAY)
        .contains(&micro)
        .then_some(Datum::Time(micro))
    }
    SqlType::Timestamp | SqlType::TimestampTz => {
      let micro = i64::from_le_bytes(slice.try_into().ok()?);
      Timestamp::from_microsecond(micro)
        .ok()
        .map(Datum::Timestamp)
    }
    SqlType::TimeTz => {
      let (micro, offset) = decode_time_tz(slice)?;
      Some(Datum::TimeTz(micro, offset))
    }
    SqlType::Int128 => Some(Datum::Int128(CompactI128::new(i128::from_le_bytes(
      slice.try_into().ok()?,
    )))),
    SqlType::Uint128 => Some(Datum::Uint128(CompactU128::new(u128::from_le_bytes(
      slice.try_into().ok()?,
    )))),
    SqlType::Uuid => Some(Datum::Uuid(Uuid::from_slice(slice).ok()?)),
    SqlType::Hash16 => Some(Datum::Hash16(Hash16::from_slice(slice).ok()?)),
    SqlType::Hash32 => Some(Datum::Hash32(slice.try_into().ok()?)),
    SqlType::Interval => {
      let month = i32::from_le_bytes(slice.get(..4)?.try_into().ok()?);
      let day = i32::from_le_bytes(slice.get(4..8)?.try_into().ok()?);
      let micro = i64::from_le_bytes(slice.get(8..16)?.try_into().ok()?);
      Some(Datum::Interval(SqlInterval { month, day, micro }))
    }
    SqlType::MacAddr => Some(Datum::MacAddr(slice.try_into().ok()?)),
    SqlType::MacAddr8 => Some(Datum::MacAddr8(slice.try_into().ok()?)),
    SqlType::Bit | SqlType::VarBit => BitRef::from_wire(slice).ok().map(Datum::Bit),
    SqlType::TsVector => TsVectorRef::from_wire(slice).ok().map(Datum::TsVector),
    SqlType::TsQuery => TsQueryRef::from_wire(slice).ok().map(Datum::TsQuery),
    // Reject malformed JSONB instead of disguising it as an empty array.
    SqlType::Jsonb => JsonbRef::from_bytes(slice).map(Datum::Jsonb),
    _ if is_bytea_like_elem(ty) => Some(Datum::Bytea(slice)),
    _ if is_text_like_elem(ty) => from_utf8(slice).ok().map(Datum::Text),
    _ => None,
  }
}

pub(super) fn decode_owned_varlen_elem(ty: SqlType, slice: &[u8]) -> Option<OwnedDatum> {
  match ty {
    SqlType::Numeric => {
      let text = from_utf8(slice).ok()?;
      text.parse::<SqlDecimal>().ok().map(OwnedDatum::Numeric)
    }
    SqlType::Inet | SqlType::Cidr => decode_inet_bytes(slice).map(OwnedDatum::Inet),
    SqlType::Vector => {
      if !slice.len().is_multiple_of(4) {
        return None;
      }
      let mut out = Vec::with_capacity(slice.len() / 4);
      for chunk in slice.as_chunks::<4>().0 {
        out.push(f32::from_le_bytes(*chunk));
      }
      Some(OwnedDatum::Vector(out))
    }
    // Reject malformed JSONB instead of disguising it as an empty array.
    SqlType::Jsonb => {
      JsonbRef::from_bytes(slice).map(|view| OwnedDatum::Jsonb(JsonbDoc::from_ref(&view)))
    }
    // Fixed, text-like and byte-like elements are decoded zero-copy; anything
    // else is an invalid element type rather than an opaque byte string.
    _ => None,
  }
}

/// Decodes `timetz` bytes into microseconds (`0..=MICRO_PER_DAY`) and east UTC offset (`±15:59:59`).
pub(super) fn decode_time_tz(raw: &[u8]) -> Option<(i64, i32)> {
  let micro = i64::from_le_bytes(raw.get(..8)?.try_into().ok()?);
  let offset = i32::from_le_bytes(raw.get(8..12)?.try_into().ok()?);
  if !(0..=MICRO_PER_DAY).contains(&micro)
    || !(-MAX_TZ_OFFSET_SEC..=MAX_TZ_OFFSET_SEC).contains(&offset)
  {
    return None;
  }
  Some((micro, offset))
}

/// Canonical equality key for one element, or `None` when the datum kind does
/// not match the declared element type.
pub(super) fn set_key_of_elem(ty: SqlType, item: &OwnedDatum) -> Option<Vec<u8>> {
  match (ty, item) {
    (SqlType::Numeric, OwnedDatum::Numeric(value)) => Some(value.canonical_key()),
    (SqlType::Inet | SqlType::Cidr, OwnedDatum::Inet(value)) => {
      let mut key = Vec::with_capacity(18);
      encode_inet_bytes(*value, &mut key);
      Some(key)
    }
    (SqlType::Vector, OwnedDatum::Vector(value)) => {
      let mut key = Vec::with_capacity(value.len() * 4);
      for item in value {
        key.extend_from_slice(&normalize_f32(*item).to_le_bytes());
      }
      Some(key)
    }
    (SqlType::Jsonb, OwnedDatum::Jsonb(value)) => {
      let mut key = Vec::with_capacity(value.as_bytes().len());
      value.as_ref().try_write_canonical_json(&mut key).ok()?;
      Some(key)
    }
    (SqlType::Year, OwnedDatum::Int2(value)) => Some(value.to_le_bytes().to_vec()),
    (SqlType::Set64, OwnedDatum::Uint8(value)) => Some(value.to_le_bytes().to_vec()),
    (SqlType::Float4 | SqlType::BinaryFloat, OwnedDatum::Float4(value)) => {
      Some(normalize_f32(*value).to_le_bytes().to_vec())
    }
    (SqlType::Float8 | SqlType::BinaryDouble, OwnedDatum::Float8(value)) => {
      Some(normalize_f64(*value).to_le_bytes().to_vec())
    }
    (SqlType::TimeTz, OwnedDatum::TimeTz(micro, offset)) => {
      let mut key = Vec::with_capacity(20);
      key.extend_from_slice(&timetz_utc(*micro, *offset).to_le_bytes());
      key.extend_from_slice(&offset.to_le_bytes());
      Some(key)
    }
    (SqlType::Interval, OwnedDatum::Interval(value)) => {
      Some(value.cmp_micro().to_le_bytes().to_vec())
    }
    (SqlType::MacAddr, OwnedDatum::MacAddr(value)) => Some(value.to_vec()),
    (SqlType::MacAddr8, OwnedDatum::MacAddr8(value)) => Some(value.to_vec()),
    (SqlType::Hash16, OwnedDatum::Hash16(value)) => Some(value.as_slice().to_vec()),
    (SqlType::Hash32, OwnedDatum::Hash32(value)) => Some(value.as_slice().to_vec()),
    (SqlType::Bit | SqlType::VarBit, OwnedDatum::Bit(value)) => Some(value.as_bytes().to_vec()),
    (SqlType::TsVector, OwnedDatum::TsVector(value)) => Some(value.as_bytes().to_vec()),
    (SqlType::TsQuery, OwnedDatum::TsQuery(value)) => Some(value.as_bytes().to_vec()),
    (SqlType::Citext, OwnedDatum::Text(value)) => Some(value.to_lowercase().into_bytes().to_vec()),
    // Types without a dedicated canonical form (for example `json`, `raw` or
    // `clob`) compare by their stored bytes, so the raw payload is the key.
    (_, OwnedDatum::Text(value)) => Some(value.as_bytes().to_vec()),
    (_, OwnedDatum::Bytea(value)) => Some(value.to_vec()),
    _ => None,
  }
}

/// Collapses both zero signs to `+0.0` and every NaN payload to `f32::NAN`.
#[inline]
const fn normalize_f32(value: f32) -> f32 {
  if value.is_nan() {
    f32::NAN
  } else if value == 0.0 {
    0.0
  } else {
    value
  }
}

/// Collapses both zero signs to `+0.0` and every NaN payload to `f64::NAN`.
#[inline]
const fn normalize_f64(value: f64) -> f64 {
  if value.is_nan() {
    f64::NAN
  } else if value == 0.0 {
    0.0
  } else {
    value
  }
}

/// Compares a raw element slice against a borrowed datum without decoding.
///
/// Returns `None` for a type whose semantics need the owned comparison path.
pub(super) fn raw_matches_datum(ty: SqlType, raw: &[u8], needle: Datum<'_>) -> Option<bool> {
  let matched = match (ty, needle) {
    (_, Datum::Null) => return Some(false),
    (SqlType::Bool, Datum::Bool(value)) => matches!(raw, &[0 | 1]) && (raw[0] == 1) == value,
    (SqlType::Int1, Datum::Int1(value)) => raw.first().is_some_and(|byte| *byte as i8 == value),
    (SqlType::Uint1, Datum::Uint1(value)) => raw.first().is_some_and(|byte| *byte == value),
    (SqlType::Int2 | SqlType::Year, Datum::Int2(value)) => read_le(raw)
      .map(i16::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (SqlType::Uint2, Datum::Uint2(value)) => read_le(raw)
      .map(u16::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (SqlType::Int4, Datum::Int4(value)) => read_le(raw)
      .map(i32::from_le_bytes)
      .is_some_and(|actual| actual == value),
    // A `date` shares the `int4` storage width but never the `int4` value
    // domain, so matching them requires the same datum kind.
    (SqlType::Date, Datum::Date(value)) => read_le(raw)
      .map(i32::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (SqlType::Uint4 | SqlType::Xid | SqlType::Cid, Datum::Uint4(value)) => read_le(raw)
      .map(u32::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (SqlType::Oid, Datum::Oid(value) | Datum::Uint4(value)) => read_le(raw)
      .map(u32::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (
      SqlType::Regclass
      | SqlType::Regtype
      | SqlType::Regproc
      | SqlType::Regnamespace
      | SqlType::Regrole,
      Datum::Oid(value) | Datum::Uint4(value),
    ) => read_le(raw)
      .map(u32::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (SqlType::Int8, Datum::Int8(value)) => read_le(raw)
      .map(i64::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (SqlType::Uint8 | SqlType::PgLsn | SqlType::Set64, Datum::Uint8(value)) => read_le(raw)
      .map(u64::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (SqlType::Int128, Datum::Int128(value)) => read_le(raw)
      .map(i128::from_le_bytes)
      .is_some_and(|actual| actual == value.get()),
    (SqlType::Uint128, Datum::Uint128(value)) => read_le(raw)
      .map(u128::from_le_bytes)
      .is_some_and(|actual| actual == value.get()),
    (SqlType::Float4 | SqlType::BinaryFloat, Datum::Float4(value)) => read_le(raw)
      .map(f32::from_le_bytes)
      .is_some_and(|actual| float_eq_pg(f64::from(actual), f64::from(value))),
    (SqlType::Float8 | SqlType::BinaryDouble, Datum::Float8(value)) => read_le(raw)
      .map(f64::from_le_bytes)
      .is_some_and(|actual| float_eq_pg(actual, value)),
    (SqlType::Time, Datum::Time(value)) => read_le(raw)
      .map(i64::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (SqlType::Timestamp | SqlType::TimestampTz, Datum::Timestamp(value)) => read_le(raw)
      .map(i64::from_le_bytes)
      .is_some_and(|actual| actual == value.as_microsecond()),
    (SqlType::Uuid, Datum::Uuid(value)) => raw == value.as_bytes(),
    (SqlType::Hash16, Datum::Hash16(value)) => raw == value.as_slice(),
    (SqlType::Hash32, Datum::Hash32(value)) => raw == value.as_slice(),
    (SqlType::MacAddr, Datum::MacAddr(value)) => raw == value.as_slice(),
    (SqlType::MacAddr8, Datum::MacAddr8(value)) => raw == value.as_slice(),
    (SqlType::Bit | SqlType::VarBit, Datum::Bit(value)) => raw == value.as_bytes(),
    (SqlType::TsVector, Datum::TsVector(value)) => raw == value.as_bytes(),
    (SqlType::TsQuery, Datum::TsQuery(value)) => raw == value.as_bytes(),
    (SqlType::Citext, Datum::Text(text)) => {
      let Ok(raw_text) = from_utf8(raw) else {
        return Some(false);
      };
      if raw_text.is_ascii() && text.is_ascii() {
        raw_text.eq_ignore_ascii_case(text)
      } else {
        raw_text.to_lowercase() == text.to_lowercase()
      }
    }
    _ if is_bytea_like_elem(ty) => match needle {
      Datum::Bytea(bytes) => raw == bytes,
      _ => return None,
    },
    _ if is_text_like_elem(ty) => match needle {
      Datum::Text(text) => raw == text.as_bytes(),
      _ => return None,
    },
    _ => return None,
  };
  Some(matched)
}

/// Reads a little-endian fixed-width element.
#[inline]
fn read_le<const N: usize>(raw: &[u8]) -> Option<[u8; N]> {
  raw.get(..N)?.try_into().ok()
}

/// PostgreSQL float equality: every `NaN` equals every `NaN`, `-0.0 == 0.0`.
#[inline]
fn float_eq_pg(left: f64, right: f64) -> bool {
  (left.is_nan() && right.is_nan()) || left == right
}

pub(super) fn owned_array_elem_eq(left: &OwnedDatum, right: &OwnedDatum) -> bool {
  match (left, right) {
    (OwnedDatum::Float4(a), OwnedDatum::Float4(b)) => (a.is_nan() && b.is_nan()) || a == b,
    (OwnedDatum::Float8(a), OwnedDatum::Float8(b)) => (a.is_nan() && b.is_nan()) || a == b,
    (OwnedDatum::Float4(a), OwnedDatum::Float8(b)) => {
      (a.is_nan() && b.is_nan()) || f64::from(*a) == *b
    }
    (OwnedDatum::Float8(a), OwnedDatum::Float4(b)) => {
      (a.is_nan() && b.is_nan()) || *a == f64::from(*b)
    }
    (OwnedDatum::TimeTz(a_micro, a_offset), OwnedDatum::TimeTz(b_micro, b_offset)) => {
      timetz_cmp(*a_micro, *a_offset, *b_micro, *b_offset) == Ordering::Equal
    }
    (OwnedDatum::Interval(a), OwnedDatum::Interval(b)) => a.cmp_micro() == b.cmp_micro(),
    (OwnedDatum::Vector(a), OwnedDatum::Vector(b)) => {
      a.len() == b.len()
        && a
          .iter()
          .zip(b)
          .all(|(x, y)| float_eq_pg(f64::from(*x), f64::from(*y)))
    }
    (OwnedDatum::Jsonb(a), OwnedDatum::Jsonb(b)) => a.as_ref() == b.as_ref(),
    _ => match (owned_signed_i128(left), owned_signed_i128(right)) {
      (Some(a), Some(b)) => a == b,
      _ => match (owned_unsigned_u128(left), owned_unsigned_u128(right)) {
        (Some(a), Some(b)) => a == b,
        _ => match (owned_signed_i128(left), owned_unsigned_u128(right)) {
          (Some(a), Some(b)) => u128::try_from(a).ok() == Some(b),
          _ => match (owned_unsigned_u128(left), owned_signed_i128(right)) {
            (Some(a), Some(b)) => u128::try_from(b).ok() == Some(a),
            _ => left == right,
          },
        },
      },
    },
  }
}

const fn owned_signed_i128(val: &OwnedDatum) -> Option<i128> {
  match val {
    OwnedDatum::Int1(v) => Some(*v as i128),
    OwnedDatum::Int2(v) => Some(*v as i128),
    OwnedDatum::Int4(v) => Some(*v as i128),
    OwnedDatum::Int8(v) => Some(*v as i128),
    OwnedDatum::Int128(v) => Some(v.get()),
    _ => None,
  }
}

const fn owned_unsigned_u128(val: &OwnedDatum) -> Option<u128> {
  match val {
    OwnedDatum::Uint1(v) => Some(*v as u128),
    OwnedDatum::Uint2(v) => Some(*v as u128),
    OwnedDatum::Uint4(v) | OwnedDatum::Oid(v) => Some(*v as u128),
    OwnedDatum::Uint8(v) => Some(*v as u128),
    OwnedDatum::Uint128(v) => Some(v.get()),
    _ => None,
  }
}

pub(super) fn cmp_elem_slice(ty: SqlType, l: &[u8], r: &[u8]) -> Ordering {
  match ty {
    SqlType::Bool => l.first().cmp(&r.first()),
    SqlType::Int1 => {
      (l.first().copied().map(|b| b as i8)).cmp(&r.first().copied().map(|b| b as i8))
    }
    SqlType::Uint1 => l.first().cmp(&r.first()),
    SqlType::Int2 | SqlType::Year => {
      let lv = l.try_into().ok().map(i16::from_le_bytes);
      let rv = r.try_into().ok().map(i16::from_le_bytes);
      lv.cmp(&rv)
    }
    SqlType::Uint2 => {
      let lv = l.try_into().ok().map(u16::from_le_bytes);
      let rv = r.try_into().ok().map(u16::from_le_bytes);
      lv.cmp(&rv)
    }
    SqlType::Int4 | SqlType::Date => {
      let lv = l.try_into().ok().map(i32::from_le_bytes);
      let rv = r.try_into().ok().map(i32::from_le_bytes);
      lv.cmp(&rv)
    }
    SqlType::Uint4
    | SqlType::Xid
    | SqlType::Cid
    | SqlType::Oid
    | SqlType::Regclass
    | SqlType::Regtype
    | SqlType::Regproc
    | SqlType::Regnamespace
    | SqlType::Regrole => {
      let lv = l.try_into().ok().map(u32::from_le_bytes);
      let rv = r.try_into().ok().map(u32::from_le_bytes);
      lv.cmp(&rv)
    }
    SqlType::Int8 | SqlType::Timestamp | SqlType::TimestampTz | SqlType::Time => {
      let lv = l.try_into().ok().map(i64::from_le_bytes);
      let rv = r.try_into().ok().map(i64::from_le_bytes);
      lv.cmp(&rv)
    }
    SqlType::Uint8 | SqlType::PgLsn | SqlType::Set64 => {
      let lv = l.try_into().ok().map(u64::from_le_bytes);
      let rv = r.try_into().ok().map(u64::from_le_bytes);
      lv.cmp(&rv)
    }
    SqlType::Int128 => {
      let lv = l.try_into().ok().map(i128::from_le_bytes);
      let rv = r.try_into().ok().map(i128::from_le_bytes);
      lv.cmp(&rv)
    }
    SqlType::Uint128 => {
      let lv = l.try_into().ok().map(u128::from_le_bytes);
      let rv = r.try_into().ok().map(u128::from_le_bytes);
      lv.cmp(&rv)
    }
    SqlType::Float4 | SqlType::BinaryFloat => {
      let lv = l.try_into().ok().map(f32::from_le_bytes).unwrap_or(0.0);
      let rv = r.try_into().ok().map(f32::from_le_bytes).unwrap_or(0.0);
      cmp_float_pg(lv.into(), rv.into())
    }
    SqlType::Float8 | SqlType::BinaryDouble => {
      let lv = l.try_into().ok().map(f64::from_le_bytes).unwrap_or(0.0);
      let rv = r.try_into().ok().map(f64::from_le_bytes).unwrap_or(0.0);
      cmp_float_pg(lv, rv)
    }
    SqlType::Numeric => {
      let lv = from_utf8(l).ok().and_then(|s| s.parse::<SqlDecimal>().ok());
      let rv = from_utf8(r).ok().and_then(|s| s.parse::<SqlDecimal>().ok());
      lv.cmp(&rv)
    }
    SqlType::TimeTz => match (decode_time_tz(l), decode_time_tz(r)) {
      (Some((l_micro, l_off)), Some((r_micro, r_off))) => {
        timetz_cmp(l_micro, l_off, r_micro, r_off)
      }
      _ => l.cmp(r),
    },
    SqlType::Interval => interval_cmp_micro(l).cmp(&interval_cmp_micro(r)),
    SqlType::Inet | SqlType::Cidr => match (decode_inet_bytes(l), decode_inet_bytes(r)) {
      (Some(lv), Some(rv)) => inet_cmp(&lv, &rv),
      _ => l.cmp(r),
    },
    SqlType::Vector => cmp_vector(l, r),
    // Keep a strict total order when one side is malformed: malformed payloads
    // sort first, and two malformed payloads fall back to raw byte ordering.
    SqlType::Jsonb => match (JsonbRef::from_bytes(l), JsonbRef::from_bytes(r)) {
      (Some(lv), Some(rv)) => lv.cmp(&rv),
      (None, Some(_)) => Ordering::Less,
      (Some(_), None) => Ordering::Greater,
      (None, None) => l.cmp(r),
    },
    SqlType::Bit | SqlType::VarBit => {
      match (BitRef::from_wire(l).ok(), BitRef::from_wire(r).ok()) {
        (Some(lv), Some(rv)) => bit_cmp(lv, rv),
        _ => l.cmp(r),
      }
    }
    SqlType::MacAddr
    | SqlType::MacAddr8
    | SqlType::Hash16
    | SqlType::Hash32
    | SqlType::TsVector
    | SqlType::TsQuery => l.cmp(r),
    SqlType::Citext => match (from_utf8(l), from_utf8(r)) {
      (Ok(ls), Ok(rs)) if ls.is_ascii() && rs.is_ascii() => ls
        .bytes()
        .map(|b| b.to_ascii_lowercase())
        .cmp(rs.bytes().map(|b| b.to_ascii_lowercase())),
      (Ok(ls), Ok(rs)) => ls.to_lowercase().cmp(&rs.to_lowercase()),
      _ => l.cmp(r),
    },
    _ => l.cmp(r),
  }
}

/// PostgreSQL float ordering: `-Infinity < finite < +Infinity < NaN`, and
/// `-0.0` compares equal to `0.0`.
#[inline]
pub(super) fn cmp_float_pg(left: f64, right: f64) -> Ordering {
  if left.is_nan() {
    return if right.is_nan() {
      Ordering::Equal
    } else {
      Ordering::Greater
    };
  }
  if right.is_nan() {
    return Ordering::Less;
  }
  left.partial_cmp(&right).unwrap_or(Ordering::Equal)
}
