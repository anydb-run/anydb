//! Typed column lanes for [`DataChunk`](super::DataChunk).
//!
//! Fixed-width scalars keep one contiguous native array, variable-width values
//! keep one byte buffer plus a `u32` offset table, and every lane carries a
//! compact null bitmap.

use core::{mem::replace, str::from_utf8};
use std::sync::OnceLock;

use anydb_base::{
  CompactI128, CompactU128, Datum, JsonbDoc, JsonbRef, OwnedDatum, SqlDecimal, SqlInterval, SqlType,
};
use hipstr::{LocalHipByt, LocalHipStr};
use jiff::Timestamp;
use uuid::Uuid;

use super::DataChunk;
use crate::error::{Error, Result};

mod append;
pub(crate) mod buf;
mod gather;
use gather::{fixed_decimal_cache, fixed_decimal_cache_byte_len};
use buf::{BitBuf, ByteBuf, FixedBuf, OwnedBuf, push_fixed_null};

/// Bits in one null-map word.
pub(super) const WORD_BIT: usize = 64;

/// One strongly typed column lane.
///
/// Fixed-width scalars use a contiguous native array, text-like values use one
/// byte buffer plus a `u32` offset table, and every lane keeps a compact null
/// bitmap beside its values.
#[derive(Debug, Clone)]
pub(crate) enum ColumnVec {
  /// `bool`, one bit per value.
  Bool(BitBuf),
  /// `int1`.
  Int1(FixedBuf<i8>),
  /// `int2`.
  Int2(FixedBuf<i16>),
  /// `int4`.
  Int4(FixedBuf<i32>),
  /// `int8`.
  Int8(FixedBuf<i64>),
  /// `uint1`.
  Uint1(FixedBuf<u8>),
  /// `uint2`.
  Uint2(FixedBuf<u16>),
  /// `uint4`.
  Uint4(FixedBuf<u32>),
  /// `uint8`.
  Uint8(FixedBuf<u64>),
  /// `float4`.
  Float4(FixedBuf<f32>),
  /// `float8`.
  Float8(FixedBuf<f64>),
  /// `date` as days since the Unix epoch.
  Date(FixedBuf<i32>),
  /// `time` as microseconds since midnight.
  Time(FixedBuf<i64>),
  /// `timestamp` at nanosecond precision.
  Timestamp(FixedBuf<Timestamp>),
  /// `interval` in PostgreSQL's three fields.
  Interval(FixedBuf<SqlInterval>),
  /// `uuid`.
  Uuid(FixedBuf<Uuid>),
  /// Signed 128-bit integer.
  Int128(FixedBuf<i128>),
  /// Unsigned 128-bit integer.
  Uint128(FixedBuf<u128>),
  /// `timetz` as microseconds since midnight plus the UTC offset in seconds.
  TimeTz(FixedBuf<(i64, i32)>),
  /// `oid` as an unsigned 32-bit identifier.
  Oid(FixedBuf<u32>),
  /// `numeric` / `money` stored natively without `OwnedDatum` boxing.
  Decimal(FixedBuf<SqlDecimal>),
  /// Fixed-scale signed 64-bit decimal coefficient, precision at most 18.
  Decimal64 {
    buf: FixedBuf<i64>,
    scale: i16,
    cache: OnceLock<Vec<SqlDecimal>>,
  },
  /// Fixed-scale signed 128-bit decimal coefficient, precision at most 38.
  Decimal128 {
    buf: FixedBuf<i128>,
    scale: i16,
    cache: OnceLock<Vec<SqlDecimal>>,
  },
  /// `text` and the other UTF-8 string types.
  Text(ByteBuf),
  /// `bytea`.
  Bytea(ByteBuf),
  /// `jsonb`.
  Jsonb(ByteBuf),
  /// Any scalar without a compact buffer.
  Owned(OwnedBuf),
}

impl ColumnVec {
  /// Creates an empty lane for `ty`.
  pub fn new(ty: SqlType) -> Self {
    Self::with_capacity(ty, 0)
  }

  /// Creates an empty lane for `ty` with room for `cap` values.
  pub fn with_capacity(ty: SqlType, cap: usize) -> Self {
    match ty {
      SqlType::Bool => Self::Bool(BitBuf::with_capacity(ty, cap)),
      SqlType::Int1 => Self::Int1(FixedBuf::with_capacity(ty, cap)),
      SqlType::Int2 => Self::Int2(FixedBuf::with_capacity(ty, cap)),
      SqlType::Int4 => Self::Int4(FixedBuf::with_capacity(ty, cap)),
      SqlType::Int8 => Self::Int8(FixedBuf::with_capacity(ty, cap)),
      SqlType::Uint1 => Self::Uint1(FixedBuf::with_capacity(ty, cap)),
      SqlType::Uint2 => Self::Uint2(FixedBuf::with_capacity(ty, cap)),
      SqlType::Uint4 => Self::Uint4(FixedBuf::with_capacity(ty, cap)),
      SqlType::Uint8 => Self::Uint8(FixedBuf::with_capacity(ty, cap)),
      SqlType::Float4 => Self::Float4(FixedBuf::with_capacity(ty, cap)),
      SqlType::Float8 => Self::Float8(FixedBuf::with_capacity(ty, cap)),
      SqlType::Date => Self::Date(FixedBuf::with_capacity(ty, cap)),
      SqlType::Time => Self::Time(FixedBuf::with_capacity(ty, cap)),
      SqlType::Timestamp | SqlType::TimestampTz => {
        Self::Timestamp(FixedBuf::with_capacity(ty, cap))
      }
      SqlType::Interval => Self::Interval(FixedBuf::with_capacity(ty, cap)),
      SqlType::Uuid => Self::Uuid(FixedBuf::with_capacity(ty, cap)),
      SqlType::Int128 => Self::Int128(FixedBuf::with_capacity(ty, cap)),
      SqlType::Uint128 => Self::Uint128(FixedBuf::with_capacity(ty, cap)),
      SqlType::TimeTz => Self::TimeTz(FixedBuf::with_capacity(ty, cap)),
      SqlType::Oid => Self::Oid(FixedBuf::with_capacity(ty, cap)),
      SqlType::Numeric | SqlType::Money => Self::Decimal64 {
        buf: FixedBuf::with_capacity(ty, cap),
        scale: 0,
        cache: OnceLock::new(),
      },
      SqlType::Text
      | SqlType::Char
      | SqlType::Name
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Cstring
      | SqlType::Unknown => Self::Text(ByteBuf::with_capacity(ty, cap)),
      SqlType::Bytea | SqlType::Raw | SqlType::Blob => Self::Bytea(ByteBuf::with_capacity(ty, cap)),
      SqlType::Jsonb => Self::Jsonb(ByteBuf::with_capacity(ty, cap)),
      _ => Self::Owned(OwnedBuf::with_capacity(ty, cap)),
    }
  }

  /// Declared SQL type.
  #[inline]
  pub const fn ty(&self) -> SqlType {
    match self {
      Self::Bool(buf) => buf.ty,
      Self::Int1(buf) => buf.ty,
      Self::Int2(buf) => buf.ty,
      Self::Int4(buf) => buf.ty,
      Self::Int8(buf) => buf.ty,
      Self::Uint1(buf) => buf.ty,
      Self::Uint2(buf) => buf.ty,
      Self::Uint4(buf) => buf.ty,
      Self::Uint8(buf) => buf.ty,
      Self::Float4(buf) => buf.ty,
      Self::Float8(buf) => buf.ty,
      Self::Date(buf) => buf.ty,
      Self::Time(buf) => buf.ty,
      Self::Timestamp(buf) => buf.ty,
      Self::Interval(buf) => buf.ty,
      Self::Uuid(buf) => buf.ty,
      Self::Int128(buf) => buf.ty,
      Self::Uint128(buf) => buf.ty,
      Self::TimeTz(buf) => buf.ty,
      Self::Oid(buf) => buf.ty,
      Self::Decimal(buf) => buf.ty,
      Self::Decimal64 { buf, .. } => buf.ty,
      Self::Decimal128 { buf, .. } => buf.ty,
      Self::Text(buf) | Self::Bytea(buf) | Self::Jsonb(buf) => buf.ty,
      Self::Owned(buf) => buf.ty,
    }
  }

  /// Number of stored values.
  #[inline]
  pub fn len(&self) -> usize {
    match self {
      Self::Bool(buf) => buf.len(),
      Self::Int1(buf) => buf.len(),
      Self::Int2(buf) => buf.len(),
      Self::Int4(buf) => buf.len(),
      Self::Int8(buf) => buf.len(),
      Self::Uint1(buf) => buf.len(),
      Self::Uint2(buf) => buf.len(),
      Self::Uint4(buf) => buf.len(),
      Self::Uint8(buf) => buf.len(),
      Self::Float4(buf) => buf.len(),
      Self::Float8(buf) => buf.len(),
      Self::Date(buf) => buf.len(),
      Self::Time(buf) => buf.len(),
      Self::Timestamp(buf) => buf.len(),
      Self::Interval(buf) => buf.len(),
      Self::Uuid(buf) => buf.len(),
      Self::Int128(buf) => buf.len(),
      Self::Uint128(buf) => buf.len(),
      Self::TimeTz(buf) => buf.len(),
      Self::Oid(buf) => buf.len(),
      Self::Decimal(buf) => buf.len(),
      Self::Decimal64 { buf, .. } => buf.len(),
      Self::Decimal128 { buf, .. } => buf.len(),
      Self::Text(buf) | Self::Bytea(buf) | Self::Jsonb(buf) => buf.len(),
      Self::Owned(buf) => buf.len(),
    }
  }

  /// Whether `row` is null.
  #[inline]
  pub fn is_null(&self, row: usize) -> bool {
    match self {
      Self::Bool(buf) => buf.is_null(row),
      Self::Int1(buf) => buf.is_null(row),
      Self::Int2(buf) => buf.is_null(row),
      Self::Int4(buf) => buf.is_null(row),
      Self::Int8(buf) => buf.is_null(row),
      Self::Uint1(buf) => buf.is_null(row),
      Self::Uint2(buf) => buf.is_null(row),
      Self::Uint4(buf) => buf.is_null(row),
      Self::Uint8(buf) => buf.is_null(row),
      Self::Float4(buf) => buf.is_null(row),
      Self::Float8(buf) => buf.is_null(row),
      Self::Date(buf) => buf.is_null(row),
      Self::Time(buf) => buf.is_null(row),
      Self::Timestamp(buf) => buf.is_null(row),
      Self::Interval(buf) => buf.is_null(row),
      Self::Uuid(buf) => buf.is_null(row),
      Self::Int128(buf) => buf.is_null(row),
      Self::Uint128(buf) => buf.is_null(row),
      Self::TimeTz(buf) => buf.is_null(row),
      Self::Oid(buf) => buf.is_null(row),
      Self::Decimal(buf) => buf.is_null(row),
      Self::Decimal64 { buf, .. } => buf.is_null(row),
      Self::Decimal128 { buf, .. } => buf.is_null(row),
      Self::Text(buf) | Self::Bytea(buf) | Self::Jsonb(buf) => buf.is_null(row),
      Self::Owned(buf) => buf.value_li.get(row).is_none_or(OwnedDatum::is_null),
    }
  }

  /// Checks that one more value fits without mutating the lane.
  pub fn check_push(&self, value: Datum<'_>) -> Result<()> {
    match (self, value) {
      (Self::Text(buf), Datum::Text(text)) => buf.check_push(text.len()),
      (Self::Bytea(buf), Datum::Bytea(raw)) => buf.check_push(raw.len()),
      (Self::Jsonb(buf), Datum::Jsonb(doc)) => buf.check_push(doc.as_bytes().len()),
      _ => Ok(()),
    }
  }

  /// Checks that `extra` variable-width bytes fit the lane without mutation.
  ///
  /// Fixed-width lanes always accept another value, so only byte-backed lanes
  /// can reject the append.
  pub fn check_push_byte(&self, extra: usize) -> Result<()> {
    match self {
      Self::Text(buf) | Self::Bytea(buf) | Self::Jsonb(buf) => buf.check_push(extra),
      _ => Ok(()),
    }
  }

  /// Appends one value, encoding SQL `NULL` in the null bitmap.
  pub fn push_datum(&mut self, value: Datum<'_>) -> Result<()> {
    if value.is_null() {
      return self.push_null();
    }
    if let Datum::Numeric(decimal) = value
      && self.push_numeric(decimal)?
    {
      return Ok(());
    }
    if self.try_push(value)? {
      return Ok(());
    }
    // The declared type expected a compact lane but the value carries another
    // type; keep every stored value rather than rejecting the batch.
    self.coerce_owned();
    self.try_push(value)?;
    Ok(())
  }

  /// Appends one null slot.
  pub fn push_null(&mut self) -> Result<()> {
    match self {
      Self::Bool(buf) => buf.push_null(),
      Self::Int1(buf) => push_fixed_null(buf, 0),
      Self::Int2(buf) => push_fixed_null(buf, 0),
      Self::Int4(buf) => push_fixed_null(buf, 0),
      Self::Int8(buf) => push_fixed_null(buf, 0),
      Self::Uint1(buf) => push_fixed_null(buf, 0),
      Self::Uint2(buf) => push_fixed_null(buf, 0),
      Self::Uint4(buf) => push_fixed_null(buf, 0),
      Self::Uint8(buf) => push_fixed_null(buf, 0),
      Self::Float4(buf) => push_fixed_null(buf, 0.0),
      Self::Float8(buf) => push_fixed_null(buf, 0.0),
      Self::Date(buf) => push_fixed_null(buf, 0),
      Self::Time(buf) => push_fixed_null(buf, 0),
      Self::Timestamp(buf) => push_fixed_null(buf, Timestamp::default()),
      Self::Interval(buf) => push_fixed_null(buf, SqlInterval::default()),
      Self::Uuid(buf) => push_fixed_null(buf, Uuid::nil()),
      Self::Int128(buf) => push_fixed_null(buf, 0),
      Self::Uint128(buf) => push_fixed_null(buf, 0),
      Self::TimeTz(buf) => push_fixed_null(buf, (0, 0)),
      Self::Oid(buf) => push_fixed_null(buf, 0),
      Self::Decimal(buf) => push_fixed_null(buf, SqlDecimal::from(0_i64)),
      Self::Decimal64 { buf, cache, .. } => {
        push_fixed_null(buf, 0_i64);
        cache.take();
      }
      Self::Decimal128 { buf, cache, .. } => {
        push_fixed_null(buf, 0_i128);
        cache.take();
      }
      Self::Text(buf) | Self::Bytea(buf) | Self::Jsonb(buf) => return buf.push_null(),
      Self::Owned(buf) => buf.push(OwnedDatum::Null),
    }
    Ok(())
  }

  /// Appends a value that matches the lane's compact family.
  fn try_push(&mut self, value: Datum<'_>) -> Result<bool> {
    match (self, value) {
      (Self::Bool(buf), Datum::Bool(value)) => buf.push(value),
      (Self::Int1(buf), Datum::Int1(value)) => buf.push(value),
      (Self::Int2(buf), Datum::Int2(value)) => buf.push(value),
      (Self::Int4(buf), Datum::Int4(value)) => buf.push(value),
      (Self::Int8(buf), Datum::Int8(value)) => buf.push(value),
      (Self::Uint1(buf), Datum::Uint1(value)) => buf.push(value),
      (Self::Uint2(buf), Datum::Uint2(value)) => buf.push(value),
      (Self::Uint4(buf), Datum::Uint4(value)) => buf.push(value),
      (Self::Uint8(buf), Datum::Uint8(value)) => buf.push(value),
      (Self::Float4(buf), Datum::Float4(value)) => buf.push(value),
      (Self::Float8(buf), Datum::Float8(value)) => buf.push(value),
      (Self::Date(buf), Datum::Date(value)) => buf.push(value),
      (Self::Time(buf), Datum::Time(value)) => buf.push(value),
      (Self::Timestamp(buf), Datum::Timestamp(value)) => buf.push(value),
      (Self::Interval(buf), Datum::Interval(value)) => buf.push(value),
      (Self::Uuid(buf), Datum::Uuid(value)) => buf.push(value),
      (Self::Int128(buf), Datum::Int128(value)) => buf.push(value.get()),
      (Self::Uint128(buf), Datum::Uint128(value)) => buf.push(value.get()),
      (Self::TimeTz(buf), Datum::TimeTz(value, offset)) => buf.push((value, offset)),
      (Self::Oid(buf), Datum::Oid(value)) => buf.push(value),
      (Self::Decimal(buf), Datum::Numeric(value)) => buf.push(value.clone()),
      (Self::Text(buf), Datum::Text(value)) => return buf.push(value.as_bytes()).map(|()| true),
      (Self::Bytea(buf), Datum::Bytea(value)) => return buf.push(value).map(|()| true),
      (Self::Jsonb(buf), Datum::Jsonb(value)) => {
        return buf.push(value.as_bytes()).map(|()| true);
      }
      (Self::Owned(buf), value) => buf.push(value.into_owned()),
      _ => return Ok(false),
    }
    Ok(true)
  }

  /// Converts the lane into the owning fallback so another type can be stored.
  fn coerce_owned(&mut self) {
    let ty = self.ty();
    let mut out = OwnedBuf::with_capacity(ty, self.len());
    for row in 0..self.len() {
      out.push(self.owned(row).unwrap_or(OwnedDatum::Null));
    }
    *self = Self::Owned(out);
  }

  /// Borrows one value.
  pub fn datum(&self, row: usize) -> Option<Datum<'_>> {
    if row >= self.len() {
      return None;
    }
    if self.is_null(row) {
      return Some(Datum::Null);
    }
    Some(match self {
      Self::Bool(buf) => Datum::Bool(buf.bool_at(row)?),
      Self::Int1(buf) => Datum::Int1(*buf.value_li.get(row)?),
      Self::Int2(buf) => Datum::Int2(*buf.value_li.get(row)?),
      Self::Int4(buf) => Datum::Int4(*buf.value_li.get(row)?),
      Self::Int8(buf) => Datum::Int8(*buf.value_li.get(row)?),
      Self::Uint1(buf) => Datum::Uint1(*buf.value_li.get(row)?),
      Self::Uint2(buf) => Datum::Uint2(*buf.value_li.get(row)?),
      Self::Uint4(buf) => Datum::Uint4(*buf.value_li.get(row)?),
      Self::Uint8(buf) => Datum::Uint8(*buf.value_li.get(row)?),
      Self::Float4(buf) => Datum::Float4(*buf.value_li.get(row)?),
      Self::Float8(buf) => Datum::Float8(*buf.value_li.get(row)?),
      Self::Date(buf) => Datum::Date(*buf.value_li.get(row)?),
      Self::Time(buf) => Datum::Time(*buf.value_li.get(row)?),
      Self::Timestamp(buf) => Datum::Timestamp(*buf.value_li.get(row)?),
      Self::Interval(buf) => Datum::Interval(*buf.value_li.get(row)?),
      Self::Uuid(buf) => Datum::Uuid(*buf.value_li.get(row)?),
      Self::Int128(buf) => Datum::Int128(CompactI128::new(*buf.value_li.get(row)?)),
      Self::Uint128(buf) => Datum::Uint128(CompactU128::new(*buf.value_li.get(row)?)),
      Self::TimeTz(buf) => {
        let (value, offset) = *buf.value_li.get(row)?;
        Datum::TimeTz(value, offset)
      }
      Self::Oid(buf) => Datum::Oid(*buf.value_li.get(row)?),
      Self::Decimal(buf) => Datum::Numeric(buf.value_li.get(row)?),
      Self::Decimal64 { buf, scale, cache } => {
        Datum::Numeric(fixed_decimal_cache(cache, &buf.value_li, *scale).get(row)?)
      }
      Self::Decimal128 { buf, scale, cache } => {
        Datum::Numeric(fixed_decimal_cache(cache, &buf.value_li, *scale).get(row)?)
      }
      Self::Text(buf) => Datum::Text(from_utf8(buf.slice(row)).ok()?),
      Self::Bytea(buf) => Datum::Bytea(buf.slice(row)),
      Self::Jsonb(buf) => Datum::Jsonb(JsonbRef::from_bytes(buf.slice(row))?),
      Self::Owned(buf) => buf.value_li.get(row)?.as_datum(),
    })
  }

  /// Copies one value into its owning representation.
  pub fn owned(&self, row: usize) -> Option<OwnedDatum> {
    if row >= self.len() {
      return None;
    }
    if self.is_null(row) {
      return Some(OwnedDatum::Null);
    }
    Some(match self {
      Self::Bool(buf) => OwnedDatum::Bool(buf.bool_at(row)?),
      Self::Int1(buf) => OwnedDatum::Int1(*buf.value_li.get(row)?),
      Self::Int2(buf) => OwnedDatum::Int2(*buf.value_li.get(row)?),
      Self::Int4(buf) => OwnedDatum::Int4(*buf.value_li.get(row)?),
      Self::Int8(buf) => OwnedDatum::Int8(*buf.value_li.get(row)?),
      Self::Uint1(buf) => OwnedDatum::Uint1(*buf.value_li.get(row)?),
      Self::Uint2(buf) => OwnedDatum::Uint2(*buf.value_li.get(row)?),
      Self::Uint4(buf) => OwnedDatum::Uint4(*buf.value_li.get(row)?),
      Self::Uint8(buf) => OwnedDatum::Uint8(*buf.value_li.get(row)?),
      Self::Float4(buf) => OwnedDatum::Float4(*buf.value_li.get(row)?),
      Self::Float8(buf) => OwnedDatum::Float8(*buf.value_li.get(row)?),
      Self::Date(buf) => OwnedDatum::Date(*buf.value_li.get(row)?),
      Self::Time(buf) => OwnedDatum::Time(*buf.value_li.get(row)?),
      Self::Timestamp(buf) => OwnedDatum::Timestamp(*buf.value_li.get(row)?),
      Self::Interval(buf) => OwnedDatum::Interval(*buf.value_li.get(row)?),
      Self::Uuid(buf) => OwnedDatum::Uuid(*buf.value_li.get(row)?),
      Self::Int128(buf) => OwnedDatum::Int128(CompactI128::new(*buf.value_li.get(row)?)),
      Self::Uint128(buf) => OwnedDatum::Uint128(CompactU128::new(*buf.value_li.get(row)?)),
      Self::TimeTz(buf) => {
        let (value, offset) = *buf.value_li.get(row)?;
        OwnedDatum::TimeTz(value, offset)
      }
      Self::Oid(buf) => OwnedDatum::Oid(*buf.value_li.get(row)?),
      Self::Decimal(buf) => OwnedDatum::Numeric(buf.value_li.get(row)?.clone()),
      Self::Decimal64 { buf, scale, .. } => OwnedDatum::Numeric(SqlDecimal::small(
        i128::from(*buf.value_li.get(row)?),
        *scale,
      )),
      Self::Decimal128 { buf, scale, .. } => {
        OwnedDatum::Numeric(SqlDecimal::small(*buf.value_li.get(row)?, *scale))
      }
      Self::Text(buf) => OwnedDatum::Text(text_owned(buf.slice(row))?),
      Self::Bytea(buf) => OwnedDatum::Bytea(LocalHipByt::from(buf.slice(row))),
      Self::Jsonb(buf) => OwnedDatum::Jsonb(JsonbDoc::from_vec(buf.slice(row).to_vec())?),
      Self::Owned(buf) => buf.value_li.get(row)?.clone(),
    })
  }

  /// Keeps the first `len` values.
  pub fn truncate(&mut self, len: usize) {
    match self {
      Self::Bool(buf) => buf.truncate(len),
      Self::Int1(buf) => buf.truncate(len),
      Self::Int2(buf) => buf.truncate(len),
      Self::Int4(buf) => buf.truncate(len),
      Self::Int8(buf) => buf.truncate(len),
      Self::Uint1(buf) => buf.truncate(len),
      Self::Uint2(buf) => buf.truncate(len),
      Self::Uint4(buf) => buf.truncate(len),
      Self::Uint8(buf) => buf.truncate(len),
      Self::Float4(buf) => buf.truncate(len),
      Self::Float8(buf) => buf.truncate(len),
      Self::Date(buf) => buf.truncate(len),
      Self::Time(buf) => buf.truncate(len),
      Self::Timestamp(buf) => buf.truncate(len),
      Self::Interval(buf) => buf.truncate(len),
      Self::Uuid(buf) => buf.truncate(len),
      Self::Int128(buf) => buf.truncate(len),
      Self::Uint128(buf) => buf.truncate(len),
      Self::TimeTz(buf) => buf.truncate(len),
      Self::Oid(buf) => buf.truncate(len),
      Self::Decimal(buf) => buf.truncate(len),
      Self::Decimal64 { buf, cache, .. } => {
        buf.truncate(len);
        cache.take();
      }
      Self::Decimal128 { buf, cache, .. } => {
        buf.truncate(len);
        cache.take();
      }
      Self::Text(buf) | Self::Bytea(buf) | Self::Jsonb(buf) => buf.truncate(len),
      Self::Owned(buf) => buf.truncate(len),
    }
  }

  /// Splits off the first `at` values, leaving the tail in place.
  pub fn split_off_front(&mut self, at: usize) -> Result<Self> {
    Ok(match self {
      Self::Bool(buf) => Self::Bool(buf.take_front(at)),
      Self::Int1(buf) => Self::Int1(buf.take_front(at)),
      Self::Int2(buf) => Self::Int2(buf.take_front(at)),
      Self::Int4(buf) => Self::Int4(buf.take_front(at)),
      Self::Int8(buf) => Self::Int8(buf.take_front(at)),
      Self::Uint1(buf) => Self::Uint1(buf.take_front(at)),
      Self::Uint2(buf) => Self::Uint2(buf.take_front(at)),
      Self::Uint4(buf) => Self::Uint4(buf.take_front(at)),
      Self::Uint8(buf) => Self::Uint8(buf.take_front(at)),
      Self::Float4(buf) => Self::Float4(buf.take_front(at)),
      Self::Float8(buf) => Self::Float8(buf.take_front(at)),
      Self::Date(buf) => Self::Date(buf.take_front(at)),
      Self::Time(buf) => Self::Time(buf.take_front(at)),
      Self::Timestamp(buf) => Self::Timestamp(buf.take_front(at)),
      Self::Interval(buf) => Self::Interval(buf.take_front(at)),
      Self::Uuid(buf) => Self::Uuid(buf.take_front(at)),
      Self::Int128(buf) => Self::Int128(buf.take_front(at)),
      Self::Uint128(buf) => Self::Uint128(buf.take_front(at)),
      Self::TimeTz(buf) => Self::TimeTz(buf.take_front(at)),
      Self::Oid(buf) => Self::Oid(buf.take_front(at)),
      Self::Decimal(buf) => Self::Decimal(buf.take_front(at)),
      Self::Decimal64 { buf, scale, cache } => {
        cache.take();
        Self::Decimal64 {
          buf: buf.take_front(at),
          scale: *scale,
          cache: OnceLock::new(),
        }
      }
      Self::Decimal128 { buf, scale, cache } => {
        cache.take();
        Self::Decimal128 {
          buf: buf.take_front(at),
          scale: *scale,
          cache: OnceLock::new(),
        }
      }
      Self::Text(buf) => Self::Text(buf.take_front(at)?),
      Self::Bytea(buf) => Self::Bytea(buf.take_front(at)?),
      Self::Jsonb(buf) => Self::Jsonb(buf.take_front(at)?),
      Self::Owned(buf) => Self::Owned(buf.take_front(at)),
    })
  }

  /// Bytes retained by the lane storage.
  pub fn byte_len(&self) -> usize {
    match self {
      Self::Bool(buf) => buf.byte_len(),
      Self::Int1(buf) => buf.byte_len(),
      Self::Int2(buf) => buf.byte_len(),
      Self::Int4(buf) => buf.byte_len(),
      Self::Int8(buf) => buf.byte_len(),
      Self::Uint1(buf) => buf.byte_len(),
      Self::Uint2(buf) => buf.byte_len(),
      Self::Uint4(buf) => buf.byte_len(),
      Self::Uint8(buf) => buf.byte_len(),
      Self::Float4(buf) => buf.byte_len(),
      Self::Float8(buf) => buf.byte_len(),
      Self::Date(buf) => buf.byte_len(),
      Self::Time(buf) => buf.byte_len(),
      Self::Timestamp(buf) => buf.byte_len(),
      Self::Interval(buf) => buf.byte_len(),
      Self::Uuid(buf) => buf.byte_len(),
      Self::Int128(buf) => buf.byte_len(),
      Self::Uint128(buf) => buf.byte_len(),
      Self::TimeTz(buf) => buf.byte_len(),
      Self::Oid(buf) => buf.byte_len(),
      Self::Decimal(buf) => decimal_byte_len(buf),
      Self::Decimal64 { buf, cache, .. } => {
        buf.byte_len().saturating_add(fixed_decimal_cache_byte_len(cache))
      }
      Self::Decimal128 { buf, cache, .. } => {
        buf.byte_len().saturating_add(fixed_decimal_cache_byte_len(cache))
      }
      Self::Text(buf) | Self::Bytea(buf) | Self::Jsonb(buf) => buf.byte_len(),
      Self::Owned(buf) => buf.byte_len(),
    }
  }

  /// Borrows the contiguous `int4` values when this is an `int4` lane.
  pub fn i32_lane(&self) -> Option<&[i32]> {
    match self {
      Self::Int4(buf) => Some(&buf.value_li),
      _ => None,
    }
  }

  /// Borrows the contiguous `int8` values when this is an `int8` lane.
  pub fn i64_lane(&self) -> Option<&[i64]> {
    match self {
      Self::Int8(buf) => Some(&buf.value_li),
      _ => None,
    }
  }

  /// Borrows the contiguous `float4` values when this is a `float4` lane.
  pub fn f32_lane(&self) -> Option<&[f32]> {
    match self {
      Self::Float4(buf) => Some(&buf.value_li),
      _ => None,
    }
  }

  /// Borrows the contiguous `float8` values when this is a `float8` lane.
  pub fn f64_lane(&self) -> Option<&[f64]> {
    match self {
      Self::Float8(buf) => Some(&buf.value_li),
      _ => None,
    }
  }

  /// Borrows the contiguous `SqlDecimal` values when this is a decimal lane.
  pub fn decimal_lane(&self) -> Option<&[SqlDecimal]> {
    match self {
      Self::Decimal(buf) => Some(&buf.value_li),
      _ => None,
    }
  }

  /// Borrows the contiguous 64-bit decimal coefficients and scale.
  pub fn decimal64_lane(&self) -> Option<(&[i64], i16)> {
    match self {
      Self::Decimal64 { buf, scale, .. } => Some((&buf.value_li, *scale)),
      _ => None,
    }
  }

  /// Borrows the contiguous 128-bit decimal coefficients and scale.
  pub fn decimal128_lane(&self) -> Option<(&[i128], i16)> {
    match self {
      Self::Decimal128 { buf, scale, .. } => Some((&buf.value_li, *scale)),
      _ => None,
    }
  }

  /// Reads one `bool` value.
  pub fn bool_at(&self, row: usize) -> Option<bool> {
    match self {
      Self::Bool(buf) => buf.bool_at(row),
      _ => None,
    }
  }

  /// Appends one `int4` value.
  pub fn push_i32(&mut self, value: i32) -> Result<()> {
    match self {
      Self::Int4(buf) => buf.push(value),
      _ => return Err(Error::Invalid("lane type mismatch")),
    }
    Ok(())
  }

  /// Appends one `int8` value.
  pub fn push_i64(&mut self, value: i64) -> Result<()> {
    match self {
      Self::Int8(buf) => buf.push(value),
      _ => return Err(Error::Invalid("lane type mismatch")),
    }
    Ok(())
  }

  /// Appends one `float4` value.
  pub fn push_f32(&mut self, value: f32) -> Result<()> {
    match self {
      Self::Float4(buf) => buf.push(value),
      _ => return Err(Error::Invalid("lane type mismatch")),
    }
    Ok(())
  }

  /// Appends one `float8` value.
  pub fn push_f64(&mut self, value: f64) -> Result<()> {
    match self {
      Self::Float8(buf) => buf.push(value),
      _ => return Err(Error::Invalid("lane type mismatch")),
    }
    Ok(())
  }

  /// Borrows the byte payload when this is a variable-width lane.
  pub fn byte_buf(&self) -> Option<&[u8]> {
    match self {
      Self::Text(buf) | Self::Bytea(buf) | Self::Jsonb(buf) => Some(&buf.buf_li),
      _ => None,
    }
  }

  /// Borrows the offset table when this is a variable-width lane.
  pub fn byte_off_li(&self) -> Option<&[u32]> {
    match self {
      Self::Text(buf) | Self::Bytea(buf) | Self::Jsonb(buf) => Some(&buf.off_li),
      _ => None,
    }
  }

  /// Borrows the null bitmap when the lane keeps one.
  pub fn null_word_li(&self) -> Option<&[u64]> {
    match self {
      Self::Bool(buf) => buf.null_word_li(),
      Self::Int1(buf) => buf.null_word_li(),
      Self::Int2(buf) => buf.null_word_li(),
      Self::Int4(buf) => buf.null_word_li(),
      Self::Int8(buf) => buf.null_word_li(),
      Self::Uint1(buf) => buf.null_word_li(),
      Self::Uint2(buf) => buf.null_word_li(),
      Self::Uint4(buf) => buf.null_word_li(),
      Self::Uint8(buf) => buf.null_word_li(),
      Self::Float4(buf) => buf.null_word_li(),
      Self::Float8(buf) => buf.null_word_li(),
      Self::Date(buf) => buf.null_word_li(),
      Self::Time(buf) => buf.null_word_li(),
      Self::Timestamp(buf) => buf.null_word_li(),
      Self::Interval(buf) => buf.null_word_li(),
      Self::Uuid(buf) => buf.null_word_li(),
      Self::Int128(buf) => buf.null_word_li(),
      Self::Uint128(buf) => buf.null_word_li(),
      Self::TimeTz(buf) => buf.null_word_li(),
      Self::Oid(buf) => buf.null_word_li(),
      Self::Decimal(buf) => buf.null_word_li(),
      Self::Decimal64 { buf, .. } => buf.null_word_li(),
      Self::Decimal128 { buf, .. } => buf.null_word_li(),
      Self::Text(buf) | Self::Bytea(buf) | Self::Jsonb(buf) => buf.null_word_li(),
      Self::Owned(_) => None,
    }
  }
}

/// Retains the fixed slot array, bitmap, and estimated heap cost of `Big` decimals.
fn decimal_byte_len(buf: &FixedBuf<SqlDecimal>) -> usize {
  let big_cnt = buf
    .value_li
    .iter()
    .filter(|value| matches!(value, SqlDecimal::Big(_)))
    .count();
  buf.byte_len().saturating_add(big_cnt.saturating_mul(64))
}

/// Owns one UTF-8 text value; short strings stay inline in `LocalHipStr`.
fn text_owned(raw: &[u8]) -> Option<LocalHipStr<'static>> {
  let text = from_utf8(raw).ok()?;
  Some(LocalHipStr::from(text))
}

impl ColumnVec {
  /// Converts a fixed decimal lane into the legacy lane losslessly.
  pub(super) fn promote_decimal_to_legacy(&mut self) {
    let (ty, scale, old64, old128) = match self {
      Self::Decimal64 { buf, scale, .. } => (
        buf.ty,
        *scale,
        Some(replace(buf, FixedBuf::with_capacity(buf.ty, 0))),
        None,
      ),
      Self::Decimal128 { buf, scale, .. } => (
        buf.ty,
        *scale,
        None,
        Some(replace(buf, FixedBuf::with_capacity(buf.ty, 0))),
      ),
      _ => return,
    };
    let capacity = old64.as_ref().map_or(0, |buf| buf.len())
      + old128.as_ref().map_or(0, |buf| buf.len());
    let mut next = FixedBuf::with_capacity(ty, capacity);
    if let Some(old) = old64 {
      for (row, &value) in old.value_li.iter().enumerate() {
        if old.is_null(row) {
          push_fixed_null(&mut next, SqlDecimal::from(0_i64));
        } else {
          next.push(SqlDecimal::small(i128::from(value), scale));
        }
      }
    }
    if let Some(old) = old128 {
      for (row, &value) in old.value_li.iter().enumerate() {
        if old.is_null(row) {
          push_fixed_null(&mut next, SqlDecimal::from(0_i64));
        } else {
          next.push(SqlDecimal::small(value, scale));
        }
      }
    }
    *self = Self::Decimal(next);
  }
}

impl DataChunk {
  /// Borrows the contiguous 64-bit decimal coefficients and scale.
  #[inline]
  pub fn decimal64_lane(&self, col: usize) -> Option<(&[i64], i16)> {
    self.col_li.get(col)?.decimal64_lane()
  }

  /// Borrows the contiguous 128-bit decimal coefficients and scale.
  #[inline]
  pub fn decimal128_lane(&self, col: usize) -> Option<(&[i128], i16)> {
    self.col_li.get(col)?.decimal128_lane()
  }
}
