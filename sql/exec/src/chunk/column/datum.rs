//! Scalar datum read/write codec, coercion and decimal promotion for [`ColumnVec`].

use core::{mem::replace, str::from_utf8};

use anydb_base::{
  CompactI128, CompactU128, Datum, Hash16, Hash32, JsonbDoc, JsonbRef, OwnedDatum, SqlDecimal,
  SqlInterval,
};
use anydb_spi_type::SqlType;
use hipstr::{LocalHipByt, LocalHipStr};
use jiff::Timestamp;
use uuid::Uuid;

use super::{
  ColumnVec,
  buf::{FixedBuf, OwnedBuf, push_fixed_null},
  gather::fixed_decimal_cache,
};
use crate::error::Result;

impl ColumnVec {
  /// Checks that one more value fits without mutating the lane.
  pub fn check_push(&self, value: Datum<'_>) -> Result<()> {
    match (self, value) {
      (Self::Text(buf), Datum::Text(text)) => buf.check_push(text.len()),
      (Self::Bytea(buf), Datum::Bytea(raw)) => buf.check_push(raw.len()),
      (Self::Bytea(buf), Datum::Hash16(_)) => buf.check_push(16),
      (Self::Bytea(buf), Datum::Hash32(_)) => buf.check_push(32),
      (Self::Jsonb(buf), Datum::Jsonb(doc)) => buf.check_push(doc.as_bytes().len()),
      _ => Ok(()),
    }
  }

  /// Checks that `extra` variable-width bytes fit the lane without mutation.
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
      (Self::Bytea(buf), value) => {
        let bytes: &[u8] = match (buf.ty, &value) {
          (SqlType::Hash16, Datum::Hash16(v)) => v.as_bytes(),
          (SqlType::Hash32, Datum::Hash32(v)) => v.as_slice(),
          (ty, Datum::Bytea(v)) if !matches!(ty, SqlType::Hash16 | SqlType::Hash32) => v,
          _ => return Ok(false),
        };
        return buf.push(bytes).map(|()| true);
      }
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
      Self::Bytea(buf) => match buf.ty {
        SqlType::Hash16 => Datum::Hash16(Hash16::from_slice(buf.slice(row)).ok()?),
        SqlType::Hash32 => Datum::Hash32(buf.slice(row).try_into().ok()?),
        _ => Datum::Bytea(buf.slice(row)),
      },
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
      Self::Text(buf) => OwnedDatum::Text(LocalHipStr::from(from_utf8(buf.slice(row)).ok()?)),
      Self::Bytea(buf) => match buf.ty {
        SqlType::Hash16 => OwnedDatum::Hash16(Hash16::from_slice(buf.slice(row)).ok()?),
        SqlType::Hash32 => OwnedDatum::Hash32(Box::new(Hash32::from_slice(buf.slice(row)).ok()?)),
        _ => OwnedDatum::Bytea(LocalHipByt::from(buf.slice(row))),
      },
      Self::Jsonb(buf) => OwnedDatum::Jsonb(JsonbDoc::from_vec(buf.slice(row).to_vec())?),
      Self::Owned(buf) => buf.value_li.get(row)?.clone(),
    })
  }

  /// Promotes a fixed-scale decimal lane into `Self::Decimal` and appends `value`.
  pub(super) fn promote_and_push_decimal(&mut self, value: SqlDecimal) {
    let ty = self.ty();
    match replace(self, Self::Decimal(FixedBuf::with_capacity(ty, 0))) {
      Self::Decimal64 { buf, scale, .. } => {
        let mut next = FixedBuf::with_capacity(ty, buf.len().saturating_add(1));
        push_small_rows(&mut next, buf, scale);
        next.push(value);
        *self = Self::Decimal(next);
      }
      Self::Decimal128 { buf, scale, .. } => {
        let mut next = FixedBuf::with_capacity(ty, buf.len().saturating_add(1));
        push_small_rows(&mut next, buf, scale);
        next.push(value);
        *self = Self::Decimal(next);
      }
      Self::Decimal(mut buf) => {
        buf.push(value);
        *self = Self::Decimal(buf);
      }
      other => *self = other,
    }
  }
}

fn push_small_rows<T: Copy + Into<i128>>(
  next: &mut FixedBuf<SqlDecimal>,
  old: FixedBuf<T>,
  scale: i16,
) {
  for (row, &value) in old.value_li.iter().enumerate() {
    if old.is_null(row) {
      push_fixed_null(next, SqlDecimal::from(0_i64));
    } else {
      next.push(SqlDecimal::small(value.into(), scale));
    }
  }
}
