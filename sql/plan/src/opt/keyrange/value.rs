//! Typed literal decoding, memcomparable encoding, and bound ordering helpers.

use core::cmp::Ordering;
use std::{borrow::Cow, str};

use anydb_base::{KeyBound, KeyRange};
use anydb_expr::{ExprId, ExprNode, ParamValue, UnaryOp};
use anydb_spi_type::SqlType;
use anydb_tuple::{KeyDatum, encode_key};

use super::{is_lossless_text_cast, is_text_cast_type, is_text_type};
use crate::{
  Error, Result,
  ir::{BoundValue, PlanRef, Slot},
};

/// A typed literal used to build a memcomparable key bound.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum RangeValue {
  Bool(bool),
  Int(i128),
  Uint(u128),
  Float(f64),
  Raw(Vec<u8>),
}

/// Canonical empty range produced when an integer bound overflows its domain.
pub(super) fn empty_range() -> KeyRange {
  KeyRange::with_bound(
    KeyBound::Included(Vec::new()),
    KeyBound::Excluded(Vec::new()),
  )
}

impl RangeValue {
  pub(super) fn as_text(&self) -> Option<&str> {
    match self {
      Self::Raw(raw) => str::from_utf8(raw).ok(),
      _ => None,
    }
  }

  fn negate(self) -> Option<Self> {
    match self {
      Self::Int(value) => value.checked_neg().map(Self::Int),
      Self::Float(value) => Some(Self::Float(-value)),
      Self::Uint(value) => i128::try_from(value).ok().map(|value| Self::Int(-value)),
      Self::Bool(_) | Self::Raw(_) => None,
    }
  }
}

fn param_range_value(value: &ParamValue<'_>) -> Option<RangeValue> {
  match value {
    ParamValue::Text(text) => Some(RangeValue::Raw(Vec::from(text.as_bytes()))),
    ParamValue::Bytea(raw) => Some(RangeValue::Raw(raw.to_vec())),
    ParamValue::Int(value) => Some(RangeValue::Int(i128::from(*value))),
    ParamValue::Uint(value) => Some(RangeValue::Uint(u128::from(*value))),
    ParamValue::Float(bits) => Some(RangeValue::Float(f64::from_bits(*bits))),
    ParamValue::Bool(value) => Some(RangeValue::Bool(*value)),
    // Decimal and temporal key bounds require exact typed range encoding, so an
    // unpruned predicate is safer than an approximate range.
    ParamValue::Numeric(_)
    | ParamValue::NumericDecimal(_)
    | ParamValue::Date(_)
    | ParamValue::Timestamp(_) => None,
  }
}

pub(super) fn literal_value(
  plan: &PlanRef<'_>,
  id: ExprId,
  param_value_li: &[Option<ParamValue<'_>>],
) -> Option<RangeValue> {
  match plan.expr.node(id)? {
    ExprNode::Bool(value) => Some(RangeValue::Bool(*value)),
    ExprNode::Int1(value) => Some(RangeValue::Int(i128::from(*value))),
    ExprNode::Int2(value) => Some(RangeValue::Int(i128::from(*value))),
    ExprNode::Int4(value) => Some(RangeValue::Int(i128::from(*value))),
    ExprNode::Int8(value) => Some(RangeValue::Int(i128::from(*value))),
    ExprNode::Int128(value) => Some(RangeValue::Int(value.get())),
    ExprNode::Uint1(value) => Some(RangeValue::Uint(u128::from(*value))),
    ExprNode::Uint2(value) => Some(RangeValue::Uint(u128::from(*value))),
    ExprNode::Uint4(value) => Some(RangeValue::Uint(u128::from(*value))),
    ExprNode::Uint8(value) => Some(RangeValue::Uint(u128::from(*value))),
    ExprNode::Uint128(value) => Some(RangeValue::Uint(value.get())),
    ExprNode::Float4(value) => Some(RangeValue::Float(f64::from(*value))),
    ExprNode::Float8(value) => Some(RangeValue::Float(*value)),
    ExprNode::Text(value) => Some(RangeValue::Raw(Vec::from(value.as_bytes()))),
    // A cast is only peeled when it does not reinterpret the literal; a
    // `CAST('5' AS int8)` must keep its integer key encoding or stay unpruned.
    ExprNode::Cast { arg, to, type_mod } => {
      if *type_mod >= 0 {
        return None;
      }
      let from_ty = plan.expr_ty(*arg).sql_type;
      let value = literal_value(plan, *arg, param_value_li)?;
      if is_text_cast_type(from_ty)
        && is_text_cast_type(*to)
        && !is_lossless_text_cast(from_ty, *to, *type_mod)
      {
        return None;
      }
      cast_value(value, *to)
    }
    ExprNode::Unary {
      op: UnaryOp::Neg,
      arg,
    } => literal_value(plan, *arg, param_value_li)?.negate(),
    ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize)? {
      Slot::Literal(BoundValue::Text(text)) => Some(RangeValue::Raw(Vec::from(text.as_bytes()))),
      Slot::Literal(BoundValue::Bytea(raw)) => Some(RangeValue::Raw(raw.clone())),
      // `numeric` and temporal bounds require exact typed encoding, so they are
      // not pruned rather than encoded incorrectly.
      Slot::Literal(BoundValue::Numeric(_))
      | Slot::Literal(BoundValue::Date(_))
      | Slot::Literal(BoundValue::Timestamp(_))
      | Slot::Literal(BoundValue::Interval(_)) => None,
      Slot::Param(_) => param_range_value(param_value_li.get(*slot as usize)?.as_ref()?),
      _ => None,
    },
    _ => None,
  }
}

/// Converts a literal through a cast only when the resulting value and key
/// encoding stay exact.
///
/// A narrowing integer cast that overflows and a cast that reinterprets the
/// bytes both return `None`, so the predicate stays unpruned rather than
/// pruning with a value the column can never hold.
pub(super) fn cast_value(value: RangeValue, to: SqlType) -> Option<RangeValue> {
  match (value, to) {
    (RangeValue::Int(value), ty) if is_int_type(ty) => {
      signed_fits(ty, value).then_some(RangeValue::Int(value))
    }
    (RangeValue::Uint(value), ty) if is_uint_type(ty) => {
      unsigned_fits(ty, value).then_some(RangeValue::Uint(value))
    }
    (RangeValue::Int(value), ty) if is_uint_type(ty) => u128::try_from(value)
      .ok()
      .filter(|value| unsigned_fits(ty, *value))
      .map(RangeValue::Uint),
    (RangeValue::Uint(value), ty) if is_int_type(ty) => {
      unsigned_fits_signed(ty, value).then_some(RangeValue::Int(value as i128))
    }
    (RangeValue::Raw(value), ty) if is_text_type(ty) => Some(RangeValue::Raw(value)),
    (RangeValue::Int(value), SqlType::Int128) => Some(RangeValue::Int(value)),
    (RangeValue::Uint(value), SqlType::Int128) => i128::try_from(value).ok().map(RangeValue::Int),
    (RangeValue::Int(value), SqlType::Uint128) => u128::try_from(value).ok().map(RangeValue::Uint),
    (RangeValue::Uint(value), SqlType::Uint128) => Some(RangeValue::Uint(value)),
    // `float4` rounds to the nearest `f32`, including an overflow to
    // infinity, so the bound must use the rounded value.
    (RangeValue::Int(value), SqlType::Float4) => Some(RangeValue::Float(f32_round(value as f64))),
    (RangeValue::Uint(value), SqlType::Float4) => Some(RangeValue::Float(f32_round(value as f64))),
    (RangeValue::Float(value), SqlType::Float4) => Some(RangeValue::Float(f32_round(value))),
    (RangeValue::Int(value), SqlType::Float8) => Some(RangeValue::Float(value as f64)),
    (RangeValue::Uint(value), SqlType::Float8) => Some(RangeValue::Float(value as f64)),
    (RangeValue::Float(value), SqlType::Float8) => Some(RangeValue::Float(value)),
    _ => None,
  }
}

/// Rounds one `f64` the way a `float4` cast does.
fn f32_round(value: f64) -> f64 {
  f64::from(value as f32)
}

/// Largest value a signed column type stores.
pub(super) const fn signed_max(ty: SqlType) -> Option<i128> {
  match ty {
    SqlType::Int1 => Some(i8::MAX as i128),
    SqlType::Int2 => Some(i16::MAX as i128),
    SqlType::Int4 => Some(i32::MAX as i128),
    SqlType::Int8 => Some(i64::MAX as i128),
    _ => None,
  }
}

/// Largest value an unsigned column type stores.
pub(super) const fn unsigned_max(ty: SqlType) -> Option<u128> {
  match ty {
    SqlType::Uint1 => Some(u8::MAX as u128),
    SqlType::Uint2 => Some(u16::MAX as u128),
    SqlType::Uint4 | SqlType::Oid => Some(u32::MAX as u128),
    SqlType::Uint8 => Some(u64::MAX as u128),
    _ => None,
  }
}

/// Whether `value` fits one signed column type.
fn signed_fits(ty: SqlType, value: i128) -> bool {
  signed_max(ty).is_some_and(|max| value >= -max - 1 && value <= max)
}

/// Whether `value` fits one unsigned column type.
fn unsigned_fits(ty: SqlType, value: u128) -> bool {
  unsigned_max(ty).is_some_and(|max| value <= max)
}

/// Whether an unsigned value fits one signed column type.
fn unsigned_fits_signed(ty: SqlType, value: u128) -> bool {
  signed_max(ty).is_some_and(|max| value <= max as u128)
}

/// Encodes one literal as a memcomparable key column without any prefix.
pub(super) fn encode_col(col_ty: SqlType, value: &RangeValue) -> Result<Option<Vec<u8>>> {
  let Some(datum) = key_datum(col_ty, value) else {
    return Ok(None);
  };
  let mut out = Vec::new();
  encode_key(&datum, &mut out).map_err(|_| Error::Internal("memcomparable key encoding"))?;
  Ok(Some(out))
}

/// Maps a literal to the key datum the index encoder uses for `col_ty`.
pub(super) fn key_datum<'a>(col_ty: SqlType, value: &'a RangeValue) -> Option<KeyDatum<'a>> {
  match (col_ty, value) {
    (SqlType::Bool, RangeValue::Bool(value)) => Some(KeyDatum::Int(i64::from(*value))),
    // A value outside the declared width cannot equal any stored key of that
    // type, so the predicate stays unpruned instead of wrapping the literal.
    (ty, RangeValue::Int(value)) if is_int_type(ty) => {
      signed_fits(ty, *value).then_some(KeyDatum::Int(*value as i64))
    }
    (ty, RangeValue::Uint(value)) if is_int_type(ty) => {
      unsigned_fits_signed(ty, *value).then_some(KeyDatum::Int(*value as i64))
    }
    (ty, RangeValue::Uint(value)) if is_uint_type(ty) => {
      unsigned_fits(ty, *value).then_some(KeyDatum::Uint(*value as u64))
    }
    (ty, RangeValue::Int(value)) if is_uint_type(ty) => u128::try_from(*value)
      .ok()
      .filter(|value| unsigned_fits(ty, *value))
      .map(|value| KeyDatum::Uint(value as u64)),
    (SqlType::Int128, RangeValue::Int(value)) => Some(KeyDatum::Bytea(Cow::Owned(
      ((*value as u128) ^ (1_u128 << 127)).to_be_bytes().to_vec(),
    ))),
    (SqlType::Uint128, RangeValue::Uint(value)) => {
      Some(KeyDatum::Bytea(Cow::Owned(value.to_be_bytes().to_vec())))
    }
    (SqlType::Uint128, RangeValue::Int(value)) => {
      let value = u128::try_from(*value).ok()?;
      Some(KeyDatum::Bytea(Cow::Owned(value.to_be_bytes().to_vec())))
    }
    (SqlType::Int128, RangeValue::Uint(value)) => {
      let value = i128::try_from(*value).ok()?;
      Some(KeyDatum::Bytea(Cow::Owned(
        ((value as u128) ^ (1_u128 << 127)).to_be_bytes().to_vec(),
      )))
    }
    (ty, RangeValue::Float(value)) if is_float_type(ty) => Some(KeyDatum::Float(*value)),
    (ty, RangeValue::Int(value)) if is_float_type(ty) => Some(KeyDatum::Float(*value as f64)),
    (ty, RangeValue::Uint(value)) if is_float_type(ty) => Some(KeyDatum::Float(*value as f64)),
    (ty, RangeValue::Raw(value)) if is_text_type(ty) => {
      Some(KeyDatum::Bytea(Cow::Borrowed(value.as_slice())))
    }
    _ => None,
  }
}

pub(super) const fn is_int_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8
  )
}

pub(super) const fn is_uint_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Oid
  )
}

const fn is_float_type(ty: SqlType) -> bool {
  matches!(ty, SqlType::Float4 | SqlType::Float8)
}

/// Whether one key column encodes as a tag byte plus one ordered 64-bit tail.
pub(super) const fn is_fixed_tail_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Bool
      | SqlType::Float4
      | SqlType::Float8
      | SqlType::Date
      | SqlType::Time
      | SqlType::Timestamp
      | SqlType::TimestampTz
      | SqlType::Year
  )
}

pub(super) const fn signed_int_rank(ty: SqlType) -> Option<u8> {
  match ty {
    SqlType::Int1 => Some(1),
    SqlType::Int2 => Some(2),
    SqlType::Int4 => Some(3),
    SqlType::Int8 => Some(4),
    SqlType::Int128 => Some(5),
    _ => None,
  }
}

pub(super) const fn unsigned_int_rank(ty: SqlType) -> Option<u8> {
  match ty {
    SqlType::Uint1 => Some(1),
    SqlType::Uint2 => Some(2),
    SqlType::Uint4 | SqlType::Oid => Some(3),
    SqlType::Uint8 => Some(4),
    SqlType::Uint128 => Some(5),
    _ => None,
  }
}

pub(super) fn lower_cmp(left: &KeyBound, right: &KeyBound) -> Ordering {
  match (left, right) {
    (KeyBound::Unbounded, KeyBound::Unbounded) => Ordering::Equal,
    (KeyBound::Unbounded, _) => Ordering::Less,
    (_, KeyBound::Unbounded) => Ordering::Greater,
    (KeyBound::Included(left), KeyBound::Included(right))
    | (KeyBound::Excluded(left), KeyBound::Excluded(right)) => left.cmp(right),
    (KeyBound::Included(left), KeyBound::Excluded(right)) => left.cmp(right).then(Ordering::Less),
    (KeyBound::Excluded(left), KeyBound::Included(right)) => {
      left.cmp(right).then(Ordering::Greater)
    }
  }
}

/// Total order of upper bounds: `Excluded(k) < Included(k) < Unbounded`, with
/// key bytes compared before inclusiveness.
pub(super) fn upper_cmp(left: &KeyBound, right: &KeyBound) -> Ordering {
  match (left, right) {
    (KeyBound::Unbounded, KeyBound::Unbounded) => Ordering::Equal,
    (KeyBound::Unbounded, _) => Ordering::Greater,
    (_, KeyBound::Unbounded) => Ordering::Less,
    (KeyBound::Included(left), KeyBound::Included(right))
    | (KeyBound::Excluded(left), KeyBound::Excluded(right)) => left.cmp(right),
    (KeyBound::Included(left), KeyBound::Excluded(right)) => {
      left.cmp(right).then(Ordering::Greater)
    }
    (KeyBound::Excluded(left), KeyBound::Included(right)) => left.cmp(right).then(Ordering::Less),
  }
}

pub(super) fn overlaps(left: &KeyRange, right: &KeyRange) -> bool {
  match (&left.end, &right.begin) {
    (KeyBound::Unbounded, _) => true,
    (_, KeyBound::Unbounded) => true,
    (KeyBound::Included(end), KeyBound::Included(begin))
    | (KeyBound::Included(end), KeyBound::Excluded(begin))
    | (KeyBound::Excluded(end), KeyBound::Included(begin)) => end >= begin,
    (KeyBound::Excluded(end), KeyBound::Excluded(begin)) => end > begin,
  }
}
