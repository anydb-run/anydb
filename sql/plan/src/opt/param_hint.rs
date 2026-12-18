//! Static hints for `ExprNode::Param` runtime slots.
//!
//! A `Param` indexes the plan's slot pool rather than the parameter table, so
//! one slot may hold a runtime parameter, a bound literal, an aggregate result
//! or a subquery result. Only a bound literal carries the value the coprocessor
//! compiler can inline; every other slot keeps a type-only hint and stays local.

use core::str::from_utf8;

use anydb_base::{OwnedDatum, SqlDecimal, SqlType};
use anydb_expr::{ColumnHint, ParamValue};

use crate::ir::{BoundValue, ParamInfo, Slot};

/// Type and bound value hints indexed by runtime slot.
pub fn param_schema_hint<'a>(
  slot_li: &'a [Slot],
  param_li: &'a [ParamInfo],
) -> (Vec<ColumnHint>, Vec<Option<ParamValue<'a>>>) {
  param_schema_hint_with_value(slot_li, param_li, &[])
}

/// Type and bound value hints indexed by runtime slot, including values of
/// runtime parameters supplied by the current execution.
pub fn param_schema_hint_with_value<'a>(
  slot_li: &'a [Slot],
  param_li: &'a [ParamInfo],
  param_value_li: &'a [OwnedDatum],
) -> (Vec<ColumnHint>, Vec<Option<ParamValue<'a>>>) {
  let mut hint_li = Vec::with_capacity(slot_li.len());
  let mut value_li = Vec::with_capacity(slot_li.len());
  for slot in slot_li {
    let (hint, value) = slot_hint(slot, param_li, param_value_li);
    hint_li.push(hint);
    value_li.push(value);
  }
  (hint_li, value_li)
}

/// Borrows one runtime parameter as a pushdown value when its family is
/// representable without allocation.
fn param_value_of(datum: &OwnedDatum) -> Option<ParamValue<'_>> {
  match datum {
    OwnedDatum::Text(text) => Some(ParamValue::Text(text.as_str())),
    OwnedDatum::Bytea(raw) => Some(ParamValue::Bytea(raw.as_slice())),
    OwnedDatum::Bool(value) => Some(ParamValue::Bool(*value)),
    OwnedDatum::Int1(value) => Some(ParamValue::Int(i64::from(*value))),
    OwnedDatum::Int2(value) => Some(ParamValue::Int(i64::from(*value))),
    OwnedDatum::Int4(value) => Some(ParamValue::Int(i64::from(*value))),
    OwnedDatum::Int8(value) => Some(ParamValue::Int(*value)),
    OwnedDatum::Uint1(value) => Some(ParamValue::Uint(u64::from(*value))),
    OwnedDatum::Uint2(value) => Some(ParamValue::Uint(u64::from(*value))),
    OwnedDatum::Uint4(value) => Some(ParamValue::Uint(u64::from(*value))),
    OwnedDatum::Uint8(value) => Some(ParamValue::Uint(*value)),
    OwnedDatum::Oid(value) => Some(ParamValue::Uint(u64::from(*value))),
    OwnedDatum::Float4(value) => Some(ParamValue::Float(f64::from(*value).to_bits())),
    OwnedDatum::Float8(value) => Some(ParamValue::Float(value.to_bits())),
    OwnedDatum::Numeric(value) => Some(ParamValue::NumericDecimal(value)),
    OwnedDatum::Date(day) => Some(ParamValue::Date(*day)),
    OwnedDatum::Timestamp(value) => Some(ParamValue::Timestamp(value.as_microsecond())),
    _ => None,
  }
}

/// Hint of one runtime slot.
fn slot_hint<'a>(
  slot: &'a Slot,
  param_li: &[ParamInfo],
  param_value_li: &'a [OwnedDatum],
) -> (ColumnHint, Option<ParamValue<'a>>) {
  match slot {
    Slot::Literal(BoundValue::Text(text)) => {
      (ColumnHint::new(SqlType::Text), Some(ParamValue::Text(text)))
    }
    Slot::Literal(BoundValue::Bytea(raw)) => (
      ColumnHint::new(SqlType::Bytea),
      Some(ParamValue::Bytea(raw)),
    ),
    // A decimal literal is bounded by its own source notation. An over-wide
    // or exponent-form value cannot be proven inside `MyDecimal`, so it keeps
    // the unbounded hint and stays local.
    Slot::Literal(BoundValue::Numeric(text)) => match numeric_hint(text) {
      Some(hint) => (hint, Some(ParamValue::Numeric(text))),
      None => (ColumnHint::new(SqlType::Numeric), None),
    },
    Slot::Literal(BoundValue::Date(day)) => {
      (ColumnHint::new(SqlType::Date), Some(ParamValue::Date(*day)))
    }
    Slot::Literal(BoundValue::Timestamp(micro)) => (
      ColumnHint::new(SqlType::Timestamp),
      Some(ParamValue::Timestamp(*micro)),
    ),
    // An interval has no scalar wire literal in the coprocessor compiler, so
    // interval-bound predicates stay on the coordinator.
    Slot::Literal(BoundValue::Interval(_)) => (ColumnHint::new(SqlType::Interval), None),
    Slot::Param(index) => {
      let kind = param_li
        .get(*index as usize)
        .map_or(SqlType::Unknown, |param| param.sql_type);
      let datum = param_value_li.get(*index as usize);
      let value = datum.and_then(param_value_of);
      let hint = match datum {
        Some(OwnedDatum::Numeric(decimal)) if kind == SqlType::Numeric => {
          numeric_decimal_hint(decimal).unwrap_or_else(|| ColumnHint::new(SqlType::Numeric))
        }
        _ => ColumnHint::new(unknown_as_text(kind)),
      };
      (hint, value)
    }
    Slot::Aggregate(_) | Slot::Window(_) | Slot::OuterRef(_) | Slot::Subquery(_) => {
      (ColumnHint::new(SqlType::Text), None)
    }
  }
}

/// Untyped slots compare through their text rendering.
const fn unknown_as_text(kind: SqlType) -> SqlType {
  if matches!(kind, SqlType::Unknown) {
    SqlType::Text
  } else {
    kind
  }
}

/// Bounded `numeric` hint derived from one already decoded decimal value.
fn numeric_decimal_hint(value: &SqlDecimal) -> Option<ColumnHint> {
  if !value.is_finite() {
    return None;
  }
  let mut raw = Vec::new();
  value.write_text_bytes(&mut raw);
  numeric_hint(from_utf8(&raw).ok()?)
}

/// Bounded `numeric` hint of a plain decimal literal in source notation.
///
/// The accepted grammar matches the `anydb_tuple` decimal encoder: an optional
/// leading minus, at least one integer digit, then an optional fraction. A plus
/// sign or a missing integer part would be rejected by the encoder, so the
/// classifier must not promise a pushdown for it.
fn numeric_hint(text: &str) -> Option<ColumnHint> {
  let bytes = text.as_bytes();
  let body = bytes.strip_prefix(b"-").unwrap_or(bytes);
  let (int_raw, frac) = match body.iter().position(|byte| *byte == b'.') {
    Some(dot) => (&body[..dot], &body[dot + 1..]),
    None => (body, &body[body.len()..]),
  };
  if int_raw.is_empty()
    || !int_raw.iter().all(u8::is_ascii_digit)
    || !frac.iter().all(u8::is_ascii_digit)
  {
    return None;
  }
  let int_significant = int_raw.iter().skip_while(|byte| **byte == b'0').count();
  let scale = u16::try_from(frac.len()).ok()?;
  let precision = u16::try_from(int_significant.saturating_add(frac.len()))
    .ok()?
    .max(1);
  Some(ColumnHint::numeric(precision, scale))
}
