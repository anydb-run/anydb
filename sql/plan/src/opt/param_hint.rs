//! Static hints for `ExprNode::Param` runtime slots.
//!
//! A `Param` indexes the plan's slot pool rather than the parameter table, so
//! one slot may hold a runtime parameter, a bound literal, an aggregate result
//! or a subquery result. Only a bound literal carries the value the coprocessor
//! compiler can inline; every other slot keeps a type-only hint and stays local.

use anydb_base::SqlType;
use anydb_expr::{ColumnHint, ParamValue};

use crate::ir::{BoundValue, ParamInfo, Slot};

/// Type and bound value hints indexed by runtime slot.
pub fn param_schema_hint<'a>(
  slot_li: &'a [Slot],
  param_li: &'a [ParamInfo],
) -> (Vec<ColumnHint>, Vec<Option<ParamValue<'a>>>) {
  let mut hint_li = Vec::with_capacity(slot_li.len());
  let mut value_li = Vec::with_capacity(slot_li.len());
  for slot in slot_li {
    let (hint, value) = slot_hint(slot, param_li);
    hint_li.push(hint);
    value_li.push(value);
  }
  (hint_li, value_li)
}

/// Hint of one runtime slot.
fn slot_hint<'a>(slot: &'a Slot, param_li: &[ParamInfo]) -> (ColumnHint, Option<ParamValue<'a>>) {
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
    // Temporal literals reach the local evaluator through a dialect-specific
    // parse, so the coprocessor cannot reproduce them byte for byte.
    Slot::Literal(BoundValue::Temporal(_)) => (ColumnHint::new(SqlType::Timestamp), None),
    Slot::Param(index) => {
      let kind = param_li
        .get(*index as usize)
        .map_or(SqlType::Unknown, |param| param.sql_type);
      (ColumnHint::new(unknown_as_text(kind)), None)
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
