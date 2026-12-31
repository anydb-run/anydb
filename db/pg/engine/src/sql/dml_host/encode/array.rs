//! Array value coercion shared by assignment, lookup and DML array columns.

use std::borrow::Cow;

use anydb_base::{Datum, OwnedDatum, SqlArray, SqlArrayBuilder};
use anydb_catalog::ColumnMeta;
use anydb_pg_err::{SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_STRING_DATA_RIGHT_TRUNCATION};
use anydb_pg_proto::{PgResult, datum_matches, decode_pg_array_text, pg_error};
use anydb_spi_type::{CharacterWidth, SqlType};

use super::*;
use crate::sql::exec_bridge::internal;

/// Character assignments validate before any index key or stored row is built.
pub(super) fn fit_character(
  ty: SqlType,
  width: CharacterWidth,
  text: &str,
) -> PgResult<Cow<'_, str>> {
  if ty == SqlType::Bpchar {
    return width.assign_fixed(text).map_err(|_| {
      pg_error(
        SQLSTATE_STRING_DATA_RIGHT_TRUNCATION,
        format!("value too long for type character({})", width.get()),
      )
    });
  }
  width
    .assign(text)
    .map(Cow::Borrowed)
    .map_err(|err| pg_error(SQLSTATE_STRING_DATA_RIGHT_TRUNCATION, err.to_string()))
}

/// Whether an element type stores its own compact binary datum payload.
const fn is_compact_elem(elem: SqlType) -> bool {
  matches!(
    elem,
    SqlType::Bit
      | SqlType::VarBit
      | SqlType::MacAddr
      | SqlType::MacAddr8
      | SqlType::Hash16
      | SqlType::Hash32
      | SqlType::TsVector
      | SqlType::TsQuery
  )
}

/// Whether one coerced compact datum satisfies its array element type.
const fn compact_elem_matches(elem: SqlType, actual: SqlType) -> bool {
  match elem {
    SqlType::Bit | SqlType::VarBit => matches!(actual, SqlType::Bit | SqlType::VarBit),
    SqlType::MacAddr => matches!(actual, SqlType::MacAddr),
    SqlType::MacAddr8 => matches!(actual, SqlType::MacAddr8),
    SqlType::Hash16 => matches!(actual, SqlType::Hash16),
    SqlType::Hash32 => matches!(actual, SqlType::Hash32),
    SqlType::TsVector => matches!(actual, SqlType::TsVector),
    SqlType::TsQuery => matches!(actual, SqlType::TsQuery),
    _ => false,
  }
}

/// Use the same element assignment for decoded, literal and converted arrays.
pub(super) fn coerce_array(
  col: &ColumnMeta,
  value: OwnedDatum,
  assignment: bool,
) -> PgResult<OwnedDatum> {
  let elem = col.elem_type.or_else(|| col.pg_type.array_element());
  let arr = match value {
    OwnedDatum::Array(arr) => arr,
    OwnedDatum::Text(text) => {
      let elem_type = match elem {
        Some(elem) => elem,
        None => SqlType::Text,
      };
      decode_pg_array_text(elem_type, text.as_bytes())
        .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?
    }
    _ => return Err(pg_error("42804", "column requires an array value")),
  };
  let Some(elem) = elem else {
    return Ok(OwnedDatum::Array(arr));
  };
  let view = arr.as_ref();
  let typmod = if assignment
    && matches!(
      elem,
      SqlType::Varchar | SqlType::Bpchar | SqlType::Bit | SqlType::VarBit
    ) {
    col.typmod
  } else {
    -1
  };
  if view.elem_type() == elem && !is_compact_elem(elem) {
    let Some(width) = CharacterWidth::from_typmod(typmod) else {
      return Ok(OwnedDatum::Array(arr));
    };
    if elem == SqlType::Varchar && !varchar_array_needs_trim(&arr, width)? {
      return Ok(OwnedDatum::Array(arr));
    }
  }
  if view.is_empty() {
    return Ok(OwnedDatum::Array(SqlArray::empty(elem)));
  }
  let mut target = ColumnMeta::new(col.col_id, col.name.as_str(), elem);
  target.typmod = typmod;
  let mut dim_li = Vec::with_capacity(view.ndim());
  let mut lbound_li = Vec::with_capacity(view.ndim());
  for axis in 0..view.ndim() {
    dim_li.push(
      view
        .dim_len(axis)
        .ok_or_else(|| internal("array dimension length missing"))?,
    );
    lbound_li.push(
      view
        .lbound(axis)
        .ok_or_else(|| internal("array lower bound missing"))?,
    );
  }
  let mut builder = SqlArrayBuilder::with_dim_li(elem, &dim_li, &lbound_li, view.has_null(), 0)
    .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
  for idx in 0..view.len() {
    if matches!(elem, SqlType::Varchar | SqlType::Bpchar)
      && let Some(width) = CharacterWidth::from_typmod(typmod)
      && let Some(text) = view.get_str(idx)
    {
      let fitted = fit_character(elem, width, text)?;
      builder
        .push_datum(Datum::Text(&fitted))
        .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
      continue;
    }
    let item = view
      .get_owned(idx)
      .ok_or_else(|| internal("invalid array element"))?;
    let coerced = coerce_for_column(&target, item)?;
    if !coerced.is_null()
      && !coerced
        .as_datum()
        .sql_type()
        .is_some_and(|actual| datum_matches(elem, actual) || compact_elem_matches(elem, actual))
    {
      return Err(pg_error("42804", "array element type mismatch"));
    }
    builder
      .push_datum(coerced.as_datum())
      .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
  }
  builder
    .finish()
    .map(OwnedDatum::Array)
    .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))
}
