//! Row encoding, column remapping and value coercion shared by every DML path.

use std::borrow::Cow;

use anydb_spi_type::CharacterWidth;

use self::{
  array::{coerce_array, fit_character},
  bit::coerce_bit_datum,
  int::coerce_integer_datum,
  scalar::{coerce_mac_or_ts, numeric_from_float, reg_range_error, syntax_err},
};
use super::*;

mod array;
mod bit;
mod int;
mod scalar;

/// Whether a scalar type is one of the PostgreSQL OID-alias register types.
const fn is_reg_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Regproc
      | SqlType::Regprocedure
      | SqlType::Regoper
      | SqlType::Regoperator
      | SqlType::Regclass
      | SqlType::Regtype
      | SqlType::Regconfig
      | SqlType::Regdictionary
      | SqlType::Regnamespace
      | SqlType::Regrole
      | SqlType::Regcollation
  )
}

/// Whether text is stored verbatim for `ty` without parsing or canonicalization.
const fn is_text_payload_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Char
      | SqlType::Name
      | SqlType::Cstring
      | SqlType::Unknown
      | SqlType::Json
      | SqlType::Xml
      | SqlType::Clob
      | SqlType::Citext
      | SqlType::Hstore
  )
}

/// Single source of truth for column types with a symmetric Row v2 codec.
///
/// Unsupported geometric, range and pseudo types must be rejected before a
/// table or write reaches storage; accepting one would make every later read
/// fail row decoding.
pub(crate) const fn is_persistable_type(ty: SqlType) -> bool {
  if ty.is_array() {
    return !matches!(ty, SqlType::Int2Vector | SqlType::OidVector)
      && matches!(
        ty.array_element(),
        Some(
          SqlType::Bool
            | SqlType::Bytea
            | SqlType::Char
            | SqlType::Name
            | SqlType::Int1
            | SqlType::Int2
            | SqlType::Int4
            | SqlType::Int8
            | SqlType::Int128
            | SqlType::Uint1
            | SqlType::Uint2
            | SqlType::Uint4
            | SqlType::Uint8
            | SqlType::Uint128
            | SqlType::Oid
            | SqlType::Xid
            | SqlType::Cid
            | SqlType::Text
            | SqlType::Bpchar
            | SqlType::Varchar
            | SqlType::Float4
            | SqlType::Float8
            | SqlType::Inet
            | SqlType::Cidr
            | SqlType::Timestamp
            | SqlType::Date
            | SqlType::Time
            | SqlType::TimestampTz
            | SqlType::Interval
            | SqlType::Numeric
            | SqlType::Json
            | SqlType::Jsonb
            | SqlType::Bit
            | SqlType::VarBit
            | SqlType::MacAddr
            | SqlType::MacAddr8
            | SqlType::TsVector
            | SqlType::TsQuery
            | SqlType::Uuid
            | SqlType::Hash16
            | SqlType::Hash32
            | SqlType::Vector
            | SqlType::Citext
            | SqlType::Hstore
        )
      );
  }
  if is_reg_type(ty) {
    return true;
  }
  matches!(
    ty,
    SqlType::Bool
      | SqlType::Bytea
      | SqlType::Char
      | SqlType::Name
      | SqlType::Int1
      | SqlType::Int2
      | SqlType::Int4
      | SqlType::Int8
      | SqlType::Int128
      | SqlType::Uint1
      | SqlType::Uint2
      | SqlType::Uint4
      | SqlType::Uint8
      | SqlType::Uint128
      | SqlType::Oid
      | SqlType::Xid
      | SqlType::Cid
      | SqlType::Xid8
      | SqlType::PgLsn
      | SqlType::Text
      | SqlType::Bpchar
      | SqlType::Varchar
      | SqlType::Cstring
      | SqlType::Unknown
      | SqlType::Json
      | SqlType::Jsonb
      | SqlType::Xml
      | SqlType::Float4
      | SqlType::Float8
      | SqlType::BinaryFloat
      | SqlType::BinaryDouble
      | SqlType::Numeric
      | SqlType::Money
      | SqlType::MacAddr
      | SqlType::MacAddr8
      | SqlType::Inet
      | SqlType::Cidr
      | SqlType::Date
      | SqlType::Time
      | SqlType::Timestamp
      | SqlType::TimestampTz
      | SqlType::Interval
      | SqlType::TimeTz
      | SqlType::Bit
      | SqlType::VarBit
      | SqlType::Uuid
      | SqlType::Hash16
      | SqlType::Hash32
      | SqlType::TsVector
      | SqlType::TsQuery
      | SqlType::Vector
      | SqlType::Year
      | SqlType::Set64
      | SqlType::Raw
      | SqlType::Blob
      | SqlType::Clob
      | SqlType::Citext
      | SqlType::Hstore
      | SqlType::AnyArray
  )
}

/// Whether a column type and its optional element type have a symmetric Row
/// v2 codec.
pub(crate) const fn is_persistable_column_type(ty: SqlType, elem: Option<SqlType>) -> bool {
  if !is_persistable_type(ty) {
    return false;
  }
  match elem {
    Some(inner) => is_persistable_type(inner),
    None => true,
  }
}

/// Rejects column types without a symmetric Row v2 storage codec.
pub(crate) fn require_persistable_column_type(ty: SqlType, elem: Option<SqlType>) -> PgResult<()> {
  if is_persistable_column_type(ty, elem) {
    return Ok(());
  }
  let unsupported = match elem {
    Some(inner) if !is_persistable_type(inner) => inner,
    _ => ty,
  };
  Err(pg_error(
    SQLSTATE_FEATURE_NOT_SUPPORTED,
    format!(
      "column type \"{}\" is not supported for storage",
      unsupported.name()
    ),
  ))
}

/// Check a packed array in place. Rebuild it only when assignment removes spaces.
pub(crate) fn varchar_array_needs_trim(arr: &SqlArray, width: CharacterWidth) -> PgResult<bool> {
  let view = arr.as_ref();
  let mut trim = false;
  for idx in 0..view.len() {
    if view.is_null(idx) {
      continue;
    }
    let text = view
      .get_str(idx)
      .ok_or_else(|| internal("invalid varchar array element"))?;
    let fitted = width
      .assign(text)
      .map_err(|err| pg_error(SQLSTATE_STRING_DATA_RIGHT_TRUNCATION, err.to_string()))?;
    trim |= fitted.len() != text.len();
  }
  Ok(trim)
}

/// Lookups compare the full string, including spaces beyond the target width.
pub(crate) fn coerce_for_lookup(col: &ColumnMeta, value: OwnedDatum) -> PgResult<OwnedDatum> {
  if col.pg_type == SqlType::Varchar {
    return Ok(value);
  }
  // A comparison operand may exceed the column width without being an assignment.
  if col.pg_type == SqlType::Bpchar
    && let OwnedDatum::Text(text) = &value
    && let Some(width) = CharacterWidth::from_typmod(col.typmod)
    && width.assign(text.as_str()).is_err()
  {
    return Ok(value);
  }
  if (matches!(col.pg_type, SqlType::VarcharArray | SqlType::BpcharArray)
    || (col.pg_type == SqlType::AnyArray
      && matches!(col.elem_type, Some(SqlType::Varchar | SqlType::Bpchar))))
    && !value.is_null()
  {
    return coerce_array(col, value, false);
  }
  if matches!(col.pg_type, SqlType::Float4 | SqlType::Float8)
    && let Some(coerced) = coerce_float_lookup(col.pg_type, &value)
  {
    return Ok(coerced);
  }
  coerce_for_column(col, value)
}

fn coerce_float_lookup(target: SqlType, value: &OwnedDatum) -> Option<OwnedDatum> {
  let num = match value {
    OwnedDatum::Int1(v) => f64::from(*v),
    OwnedDatum::Int2(v) => f64::from(*v),
    OwnedDatum::Int4(v) => f64::from(*v),
    OwnedDatum::Int8(v) => *v as f64,
    OwnedDatum::Uint1(v) => f64::from(*v),
    OwnedDatum::Uint2(v) => f64::from(*v),
    OwnedDatum::Uint4(v) => f64::from(*v),
    OwnedDatum::Uint8(v) => *v as f64,
    OwnedDatum::Numeric(dec) => dec.to_string().parse::<f64>().ok()?,
    OwnedDatum::Float4(v) => f64::from(*v),
    OwnedDatum::Float8(v) => *v,
    _ => return None,
  };
  match target {
    SqlType::Float4 => {
      let f = num as f32;
      (f64::from(f) == num).then_some(OwnedDatum::Float4(f))
    }
    SqlType::Float8 => Some(OwnedDatum::Float8(num)),
    _ => None,
  }
}

/// Whether an array column stores compact binary elements that need per-element coercion.
fn compact_elem_array(col: &ColumnMeta) -> bool {
  let elem = col.elem_type.or_else(|| col.pg_type.array_element());
  elem.is_some_and(|elem| {
    matches!(
      elem,
      SqlType::Bit
        | SqlType::VarBit
        | SqlType::MacAddr
        | SqlType::MacAddr8
        | SqlType::TsVector
        | SqlType::TsQuery
    )
  })
}

/// Coerces one value to the storage representation of `col`.
pub(crate) fn coerce_for_column(col: &ColumnMeta, value: OwnedDatum) -> PgResult<OwnedDatum> {
  if !is_persistable_type(col.pg_type) {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      format!(
        "column type \"{}\" is not supported for storage",
        col.pg_type.name()
      ),
    ));
  }
  if value.is_null() {
    return Ok(OwnedDatum::Null);
  }
  if matches!(
    col.pg_type,
    SqlType::AnyArray | SqlType::VarcharArray | SqlType::BpcharArray
  ) || compact_elem_array(col)
  {
    return coerce_array(col, value, true);
  }
  if col.pg_type == SqlType::Vector {
    return match value {
      OwnedDatum::Vector(mut vec) => {
        for val in &mut vec {
          if !val.is_finite() {
            return Err(pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "vector element must be finite",
            ));
          }
          if *val == 0.0 {
            *val = 0.0;
          }
        }
        if col.typmod > 0 && vec.len() != col.typmod as usize {
          return Err(pg_error(
            "22000",
            format!("expected {} dimensions, not {}", col.typmod, vec.len()),
          ));
        }
        Ok(OwnedDatum::Vector(vec))
      }
      OwnedDatum::Text(text) => {
        let mut buf = DecodeBuf::new();
        let datum = buf
          .decode_text(SqlType::Vector, text.as_bytes())
          .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        let owned = OwnedDatum::from(datum);
        if col.typmod > 0
          && let OwnedDatum::Vector(vec) = &owned
          && vec.len() != col.typmod as usize
        {
          return Err(pg_error(
            "22000",
            format!("expected {} dimensions, not {}", col.typmod, vec.len()),
          ));
        }
        Ok(owned)
      }
      other => Ok(other),
    };
  }
  if matches!(
    col.pg_type,
    SqlType::MacAddr | SqlType::MacAddr8 | SqlType::TsVector | SqlType::TsQuery
  ) {
    if let OwnedDatum::Text(text) = &value {
      return coerce_mac_or_ts(col.pg_type, text.as_str());
    }
    // A six-byte address assigned to `macaddr8` widens with the EUI-64 marker.
    if col.pg_type == SqlType::MacAddr8
      && let OwnedDatum::MacAddr([a, b, c, d, e, f]) = &value
    {
      return Ok(OwnedDatum::MacAddr8([*a, *b, *c, 0xff, 0xfe, *d, *e, *f]));
    }
  }
  if matches!(col.pg_type, SqlType::Bit | SqlType::VarBit) {
    return coerce_bit_datum(col, value);
  }
  if matches!(col.pg_type, SqlType::Varchar | SqlType::Bpchar) {
    let Some(width) = CharacterWidth::from_typmod(col.typmod) else {
      return Ok(value);
    };
    let OwnedDatum::Text(mut text) = value else {
      return Ok(value);
    };
    return match fit_character(col.pg_type, width, text.as_str())? {
      Cow::Borrowed(fitted) => {
        let len = fitted.len();
        text.truncate(len);
        Ok(OwnedDatum::Text(text))
      }
      Cow::Owned(padded) => Ok(OwnedDatum::Text(padded.into())),
    };
  }
  if col.pg_type.is_integer() {
    return coerce_integer_datum(col.pg_type, value);
  }
  if matches!(col.pg_type, SqlType::Numeric | SqlType::Money) {
    if matches!(&value, OwnedDatum::Numeric(_)) {
      return Ok(value);
    }
    if let OwnedDatum::Text(text) = &value {
      let numeric = text
        .as_str()
        .trim_ascii()
        .parse::<SqlDecimal>()
        .map(OwnedDatum::Numeric)
        .map_err(|_| syntax_err(SQLSTATE_INVALID_PARAMETER_VALUE, "numeric", text.as_str()))?;
      return Ok(numeric);
    }
    let numeric = match &value {
      OwnedDatum::Int1(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Int2(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Int4(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Int8(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Int128(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(v.get(), 0))),
      OwnedDatum::Uint1(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Uint2(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Uint4(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Uint8(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Uint128(v) => i128::try_from(v.get())
        .ok()
        .map(|coef| OwnedDatum::Numeric(SqlDecimal::small(coef, 0))),
      OwnedDatum::Float4(v) => {
        return numeric_from_float(f64::from(*v));
      }
      OwnedDatum::Float8(v) => {
        return numeric_from_float(*v);
      }
      _ => None,
    };
    if let Some(numeric) = numeric {
      return Ok(numeric);
    }
  }
  if is_reg_type(col.pg_type) {
    let raw = match &value {
      OwnedDatum::Oid(value) => u64::from(*value),
      OwnedDatum::Uint1(value) => u64::from(*value),
      OwnedDatum::Uint2(value) => u64::from(*value),
      OwnedDatum::Uint4(value) => u64::from(*value),
      OwnedDatum::Uint8(value) => *value,
      OwnedDatum::Int1(value) => u64::try_from(*value).map_err(|_| reg_range_error(col.pg_type))?,
      OwnedDatum::Int2(value) => u64::try_from(*value).map_err(|_| reg_range_error(col.pg_type))?,
      OwnedDatum::Int4(value) => u64::try_from(*value).map_err(|_| reg_range_error(col.pg_type))?,
      OwnedDatum::Int8(value) => u64::try_from(*value).map_err(|_| reg_range_error(col.pg_type))?,
      OwnedDatum::Text(text) => text.as_str().trim_ascii().parse::<u64>().map_err(|_| {
        syntax_err(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          col.pg_type.name(),
          text.as_str(),
        )
      })?,
      _ => return Ok(value),
    };
    return u32::try_from(raw)
      .map(OwnedDatum::Oid)
      .map_err(|_| reg_range_error(col.pg_type));
  }
  if col.pg_type == SqlType::Xid8 {
    let raw = match &value {
      OwnedDatum::Uint8(value) => *value,
      OwnedDatum::Uint4(value) => u64::from(*value),
      OwnedDatum::Uint2(value) => u64::from(*value),
      OwnedDatum::Uint1(value) => u64::from(*value),
      OwnedDatum::Int8(value) => {
        u64::try_from(*value).map_err(|_| reg_range_error(SqlType::Xid8))?
      }
      OwnedDatum::Int4(value) => {
        u64::try_from(*value).map_err(|_| reg_range_error(SqlType::Xid8))?
      }
      OwnedDatum::Int2(value) => {
        u64::try_from(*value).map_err(|_| reg_range_error(SqlType::Xid8))?
      }
      OwnedDatum::Int1(value) => {
        u64::try_from(*value).map_err(|_| reg_range_error(SqlType::Xid8))?
      }
      OwnedDatum::Text(text) => text
        .as_str()
        .trim_ascii()
        .parse::<u64>()
        .map_err(|_| syntax_err(SQLSTATE_INVALID_PARAMETER_VALUE, "xid8", text.as_str()))?,
      _ => return Ok(value),
    };
    return Ok(OwnedDatum::Uint8(raw));
  }
  if matches!(col.pg_type, SqlType::Float8 | SqlType::BinaryDouble)
    && let OwnedDatum::Float4(v) = &value
  {
    return Ok(OwnedDatum::Float8(f64::from(*v)));
  }
  if matches!(col.pg_type, SqlType::BinaryFloat | SqlType::BinaryDouble) {
    if matches!(col.pg_type, SqlType::BinaryFloat)
      && let OwnedDatum::Text(text) = &value
    {
      let parsed = text
        .as_str()
        .trim_ascii()
        .parse::<f32>()
        .map_err(|_| syntax_err(SQLSTATE_INVALID_PARAMETER_VALUE, "real", text.as_str()))?;
      return Ok(OwnedDatum::Float4(parsed));
    }
    if col.pg_type == SqlType::BinaryDouble
      && let OwnedDatum::Text(text) = &value
    {
      let parsed = text.as_str().trim_ascii().parse::<f64>().map_err(|_| {
        syntax_err(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "double precision",
          text.as_str(),
        )
      })?;
      return Ok(OwnedDatum::Float8(parsed));
    }
  }
  if matches!(col.pg_type, SqlType::Raw | SqlType::Blob)
    && let OwnedDatum::Text(text) = &value
  {
    return Ok(OwnedDatum::Bytea(text.as_bytes().to_vec().into()));
  }
  if col.pg_type == SqlType::Set64
    && !matches!(value, OwnedDatum::Uint8(_))
    && let OwnedDatum::Text(text) = &value
  {
    let parsed = text
      .as_str()
      .trim_ascii()
      .parse::<u64>()
      .map_err(|_| syntax_err(SQLSTATE_INVALID_PARAMETER_VALUE, "set64", text.as_str()))?;
    return Ok(OwnedDatum::Uint8(parsed));
  }
  if let OwnedDatum::Text(text) = &value
    && !is_text_payload_type(col.pg_type)
  {
    // A textual assignment to a non-text column must parse. Passing the raw
    // text through would store a value the column cannot represent.
    let mut buf = DecodeBuf::new();
    return match buf.decode_text(col.pg_type, text.as_bytes()) {
      Ok(datum) => Ok(OwnedDatum::from(datum)),
      Err(err) if err.sqlstate() == "22P02" => {
        Err(syntax_err("22P02", col.pg_type.name(), text.as_str()))
      }
      Err(err) => Err(pg_error(
        err.sqlstate(),
        format!("invalid input for type {}: {err}", col.pg_type.name()),
      )),
    };
  }
  Ok(value)
}

/// Remaps a row from the bound table into a partition child by column name.
pub(crate) fn remap_row_if_needed(
  src: &TableMeta,
  dst: &TableMeta,
  row: &[(ColId, OwnedDatum)],
) -> Vec<(ColId, OwnedDatum)> {
  if src.table_id == dst.table_id {
    return row.to_vec();
  }
  let mut out = Vec::with_capacity(dst.column_li.len());
  for dcol in &dst.column_li {
    if dcol.dropped {
      continue;
    }
    let val = src
      .column_li
      .iter()
      .find(|scol| !scol.dropped && scol.name.as_str() == dcol.name.as_str())
      .map_or(OwnedDatum::Null, |scol| col_value(row, scol.col_id));
    out.push((dcol.col_id, val));
  }
  out
}

/// Reads one column value out of a column-id keyed row.
pub(crate) fn col_value(row: &[(ColId, OwnedDatum)], col: ColId) -> OwnedDatum {
  row
    .iter()
    .find(|(id, _)| *id == col)
    .map_or(OwnedDatum::Null, |(_, value)| value.clone())
}

/// Whether two column lists name the same set of columns.
pub(crate) fn same_col_set(left: &[ColId], right: &[ColId]) -> bool {
  left.len() == right.len() && left.iter().all(|col| right.contains(col))
}

/// Maps every live column id to its ordinal in `meta.column_li`.
pub(crate) fn col_pos_map(table: &TableMeta) -> Vec<(ColId, usize)> {
  table
    .column_li
    .iter()
    .enumerate()
    .map(|(ord, col)| (col.col_id, ord))
    .collect()
}
