//! Single source of truth for TiKV 9 `TableScan` wire compatibility and
//! `ColumnInfo.default_val` encoding.
//!
//! A base table scan may be pushed to real TiKV only when the Row v2 payload,
//! TiKV's `TableScanExecutor::write_v2_as_datum` decoding and the coordinator's
//! strict coprocessor chunk decoding agree without lossy reinterpretation.

use std::borrow::Cow;

use anydb_base::{OwnedDatum, SqlType};

use crate::{
  datum_codec::{KeyDatum, encode_value},
  decimal::encode_decimal,
  time::encode_date_wire,
};

/// Largest decimal precision accepted by the TiKV 9 `MyDecimal` pushdown domain.
pub const MAX_TIKV_NUMERIC_PREC: u16 = 38;

/// Largest decimal scale accepted by the TiKV 9 `MyDecimal` pushdown domain.
pub const MAX_TIKV_NUMERIC_SCALE: u16 = 30;

/// Whether a stored column type round-trips losslessly through TiKV 9
/// `TableScanExecutor::process_v2` and the client's strict chunk decoder.
///
/// The whitelist mirrors:
/// - Row v2 writer (`anydb_store::datum::encode_v2_col`),
/// - wire `FieldType` mapping (`anydb_kv::storage_field_type`), and
/// - client chunk decoder (`anydb_exec::scan::exec::copr`).
///
/// Excluded types (`Interval`, `Int128`, `Uint128`, `TimeTz`, `Json`, `Jsonb`,
/// arrays, `Numeric` (PostgreSQL permits 1-byte `NaN`/`±Infinity` sentinels
/// even on bounded `NUMERIC(p, s)` until column metadata guarantees
/// finiteness), `Money`, `Unknown`, etc.) stay on the local scan path because
/// their Row v2 layout diverges from TiKV's `FieldType` interpretation.
#[inline]
pub const fn is_tikv_table_scan_wire(
  ty: SqlType,
  prec: Option<u16>,
  scale: Option<u16>,
  numeric_finite: bool,
) -> bool {
  match ty {
    // Signed and unsigned integers fitting `TP_LONG_LONG` (at most 8 bytes).
    SqlType::Bool
    | SqlType::Int1
    | SqlType::Int2
    | SqlType::Int4
    | SqlType::Int8
    | SqlType::Uint1
    | SqlType::Uint2
    | SqlType::Uint4
    | SqlType::Uint8
    | SqlType::Oid
    | SqlType::Year
    | SqlType::Set64
    | SqlType::Xid
    | SqlType::Cid => true,
    // Binary floating point (`encode_value_f64` <-> `TP_FLOAT`/`TP_DOUBLE`).
    SqlType::Float4 | SqlType::Float8 | SqlType::BinaryFloat | SqlType::BinaryDouble => true,
    // PostgreSQL `numeric` allows 1-byte `NaN`/`±Infinity` sentinels even on
    // bounded `NUMERIC(p, s)`, which TiKV 9 `MyDecimal` rejects as corrupt.
    // Push only when catalog metadata proves the column has no non-finite
    // value and the declared bounds fit TiKV 9's `MyDecimal` domain.
    SqlType::Numeric => {
      numeric_finite
        && matches!(
          (prec, scale),
          (Some(p), Some(s))
            if p >= 1 && p <= MAX_TIKV_NUMERIC_PREC && s <= MAX_TIKV_NUMERIC_SCALE && s <= p
        )
    }
    // UTF-8 text and raw byte strings (`TP_VAR_STRING` / `TP_BLOB`).
    SqlType::Text
    | SqlType::Varchar
    | SqlType::Char
    | SqlType::Bpchar
    | SqlType::Name
    | SqlType::Clob
    | SqlType::Bytea
    | SqlType::Blob
    | SqlType::Raw => true,
    // Temporal columns travel as signed `i64` via `storage_field_type`.
    SqlType::Date | SqlType::Time | SqlType::Timestamp | SqlType::TimestampTz => true,
    // 16-byte binary UUID (`TP_BLOB`) and text-encoded IP networks (`TP_VAR_STRING`).
    SqlType::Uuid | SqlType::Inet | SqlType::Cidr => true,
    _ => false,
  }
}

/// Encodes a catalog `ColumnMeta::missing_val` as TiKV `ColumnInfo.default_val`
/// v1 datum bytes.
///
/// Returns `None` when the column type is not table-scan pushable, when
/// `datum` does not match `col_ty`, or when the value cannot be represented
/// losslessly by real TiKV (for example `NaN`/`±Infinity` floats or decimals,
/// or extended decimals outside TiKV 9's `MyDecimal` domain).
pub fn encode_tikv_column_default(
  col_ty: SqlType,
  prec: Option<u16>,
  scale: Option<u16>,
  numeric_finite: bool,
  datum: &OwnedDatum,
) -> Option<Vec<u8>> {
  if !is_tikv_table_scan_wire(col_ty, prec, scale, numeric_finite) {
    return None;
  }
  let mut out = Vec::new();
  if matches!(datum, OwnedDatum::Null) {
    encode_value(&KeyDatum::Null, &mut out).ok()?;
    return Some(out);
  }
  let key_datum = match (col_ty, datum) {
    (SqlType::Bool, OwnedDatum::Bool(val)) => KeyDatum::Int(i64::from(*val)),
    (SqlType::Int1, OwnedDatum::Int1(val)) => KeyDatum::Int(i64::from(*val)),
    (SqlType::Int2 | SqlType::Year, OwnedDatum::Int2(val)) => KeyDatum::Int(i64::from(*val)),
    (SqlType::Int4, OwnedDatum::Int4(val)) => KeyDatum::Int(i64::from(*val)),
    (SqlType::Int8, OwnedDatum::Int8(val)) => KeyDatum::Int(*val),
    (SqlType::Uint1, OwnedDatum::Uint1(val)) => KeyDatum::Uint(u64::from(*val)),
    (SqlType::Uint2, OwnedDatum::Uint2(val)) => KeyDatum::Uint(u64::from(*val)),
    (SqlType::Uint4 | SqlType::Xid | SqlType::Cid, OwnedDatum::Uint4(val)) => {
      KeyDatum::Uint(u64::from(*val))
    }
    (SqlType::Uint8 | SqlType::Set64, OwnedDatum::Uint8(val)) => KeyDatum::Uint(*val),
    (SqlType::Oid, OwnedDatum::Oid(val)) => KeyDatum::Uint(u64::from(*val)),
    (SqlType::Float4 | SqlType::BinaryFloat, OwnedDatum::Float4(val)) if val.is_finite() => {
      KeyDatum::Float(f64::from(*val))
    }
    (SqlType::Float8 | SqlType::BinaryDouble, OwnedDatum::Float8(val)) if val.is_finite() => {
      KeyDatum::Float(*val)
    }
    (SqlType::Numeric, OwnedDatum::Numeric(dec)) => {
      if !dec.is_finite() {
        return None;
      }
      let mut text = Vec::with_capacity(64);
      dec.write_text_bytes(&mut text);
      let mut dec_buf = Vec::with_capacity(64);
      encode_decimal(&text, &mut dec_buf).ok()?;
      let (&dec_prec, &dec_scale) = (dec_buf.first()?, dec_buf.get(1)?);
      if u16::from(dec_prec) > MAX_TIKV_NUMERIC_PREC || u16::from(dec_scale) > MAX_TIKV_NUMERIC_SCALE
      {
        return None;
      }
      encode_value(&KeyDatum::Decimal(&dec_buf), &mut out).ok()?;
      return Some(out);
    }
    (
      SqlType::Text
      | SqlType::Varchar
      | SqlType::Char
      | SqlType::Bpchar
      | SqlType::Name
      | SqlType::Clob,
      OwnedDatum::Text(val),
    ) => KeyDatum::Bytea(Cow::Borrowed(val.as_bytes())),
    (SqlType::Bytea | SqlType::Blob | SqlType::Raw, OwnedDatum::Bytea(val)) => {
      KeyDatum::Bytea(Cow::Borrowed(val.as_slice()))
    }
    (SqlType::Uuid, OwnedDatum::Uuid(val)) => KeyDatum::Bytea(Cow::Borrowed(val.as_bytes())),
    (SqlType::Inet | SqlType::Cidr, OwnedDatum::Inet(val)) => {
      KeyDatum::Bytea(Cow::Owned(val.to_string().into_bytes()))
    }
    (SqlType::Date, OwnedDatum::Date(days)) => KeyDatum::Int(encode_date_wire(*days)),
    (SqlType::Time, OwnedDatum::Time(micro)) => KeyDatum::Int(*micro),
    (SqlType::Timestamp | SqlType::TimestampTz, OwnedDatum::Timestamp(ts)) => {
      KeyDatum::Int(ts.as_microsecond())
    }
    _ => return None,
  };
  encode_value(&key_datum, &mut out).ok()?;
  Some(out)
}
