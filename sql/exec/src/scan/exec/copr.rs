// Coprocessor response decoding into executor chunks and rows.

use core::str::from_utf8;

use anydb_base::{JsonbDoc, JsonbRef};
use hipstr::LocalHipByt;
use uuid::Uuid;

/// Decodes one encoded `SelectResponse`, covering `TypeDefault` and
/// `TypeChunk` payloads through the shared TiKV decoder.
pub fn decode_response(
  data: &[u8],
  field_li: &[FieldType],
  out_ty: &[SqlType],
) -> Result<Vec<DataRow>> {
  decode_response_with_default(data, field_li, out_ty, &[])
}

/// Decodes one response while backfilling missing trailing columns from the
/// catalog defaults of a wide table.
pub fn decode_response_with_default(
  data: &[u8],
  field_li: &[FieldType],
  out_ty: &[SqlType],
  default_li: &[Option<OwnedDatum>],
) -> Result<Vec<DataRow>> {
  let mut batch = CoprBatch::with_col_cnt(field_li.len());
  decode_select(&mut batch, data, field_li).map_err(Error::from)?;
  copr_row_li_of(&batch, out_ty, default_li)
}

/// Error raised when one coprocessor integer does not fit its declared type.
fn int_range_error() -> Error {
  Error::Invalid("coprocessor integer exceeds the declared SQL type")
}

/// Projects one flat coprocessor batch straight into typed column lanes.
///
/// Rows stay row-major-flat in [`CoprBatch`], so this is the single projection
/// from the wire layout into the executor's columnar batch; no intermediate
/// owning row vector is built.
pub fn copr_chunk_of(
  batch: &CoprBatch,
  out_ty: &[SqlType],
  default_li: &[Option<OwnedDatum>],
  numeric_scale_li: &[Option<u16>],
) -> Result<DataChunk> {
  // A zero-width projection still counts the scanned rows, so it cannot go
  // through the column-list constructor.
  if out_ty.is_empty() {
    return DataChunk::with_row_cnt(Vec::new(), batch.row_cnt());
  }
  let mut chunk = DataChunk::with_lane_capacity(out_ty.to_vec(), batch.row_cnt());
  let mut row_cnt = 0usize;
  for row in batch.row_li_iter() {
    for (index, ty) in out_ty.iter().enumerate() {
      let numeric_scale = numeric_scale_li.get(index).copied().flatten();
      match row.col_li.get(index) {
        Some(value) => {
          // Copy text and binary payloads straight into the lane; only a type
          // conversion or a numeric scale restore needs an owning datum.
          let borrowed = numeric_scale
            .is_none()
            .then(|| copr_borrowed(value, *ty))
            .flatten();
          if let Some(datum) = borrowed {
            chunk.push_cell(index, datum)?;
          } else {
            let value = copr_value(value, *ty)?;
            let value = anydb_base::apply_numeric_scale(value, numeric_scale);
            chunk.push_cell(index, value.as_datum())?;
          }
        }
        None => {
          // Borrow the catalog default straight from the schema instead of
          // cloning an owning datum only for `push_cell` to copy it again.
          let value = default_li
            .get(index)
            .and_then(Option::as_ref)
            .map_or(Datum::Null, OwnedDatum::as_datum);
          chunk.push_cell(index, value)?;
        }
      }
    }
    row_cnt = row_cnt.saturating_add(1);
  }
  chunk.finish_row_cnt(row_cnt);
  Ok(chunk)
}

/// Converts decoded coprocessor rows into executor rows.
///
/// A historical column that the DAG did not project keeps its catalog
/// `default_val`; only a column with no default falls back to SQL `NULL`.
fn copr_row_li_of(
  batch: &CoprBatch,
  out_ty: &[SqlType],
  default_li: &[Option<OwnedDatum>],
) -> Result<Vec<DataRow>> {
  let mut row_li = Vec::with_capacity(batch.row_cnt());
  for row in batch.row_li_iter() {
    let mut value_li = Vec::with_capacity(out_ty.len());
    for (index, ty) in out_ty.iter().enumerate() {
      let value = match row.col_li.get(index) {
        Some(value) => copr_value(value, *ty)?,
        None => default_li
          .get(index)
          .and_then(Option::as_ref)
          .cloned()
          .unwrap_or(OwnedDatum::Null),
      };
      value_li.push(value);
    }
    row_li.push(value_li);
  }
  Ok(row_li)
}

/// Borrows one wire payload without allocating when it already matches the
/// declared type.
fn copr_borrowed<'a>(value: &'a CoprValue, ty: SqlType) -> Option<Datum<'a>> {
  match value {
    CoprValue::Text(raw) if ty == SqlType::Bpchar => from_utf8(raw.as_ref())
      .ok()
      .map(|text| Datum::Text(text.trim_end_matches(' '))),
    CoprValue::Text(raw) if is_text_ty(ty) => from_utf8(raw.as_ref()).ok().map(Datum::Text),
    CoprValue::Bytea(raw) if matches!(ty, SqlType::Bytea | SqlType::Raw | SqlType::Blob) => {
      Some(Datum::Bytea(raw.as_ref()))
    }
    CoprValue::Decimal(decimal) => Some(Datum::Numeric(decimal)),
    CoprValue::Vector(item_li) => Some(Datum::Vector(item_li.as_slice())),
    _ => None,
  }
}

/// Converts one TiKV coprocessor value into the declared SQL type.
fn copr_value(value: &CoprValue, ty: SqlType) -> Result<OwnedDatum> {
  Ok(match value {
    CoprValue::Null => OwnedDatum::Null,
    CoprValue::Int(raw) => return copr_int(*raw, ty),
    CoprValue::Uint(raw) => return copr_uint(*raw, ty),
    CoprValue::Float(raw) => match ty {
      SqlType::Float4 | SqlType::BinaryFloat => OwnedDatum::Float4(*raw as f32),
      SqlType::Numeric | SqlType::Money => numeric_from_text(&raw.to_string())?,
      ty if is_text_ty(ty) => OwnedDatum::Text(raw.to_string().into()),
      _ => OwnedDatum::Float8(*raw),
    },
    CoprValue::Bytea(raw) => return copr_bytea(raw, ty),
    CoprValue::Text(raw) => return copr_text(raw, ty),
    CoprValue::Vector(raw) => OwnedDatum::Vector(raw.clone()),
    CoprValue::Decimal(dec) => OwnedDatum::Numeric(dec.clone()),
  })
}

/// Converts a binary coprocessor cell into the declared SQL type.
///
/// TiKV sends `uuid`, `json`/`jsonb` and binary columns through `TP_BLOB`, and
/// a text target can also receive such a cell, so the declared type decides
/// how the bytes are decoded. A payload that does not decode keeps its binary
/// form; an invalid JSON document is reported instead of becoming `NULL`.
fn copr_bytea(raw: &LocalHipByt<'static>, ty: SqlType) -> Result<OwnedDatum> {
  let bytea = || OwnedDatum::Bytea(raw.clone());
  Ok(match ty {
    SqlType::Uuid => Uuid::from_slice(raw).map_or_else(|_| bytea(), OwnedDatum::Uuid),
    SqlType::Jsonb => {
      // Detect the binary container in place before any copy; only a textual
      // payload takes the parse-and-encode path.
      let doc = match JsonbRef::from_bytes(raw) {
        Some(view) => JsonbDoc::from_ref(&view),
        None => JsonbDoc::from_json_bytes(raw)
          .map_err(|_| Error::Invalid("coprocessor JSONB payload is invalid"))?,
      };
      OwnedDatum::Jsonb(doc)
    }
    SqlType::Json => utf8_or_bytea(raw),
    SqlType::Inet | SqlType::Cidr => from_utf8(raw).map_or_else(
      |_| bytea(),
      |text| text.parse().map_or_else(|_| bytea(), OwnedDatum::Inet),
    ),
    SqlType::Bpchar => utf8_or_bytea_trimmed(raw),
    ty if is_text_ty(ty) => utf8_or_bytea(raw),
    _ => bytea(),
  })
}

/// Decodes UTF-8 text, sharing the raw bytes when the payload is not UTF-8.
fn utf8_or_bytea(raw: &LocalHipByt<'static>) -> OwnedDatum {
  from_utf8(raw).map_or_else(
    |_| OwnedDatum::Bytea(raw.clone()),
    |text| OwnedDatum::Text(LocalHipStr::from(text)),
  )
}

/// Decodes UTF-8 text with trailing blank padding removed for `character(n)`.
fn utf8_or_bytea_trimmed(raw: &LocalHipByt<'static>) -> OwnedDatum {
  from_utf8(raw).map_or_else(
    |_| OwnedDatum::Bytea(raw.clone()),
    |text| OwnedDatum::Text(LocalHipStr::from(text.trim_end_matches(' '))),
  )
}

fn copr_int(raw: i64, ty: SqlType) -> Result<OwnedDatum> {
  Ok(match ty {
    SqlType::Bool => OwnedDatum::Bool(raw != 0),
    SqlType::Int1 => OwnedDatum::Int1(i8::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Int2 | SqlType::Year => {
      OwnedDatum::Int2(i16::try_from(raw).map_err(|_| int_range_error())?)
    }
    SqlType::Int4 => OwnedDatum::Int4(i32::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Uint1 => OwnedDatum::Uint1(u8::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Uint2 => OwnedDatum::Uint2(u16::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Uint4 | SqlType::Xid | SqlType::Cid => {
      OwnedDatum::Uint4(u32::try_from(raw).map_err(|_| int_range_error())?)
    }
    SqlType::Uint8 | SqlType::Set64 => {
      OwnedDatum::Uint8(u64::try_from(raw).map_err(|_| int_range_error())?)
    }
    SqlType::Int128 => OwnedDatum::Int128(i128::from(raw).into()),
    SqlType::Uint128 => {
      OwnedDatum::Uint128(u128::try_from(raw).map_err(|_| int_range_error())?.into())
    }
    SqlType::Oid => OwnedDatum::Oid(u32::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Float4 | SqlType::BinaryFloat => OwnedDatum::Float4(raw as f32),
    SqlType::Float8 | SqlType::BinaryDouble => OwnedDatum::Float8(raw as f64),
    SqlType::Numeric | SqlType::Money => numeric_from_text(&raw.to_string())?,
    SqlType::Date => OwnedDatum::Date(i32::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Time => OwnedDatum::Time(raw),
    SqlType::Timestamp | SqlType::TimestampTz => OwnedDatum::Timestamp(
      Timestamp::from_microsecond(raw)
        .map_err(|_| Error::Invalid("coprocessor timestamp is out of range"))?,
    ),
    SqlType::Interval => OwnedDatum::Interval(anydb_base::SqlInterval {
      month: 0,
      day: 0,
      micro: raw,
    }),
    SqlType::Uuid => OwnedDatum::Text(raw.to_string().into()),
    SqlType::Jsonb => jsonb_from_text(&raw.to_string())?,
    ty if is_text_ty(ty) => OwnedDatum::Text(raw.to_string().into()),
    _ => OwnedDatum::Int8(raw),
  })
}

fn copr_uint(raw: u64, ty: SqlType) -> Result<OwnedDatum> {
  Ok(match ty {
    SqlType::Int1 => OwnedDatum::Int1(i8::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Int2 | SqlType::Year => {
      OwnedDatum::Int2(i16::try_from(raw).map_err(|_| int_range_error())?)
    }
    SqlType::Int4 => OwnedDatum::Int4(i32::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Int8 => OwnedDatum::Int8(i64::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Uint1 => OwnedDatum::Uint1(u8::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Uint2 => OwnedDatum::Uint2(u16::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Uint4 | SqlType::Xid | SqlType::Cid => {
      OwnedDatum::Uint4(u32::try_from(raw).map_err(|_| int_range_error())?)
    }
    SqlType::Uint128 => OwnedDatum::Uint128(u128::from(raw).into()),
    SqlType::Oid => OwnedDatum::Oid(u32::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Bool => OwnedDatum::Bool(raw != 0),
    SqlType::Int128 => OwnedDatum::Int128(i128::from(raw).into()),
    SqlType::Float4 | SqlType::BinaryFloat => OwnedDatum::Float4(raw as f32),
    SqlType::Float8 | SqlType::BinaryDouble => OwnedDatum::Float8(raw as f64),
    SqlType::Numeric | SqlType::Money => OwnedDatum::Numeric(SqlDecimal::from(i128::from(raw))),
    SqlType::Jsonb => jsonb_from_text(&raw.to_string())?,
    SqlType::Json | SqlType::Uuid => OwnedDatum::Text(raw.to_string().into()),
    ty if is_text_ty(ty) => OwnedDatum::Text(raw.to_string().into()),
    SqlType::Date
    | SqlType::Time
    | SqlType::Timestamp
    | SqlType::TimestampTz
    | SqlType::Interval => copr_int(i64::try_from(raw).map_err(|_| int_range_error())?, ty)?,
    _ => OwnedDatum::Uint8(raw),
  })
}

/// Wraps PostgreSQL JSON text into the binary `Jsonb` representation.
fn jsonb_from_text(raw: &str) -> Result<OwnedDatum> {
  let doc = JsonbDoc::from_json_str(raw)
    .map_err(|_| Error::Invalid("coprocessor JSONB payload is invalid"))?;
  Ok(OwnedDatum::Jsonb(doc))
}

/// Whether the declared type is represented as PostgreSQL text.
fn is_text_ty(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text
      | SqlType::Varchar
      | SqlType::Char
      | SqlType::Bpchar
      | SqlType::Name
      | SqlType::Clob
      | SqlType::Unknown
  )
}

fn copr_text(raw: &str, ty: SqlType) -> Result<OwnedDatum> {
  Ok(match ty {
    SqlType::Bool => OwnedDatum::Bool(matches!(
      raw.to_ascii_lowercase().as_str(),
      "t" | "true" | "1"
    )),
    SqlType::Bytea | SqlType::Raw | SqlType::Blob => {
      OwnedDatum::Bytea(raw.as_bytes().to_vec().into())
    }
    SqlType::Jsonb => jsonb_from_text(raw)?,
    SqlType::Json => OwnedDatum::Text(raw.to_owned().into()),
    SqlType::Uuid => raw.parse().map_or_else(
      |_| OwnedDatum::Text(raw.to_owned().into()),
      OwnedDatum::Uuid,
    ),
    SqlType::Inet | SqlType::Cidr => raw.parse().map_or_else(
      |_| OwnedDatum::Text(raw.to_owned().into()),
      OwnedDatum::Inet,
    ),
    SqlType::Numeric | SqlType::Money => numeric_from_text(raw)?,
    SqlType::Bpchar => OwnedDatum::Text(LocalHipStr::from(raw.trim_end_matches(' '))),
    _ => OwnedDatum::Text(raw.to_owned().into()),
  })
}

fn numeric_from_text(raw: &str) -> Result<OwnedDatum> {
  let decimal = raw
    .parse::<bigdecimal::BigDecimal>()
    .map_err(|_| Error::Invalid("coprocessor numeric payload is invalid"))?;
  Ok(OwnedDatum::Numeric(SqlDecimal::finite(decimal)))
}
