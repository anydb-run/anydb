// Coprocessor response decoding into executor chunks.

use core::str::from_utf8;

use anydb_base::{JsonbDoc, JsonbRef};
use hipstr::LocalHipByt;
use uuid::Uuid;

/// Error raised when one coprocessor integer does not fit its declared type.
fn int_range_error() -> Error {
  Error::Invalid("coprocessor integer exceeds the declared SQL type")
}

/// Error raised when one coprocessor payload does not match its declared type.
fn type_mismatch_error() -> Error {
  Error::Invalid("coprocessor value does not match the declared SQL type")
}

/// Projects one slice of a coprocessor batch into typed column lanes.
///
/// Only rows in `[start_row, (start_row + row_cnt).min(batch.row_cnt()))` are
/// materialized, so callers can drain a large region batch one executor chunk
/// at a time without splitting an oversized [`DataChunk`]. Columnar batches
/// decoded from TiKV `TypeChunk` payloads flow column-by-column directly into
/// `DataChunk` lanes without per-cell `CoprValue` boxing or double transpose.
pub fn copr_chunk_slice(
  batch: &CoprBatch,
  start_row: usize,
  row_cnt: usize,
  out_ty: &[SqlType],
  default_li: &[Option<OwnedDatum>],
  numeric_scale_li: &[Option<u16>],
) -> Result<DataChunk> {
  let total = batch.row_cnt();
  let start = start_row.min(total);
  let end = start.saturating_add(row_cnt).min(total);
  let take_cnt = end.saturating_sub(start);
  // A zero-width projection still counts the scanned rows, so it cannot go
  // through the column-list constructor.
  if out_ty.is_empty() {
    return DataChunk::with_row_cnt(Vec::new(), take_cnt);
  }
  if batch.is_columnar() {
    return copr_columnar_slice(batch, start, end, out_ty, default_li, numeric_scale_li);
  }
  let mut chunk = DataChunk::with_lane_capacity(out_ty.to_vec(), take_cnt);
  let mut emitted = 0usize;
  for row in (start..end).filter_map(|index| batch.row(index)) {
    for (index, ty) in out_ty.iter().enumerate() {
      let numeric_scale = numeric_scale_li.get(index).copied().flatten();
      match row.col_li.get(index) {
        Some(value) => {
          // Borrow payloads whose wire layout and scale already match the
          // declared column type; only a conversion or rescale allocates.
          if let Some(datum) = copr_borrowed(value, *ty, numeric_scale) {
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
    emitted = emitted.saturating_add(1);
  }
  chunk.finish_row_cnt(emitted);
  Ok(chunk)
}

/// Projects `[start, end)` from a compact columnar [`CoprBatch`] directly into
/// [`DataChunk`] lanes in column-major order.
fn copr_columnar_slice(
  batch: &CoprBatch,
  start: usize,
  end: usize,
  out_ty: &[SqlType],
  default_li: &[Option<OwnedDatum>],
  numeric_scale_li: &[Option<u16>],
) -> Result<DataChunk> {
  let take_cnt = end.saturating_sub(start);
  let mut chunk = DataChunk::with_lane_capacity(out_ty.to_vec(), take_cnt);
  for (col, &ty) in out_ty.iter().enumerate() {
    let numeric_scale = numeric_scale_li.get(col).copied().flatten();
    if col >= batch.col_cnt {
      let default_datum = default_li
        .get(col)
        .and_then(Option::as_ref)
        .map_or(Datum::Null, OwnedDatum::as_datum);
      for _ in start..end {
        chunk.push_cell(col, default_datum)?;
      }
      continue;
    }
    let bitmap = batch.col_null_bitmap(col);
    let spec = ColLaneSpec {
      col,
      start,
      end,
      ty,
      numeric_scale,
      bitmap,
    };
    if fill_columnar_lane(&mut chunk, batch, spec)? {
      continue;
    }
    // General fallback for type coercions (e.g. Int -> Text/Date/Numeric, Bytea -> Uuid/Jsonb).
    for row in start..end {
      let Some(value) = batch.col_value(col, row) else {
        chunk.push_cell(col, Datum::Null)?;
        continue;
      };
      if let Some(datum) = copr_borrowed(&value, ty, numeric_scale) {
        chunk.push_cell(col, datum)?;
      } else {
        let converted = copr_value(&value, ty)?;
        let scaled = anydb_base::apply_numeric_scale(converted, numeric_scale);
        chunk.push_cell(col, scaled.as_datum())?;
      }
    }
  }
  chunk.finish_row_cnt(take_cnt);
  Ok(chunk)
}

/// Checks one TiKV-convention null bitmap bit (`bit == 0` means `NULL`).
#[inline]
fn col_bm_is_null(bitmap: Option<&[u8]>, row: usize) -> bool {
  let Some(bm) = bitmap else {
    return false;
  };
  bm.get(row >> 3)
    .is_none_or(|byte| byte & (1_u8 << (row & 7)) == 0)
}

/// Parameters describing one target column slice to fill from a columnar batch.
struct ColLaneSpec<'a> {
  col: usize,
  start: usize,
  end: usize,
  ty: SqlType,
  numeric_scale: Option<u16>,
  bitmap: Option<&'a [u8]>,
}

/// Projects one contiguous `i64`-backed columnar slice directly into a chunk lane.
///
/// Checking the null bitmap before `convert` ensures garbage payload values
/// stored behind `NULL` slots never trigger spurious range or domain errors.
fn fill_i64_lane(
  chunk: &mut DataChunk,
  col: usize,
  start: usize,
  window: &[i64],
  bitmap: Option<&[u8]>,
  mut convert: impl FnMut(i64) -> Result<Datum<'static>>,
) -> Result<()> {
  if bitmap.is_none() {
    for &v in window {
      chunk.push_cell(col, convert(v)?)?;
    }
  } else {
    for (offset, &v) in window.iter().enumerate() {
      let datum = if col_bm_is_null(bitmap, start.saturating_add(offset)) {
        Datum::Null
      } else {
        convert(v)?
      };
      chunk.push_cell(col, datum)?;
    }
  }
  Ok(())
}

/// Fast column-major projection for wire types matching the target `SqlType`.
fn fill_columnar_lane(
  chunk: &mut DataChunk,
  batch: &CoprBatch,
  spec: ColLaneSpec<'_>,
) -> Result<bool> {
  let ColLaneSpec {
    col,
    start,
    end,
    ty,
    numeric_scale,
    bitmap,
  } = spec;
  if let Some(slice) = batch.col_i64_slice(col)
    && let Some(window) = slice.get(start..end)
  {
    match ty {
      SqlType::Int8 => {
        fill_i64_lane(chunk, col, start, window, bitmap, |v| Ok(Datum::Int8(v)))?;
        return Ok(true);
      }
      SqlType::Int4 => {
        fill_i64_lane(chunk, col, start, window, bitmap, |v| {
          Ok(Datum::Int4(i32::try_from(v).map_err(|_| int_range_error())?))
        })?;
        return Ok(true);
      }
      SqlType::Int2 | SqlType::Year => {
        fill_i64_lane(chunk, col, start, window, bitmap, |v| {
          Ok(Datum::Int2(i16::try_from(v).map_err(|_| int_range_error())?))
        })?;
        return Ok(true);
      }
      SqlType::Int1 => {
        fill_i64_lane(chunk, col, start, window, bitmap, |v| {
          Ok(Datum::Int1(i8::try_from(v).map_err(|_| int_range_error())?))
        })?;
        return Ok(true);
      }
      SqlType::Bool => {
        fill_i64_lane(chunk, col, start, window, bitmap, |v| {
          Ok(Datum::Bool(
            decode_bool_i64(v).ok_or(Error::Invalid("coprocessor boolean is out of range"))?,
          ))
        })?;
        return Ok(true);
      }
      SqlType::Date => {
        fill_i64_lane(chunk, col, start, window, bitmap, |v| {
          Ok(Datum::Date(
            decode_date_wire(v).ok_or(Error::Invalid("coprocessor date is out of range"))?,
          ))
        })?;
        return Ok(true);
      }
      SqlType::Time => {
        fill_i64_lane(chunk, col, start, window, bitmap, |v| Ok(Datum::Time(v)))?;
        return Ok(true);
      }
      SqlType::Timestamp | SqlType::TimestampTz => {
        fill_i64_lane(chunk, col, start, window, bitmap, |v| {
          Ok(Datum::Timestamp(
            Timestamp::from_microsecond(v)
              .map_err(|_| Error::Invalid("coprocessor timestamp is out of range"))?,
          ))
        })?;
        return Ok(true);
      }
      SqlType::Interval => {
        fill_i64_lane(chunk, col, start, window, bitmap, |v| {
          Ok(Datum::Interval(anydb_base::SqlInterval {
            month: 0,
            day: 0,
            micro: v,
          }))
        })?;
        return Ok(true);
      }
      _ => {}
    }
  }
  if ty == SqlType::Float8
    && let Some(slice) = batch.col_f64_slice(col)
  {
    let Some(window) = slice.get(start..end) else {
      return Ok(false);
    };
    if bitmap.is_none() {
      for &v in window {
        chunk.push_cell(col, Datum::Float8(v))?;
      }
    } else {
      for (offset, &v) in window.iter().enumerate() {
        let datum = if col_bm_is_null(bitmap, start.saturating_add(offset)) {
          Datum::Null
        } else {
          Datum::Float8(v)
        };
        chunk.push_cell(col, datum)?;
      }
    }
    return Ok(true);
  }
  if ty == SqlType::Float4
    && let Some(slice) = batch.col_f32_slice(col)
  {
    let Some(window) = slice.get(start..end) else {
      return Ok(false);
    };
    if bitmap.is_none() {
      for &v in window {
        chunk.push_cell(col, Datum::Float4(v))?;
      }
    } else {
      for (offset, &v) in window.iter().enumerate() {
        let datum = if col_bm_is_null(bitmap, start.saturating_add(offset)) {
          Datum::Null
        } else {
          Datum::Float4(v)
        };
        chunk.push_cell(col, datum)?;
      }
    }
    return Ok(true);
  }
  if is_text_ty(ty)
    && let Some((byte_li, off_li)) = batch.col_text_buf(col)
  {
    let trim = ty == SqlType::Bpchar;
    for row in start..end {
      if col_bm_is_null(bitmap, row) {
        chunk.push_cell(col, Datum::Null)?;
        continue;
      }
      let (Some(&s), Some(&e)) = (off_li.get(row), off_li.get(row.saturating_add(1))) else {
        return Ok(false);
      };
      let (Ok(s), Ok(e)) = (usize::try_from(s), usize::try_from(e)) else {
        return Ok(false);
      };
      let Some(raw) = byte_li.get(s..e) else {
        return Ok(false);
      };
      let text = from_utf8(raw)
        .map_err(|_| Error::Invalid("coprocessor text payload is not valid UTF-8"))?;
      let text = if trim {
        text.trim_end_matches(' ')
      } else {
        text
      };
      chunk.push_cell(col, Datum::Text(text))?;
    }
    return Ok(true);
  }
  if matches!(ty, SqlType::Bytea | SqlType::Raw | SqlType::Blob)
    && let Some((byte_li, off_li)) = batch.col_bytea_buf(col)
  {
    for row in start..end {
      if col_bm_is_null(bitmap, row) {
        chunk.push_cell(col, Datum::Null)?;
        continue;
      }
      let (Some(&s), Some(&e)) = (off_li.get(row), off_li.get(row.saturating_add(1))) else {
        return Ok(false);
      };
      let (Ok(s), Ok(e)) = (usize::try_from(s), usize::try_from(e)) else {
        return Ok(false);
      };
      let Some(raw) = byte_li.get(s..e) else {
        return Ok(false);
      };
      chunk.push_cell(col, Datum::Bytea(raw))?;
    }
    return Ok(true);
  }
  if matches!(ty, SqlType::Numeric | SqlType::Money)
    && let Some(slice) = batch.col_decimal_slice(col)
  {
    let Some(window) = slice.get(start..end) else {
      return Ok(false);
    };
    for (offset, dec) in window.iter().enumerate() {
      if col_bm_is_null(bitmap, start.saturating_add(offset)) {
        chunk.push_cell(col, Datum::Null)?;
      } else if numeric_scale.is_none_or(|scale| dec.scale() == Some(i64::from(scale))) {
        chunk.push_cell(col, Datum::Numeric(dec))?;
      } else {
        let scaled =
          anydb_base::apply_numeric_scale(OwnedDatum::Numeric(dec.clone()), numeric_scale);
        chunk.push_cell(col, scaled.as_datum())?;
      }
    }
    return Ok(true);
  }
  if ty == SqlType::Vector
    && let Some((val_li, off_li)) = batch.col_vector_buf(col)
  {
    for row in start..end {
      if col_bm_is_null(bitmap, row) {
        chunk.push_cell(col, Datum::Null)?;
        continue;
      }
      let (Some(&s), Some(&e)) = (off_li.get(row), off_li.get(row.saturating_add(1))) else {
        return Ok(false);
      };
      let (Ok(s), Ok(e)) = (usize::try_from(s), usize::try_from(e)) else {
        return Ok(false);
      };
      let Some(slice) = val_li.get(s..e) else {
        return Ok(false);
      };
      chunk.push_cell(col, Datum::Vector(slice))?;
    }
    return Ok(true);
  }
  Ok(false)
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
  copr_chunk_slice(
    batch,
    0,
    batch.row_cnt(),
    out_ty,
    default_li,
    numeric_scale_li,
  )
}

/// Borrows one wire payload without allocating when it already matches the
/// declared type and scale.
fn copr_borrowed<'a>(
  value: &'a CoprValue,
  ty: SqlType,
  numeric_scale: Option<u16>,
) -> Option<Datum<'a>> {
  match value {
    CoprValue::Text(raw) if ty == SqlType::Bpchar => from_utf8(raw.as_ref())
      .ok()
      .map(|text| Datum::Text(text.trim_end_matches(' '))),
    CoprValue::Text(raw) if is_text_ty(ty) => from_utf8(raw.as_ref()).ok().map(Datum::Text),
    CoprValue::Bytea(raw) if matches!(ty, SqlType::Bytea | SqlType::Raw | SqlType::Blob) => {
      Some(Datum::Bytea(raw.as_ref()))
    }
    CoprValue::Decimal(decimal)
      if matches!(ty, SqlType::Numeric | SqlType::Money)
        && numeric_scale.is_none_or(|scale| decimal.scale() == Some(i64::from(scale))) =>
    {
      Some(Datum::Numeric(decimal))
    }
    CoprValue::Vector(item_li) if ty == SqlType::Vector => Some(Datum::Vector(item_li.as_slice())),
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
      SqlType::Float8 | SqlType::BinaryDouble => OwnedDatum::Float8(*raw),
      SqlType::Numeric | SqlType::Money => numeric_from_text(&raw.to_string())?,
      ty if is_text_ty(ty) => OwnedDatum::Text(raw.to_string().into()),
      _ => return Err(type_mismatch_error()),
    },
    CoprValue::Bytea(raw) => return copr_bytea(raw, ty),
    CoprValue::Text(raw) => return copr_text(raw, ty),
    CoprValue::Vector(raw) if ty == SqlType::Vector => OwnedDatum::Vector(raw.clone()),
    CoprValue::Decimal(dec) if matches!(ty, SqlType::Numeric | SqlType::Money) => {
      OwnedDatum::Numeric(dec.clone())
    }
    CoprValue::Vector(_) | CoprValue::Decimal(_) => return Err(type_mismatch_error()),
  })
}

/// Converts a binary coprocessor cell into the declared SQL type.
///
/// TiKV sends `uuid`, `json`/`jsonb`, and binary columns through `TP_BLOB` or
/// `TP_JSON`; malformed payloads and mismatched target types fail closed.
fn copr_bytea(raw: &LocalHipByt<'static>, ty: SqlType) -> Result<OwnedDatum> {
  Ok(match ty {
    SqlType::Bytea | SqlType::Raw | SqlType::Blob => OwnedDatum::Bytea(raw.clone()),
    SqlType::Uuid => OwnedDatum::Uuid(
      Uuid::from_slice(raw).map_err(|_| Error::Invalid("coprocessor UUID payload is invalid"))?,
    ),
    SqlType::Jsonb => {
      let view = JsonbRef::from_bytes(raw)
        .ok_or(Error::Invalid("coprocessor JSONB payload is invalid"))?;
      OwnedDatum::Jsonb(JsonbDoc::from_ref(&view))
    }
    SqlType::Json => OwnedDatum::Text(LocalHipStr::from(utf8_str(raw)?)),
    SqlType::Inet | SqlType::Cidr => OwnedDatum::Inet(
      utf8_str(raw)?
        .parse()
        .map_err(|_| Error::Invalid("coprocessor inet payload is invalid"))?,
    ),
    SqlType::Bpchar => OwnedDatum::Text(LocalHipStr::from(utf8_str(raw)?.trim_end_matches(' '))),
    ty if is_text_ty(ty) => OwnedDatum::Text(LocalHipStr::from(utf8_str(raw)?)),
    _ => return Err(type_mismatch_error()),
  })
}

/// Decodes UTF-8 text or rejects malformed byte payloads.
fn utf8_str(raw: &[u8]) -> Result<&str> {
  from_utf8(raw).map_err(|_| Error::Invalid("coprocessor text payload is not valid UTF-8"))
}

fn copr_int(raw: i64, ty: SqlType) -> Result<OwnedDatum> {
  Ok(match ty {
    SqlType::Bool => OwnedDatum::Bool(
      decode_bool_i64(raw).ok_or(Error::Invalid("coprocessor boolean is out of range"))?,
    ),
    SqlType::Int1 => OwnedDatum::Int1(i8::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Int2 | SqlType::Year => {
      OwnedDatum::Int2(i16::try_from(raw).map_err(|_| int_range_error())?)
    }
    SqlType::Int4 => OwnedDatum::Int4(i32::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Int8 => OwnedDatum::Int8(raw),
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
    SqlType::Date => OwnedDatum::Date(
      decode_date_wire(raw).ok_or(Error::Invalid("coprocessor date is out of range"))?,
    ),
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
    ty if is_text_ty(ty) => OwnedDatum::Text(raw.to_string().into()),
    _ => return Err(type_mismatch_error()),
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
    SqlType::Uint8 | SqlType::Set64 => OwnedDatum::Uint8(raw),
    SqlType::Uint128 => OwnedDatum::Uint128(u128::from(raw).into()),
    SqlType::Oid => OwnedDatum::Oid(u32::try_from(raw).map_err(|_| int_range_error())?),
    SqlType::Bool => OwnedDatum::Bool(
      i64::try_from(raw)
        .ok()
        .and_then(decode_bool_i64)
        .ok_or(Error::Invalid("coprocessor boolean is out of range"))?,
    ),
    SqlType::Int128 => OwnedDatum::Int128(i128::from(raw).into()),
    SqlType::Float4 | SqlType::BinaryFloat => OwnedDatum::Float4(raw as f32),
    SqlType::Float8 | SqlType::BinaryDouble => OwnedDatum::Float8(raw as f64),
    SqlType::Numeric | SqlType::Money => OwnedDatum::Numeric(SqlDecimal::from(i128::from(raw))),
    ty if is_text_ty(ty) => OwnedDatum::Text(raw.to_string().into()),
    SqlType::Date
    | SqlType::Time
    | SqlType::Timestamp
    | SqlType::TimestampTz
    | SqlType::Interval => copr_int(i64::try_from(raw).map_err(|_| int_range_error())?, ty)?,
    _ => return Err(type_mismatch_error()),
  })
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
    SqlType::Bool => {
      let value = if raw.eq_ignore_ascii_case("t")
        || raw.eq_ignore_ascii_case("true")
        || raw == "1"
      {
        true
      } else if raw.eq_ignore_ascii_case("f") || raw.eq_ignore_ascii_case("false") || raw == "0" {
        false
      } else {
        return Err(Error::Invalid("coprocessor boolean payload is invalid"));
      };
      OwnedDatum::Bool(value)
    }
    SqlType::Bytea | SqlType::Raw | SqlType::Blob => {
      OwnedDatum::Bytea(raw.as_bytes().to_vec().into())
    }
    SqlType::Json => OwnedDatum::Text(raw.to_owned().into()),
    SqlType::Uuid => OwnedDatum::Uuid(
      raw
        .parse()
        .map_err(|_| Error::Invalid("coprocessor UUID payload is invalid"))?,
    ),
    SqlType::Inet | SqlType::Cidr => OwnedDatum::Inet(
      raw
        .parse()
        .map_err(|_| Error::Invalid("coprocessor inet payload is invalid"))?,
    ),
    SqlType::Numeric | SqlType::Money => numeric_from_text(raw)?,
    SqlType::Bpchar => OwnedDatum::Text(LocalHipStr::from(raw.trim_end_matches(' '))),
    ty if is_text_ty(ty) => OwnedDatum::Text(raw.to_owned().into()),
    _ => return Err(type_mismatch_error()),
  })
}

fn numeric_from_text(raw: &str) -> Result<OwnedDatum> {
  let decimal = raw
    .parse::<bigdecimal::BigDecimal>()
    .map_err(|_| Error::Invalid("coprocessor numeric payload is invalid"))?;
  Ok(OwnedDatum::Numeric(SqlDecimal::finite(decimal)))
}
