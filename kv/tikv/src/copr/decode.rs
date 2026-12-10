//! `tipb::SelectResponse` decoding for chunk and default row encodings.

use core::{iter::repeat_n, mem::replace};

use anydb_kv_proto::tipb::{self, FieldType};
use anydb_tuple::{
  KeyDatum, MyTime, NANO_PER_MICRO, VectorFloat32Ref, decode, decode_chunk_decimal, decode_numeric,
};
use hipstr::LocalHipByt;
use prost::Message;

use super::{
  CoprBatch, CoprValue, TP_BLOB, TP_DATE, TP_DATETIME, TP_DOUBLE, TP_DURATION, TP_FLOAT, TP_JSON,
  TP_LONG_LONG, TP_NEW_DECIMAL, TP_TIMESTAMP, TP_VECTOR_FLOAT32, UNSIGNED_FLAG,
};
use crate::error::{KvError, KvResult};

/// Width of one four-byte fixed chunk cell.
const FIXED_CELL_LEN_4: usize = 4;
/// Width of one eight-byte fixed chunk cell.
const FIXED_CELL_LEN_8: usize = 8;
/// Width of one encoded `MyDecimal` chunk cell.
const DECIMAL_CELL_LEN: usize = 40;

/// Decodes one `tipb::SelectResponse` into typed rows.
///
/// Both response encodings are supported. `TypeChunk` reads the columnar
/// `Chunk.row_data` layout (null bitmap, fixed-width values or an offset table
/// plus variable-width bytes). `TypeDefault` reads sequential datum rows from
/// `Chunk.row_data`.
pub fn decode_select(out: &mut CoprBatch, data: &[u8], field_li: &[FieldType]) -> KvResult<()> {
  out.set_col_cnt(field_li.len())?;
  let resp = tipb::SelectResponse::decode(data)
    .map_err(|_| KvError::Coprocessor("malformed select response"))?;
  if resp.error.is_some() {
    return Err(KvError::Coprocessor(
      "tikv select response reported an error",
    ));
  }
  let encode_type =
    tipb::EncodeType::try_from(resp.encode_type).unwrap_or(tipb::EncodeType::TypeDefault);
  match encode_type {
    tipb::EncodeType::TypeChunk => {
      for chunk in resp.chunk_li {
        decode_chunk(out, &chunk, field_li)?;
      }
    }
    _ => {
      for chunk in resp.chunk_li {
        decode_default_chunk(out, &chunk, field_li)?;
      }
    }
  }
  Ok(())
}

/// Decodes one `TypeDefault` chunk whose `row_data` holds datum rows.
fn decode_default_chunk(
  out: &mut CoprBatch,
  chunk: &tipb::Chunk,
  field_li: &[FieldType],
) -> KvResult<()> {
  let col_cnt = field_li.len();
  let mut cursor = chunk.row_data.as_slice();
  let mut value_li = Vec::new();
  while !cursor.is_empty() {
    let datum = decode(&mut cursor).map_err(KvError::Tuple)?;
    let field = if col_cnt == 0 {
      None
    } else {
      field_li.get(value_li.len() % col_cnt)
    };
    value_li.push(datum_value(&datum, field));
  }
  if value_li.is_empty() {
    return Ok(());
  }
  if col_cnt == 0 {
    return Err(KvError::Coprocessor(
      "row datums are present without an output schema",
    ));
  }
  if !value_li.len().is_multiple_of(col_cnt) {
    return Err(KvError::Coprocessor(
      "row datum count is not a multiple of the output schema",
    ));
  }
  out.set_col_cnt(col_cnt)?;
  let row_cnt = value_li.len() / col_cnt;
  out.reserve_row_li(row_cnt, chunk.row_meta_li.len().saturating_mul(8));
  let mut value_iter = value_li.into_iter();
  for index in 0..row_cnt {
    let handle = chunk
      .row_meta_li
      .get(index)
      .map(|meta| meta.handle.to_be_bytes());
    out.push_row(
      handle.as_ref().map_or(&[][..], |handle| handle.as_slice()),
      value_iter.by_ref().take(col_cnt),
    )?;
  }
  Ok(())
}

/// Converts one decoded datum into a coprocessor value.
///
/// The output field decides whether a byte string is text or binary: TiDB
/// encodes both with the same datum codec, so only the schema separates a
/// `bytea` payload from a UTF-8 string. Temporal columns arrive as packed
/// `Time` values and are placed on the Unix timeline, while durations and
/// decimals keep their native units decoded.
fn datum_value(datum: &KeyDatum<'_>, field: Option<&FieldType>) -> CoprValue {
  match datum {
    KeyDatum::Null | KeyDatum::Min | KeyDatum::Max => CoprValue::Null,
    KeyDatum::Int(value) => CoprValue::Int(*value),
    KeyDatum::Uint(value) => match field.map(|field| field.tp) {
      Some(TP_DATE) => MyTime::unpack(*value)
        .to_unix_day()
        .map_or(CoprValue::Null, |day| CoprValue::Int(i64::from(day))),
      Some(TP_TIMESTAMP | TP_DATETIME) => MyTime::unpack(*value)
        .to_unix_micro()
        .map_or(CoprValue::Null, CoprValue::Int),
      _ => CoprValue::Uint(*value),
    },
    KeyDatum::Float(value) => CoprValue::Float(*value),
    KeyDatum::Bytea(value) => match field.map(|field| field.tp) {
      // JSON travels as binary bytes like a blob, so a lossy UTF-8 conversion
      // would corrupt it before the target type decodes it.
      Some(TP_BLOB | TP_JSON) => CoprValue::Bytea(LocalHipByt::from(&value[..])),
      Some(TP_VECTOR_FLOAT32) => CoprValue::Vector(decode_vector_raw(value)),
      _ => CoprValue::Text(String::from_utf8_lossy(value).into_owned().into()),
    },
    KeyDatum::Vector(vector) => CoprValue::Vector(
      vector
        .as_raw()
        .as_chunks::<4>()
        .0
        .iter()
        .map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]))
        .collect(),
    ),
    KeyDatum::Decimal(value) => decode_numeric(value).map_or(CoprValue::Null, CoprValue::Decimal),
    // A native JSON datum is already the binary payload, so keep its bytes and
    // let the target column type decode them.
    KeyDatum::Json(value) => CoprValue::Bytea(LocalHipByt::from(*value)),
    KeyDatum::Duration(value) => CoprValue::Int(*value / NANO_PER_MICRO),
  }
}

/// Decodes one columnar chunk.
///
/// Real TiKV 9 writes only `Chunk.row_data` and leaves `Chunk.row_meta_li`
/// empty, so the row count is taken from the leading `u32_le` length of every
/// column and every column must agree.
fn decode_chunk(out: &mut CoprBatch, chunk: &tipb::Chunk, field_li: &[FieldType]) -> KvResult<()> {
  if chunk.row_data.is_empty() || field_li.is_empty() {
    out.set_col_cnt(field_li.len())?;
    out.reserve_row_li(
      chunk.row_meta_li.len(),
      chunk.row_meta_li.len().saturating_mul(8),
    );
    for meta in &chunk.row_meta_li {
      let handle = meta.handle.to_be_bytes();
      out.push_row(&handle, repeat_n(CoprValue::Null, field_li.len()))?;
    }
    return Ok(());
  }
  let mut cursor = chunk.row_data.as_slice();
  let mut column_li = Vec::with_capacity(field_li.len());
  let mut row_cnt = None;
  for field in field_li {
    let value_li = decode_chunk_column(&mut cursor, field)?;
    match row_cnt {
      Some(expected) if expected != value_li.len() => {
        return Err(KvError::Coprocessor(
          "chunk columns have different row counts",
        ));
      }
      Some(_) => {}
      None => {
        let meta_cnt = chunk.row_meta_li.len();
        if meta_cnt != 0 && meta_cnt != value_li.len() {
          return Err(KvError::Coprocessor("chunk row metadata count mismatch"));
        }
        row_cnt = Some(value_li.len());
      }
    }
    column_li.push(value_li);
  }
  let row_cnt = row_cnt.unwrap_or(0);
  out.set_col_cnt(field_li.len())?;
  out.reserve_row_li(row_cnt, chunk.row_meta_li.len().saturating_mul(8));
  for index in 0..row_cnt {
    let handle = chunk
      .row_meta_li
      .get(index)
      .map(|meta| meta.handle.to_be_bytes());
    let col_li = column_li.iter_mut().map(|column| {
      column
        .get_mut(index)
        .map_or(CoprValue::Null, |value| replace(value, CoprValue::Null))
    });
    out.push_row(
      handle.as_ref().map_or(&[][..], |handle| handle.as_slice()),
      col_li,
    )?;
  }
  Ok(())
}

/// Width of one fixed-size chunk element, or `None` for a variable column.
fn chunk_fixed_len(tp: i32) -> Option<usize> {
  match tp {
    TP_FLOAT => Some(FIXED_CELL_LEN_4),
    TP_NEW_DECIMAL => Some(DECIMAL_CELL_LEN),
    TP_LONG_LONG | TP_DOUBLE | TP_TIMESTAMP | TP_DATE | TP_DURATION | TP_DATETIME => {
      Some(FIXED_CELL_LEN_8)
    }
    // TiKV stores Tiny, Short, Long, Int24 and Year as eight-byte chunks.
    1 | 2 | 3 | 9 | 13 => Some(FIXED_CELL_LEN_8),
    _ => None,
  }
}

/// Decodes one chunk column into a per-row value list.
fn decode_chunk_column(cursor: &mut &[u8], field: &FieldType) -> KvResult<Vec<CoprValue>> {
  let len = usize::try_from(read_u32_le(cursor)?)
    .map_err(|_| KvError::Coprocessor("chunk column length overflow"))?;
  let null_cnt = read_u32_le(cursor)?;
  let bitmap_len = len.div_ceil(8);
  let bitmap = if null_cnt == 0 {
    None
  } else {
    Some(take_byte_slice(cursor, bitmap_len)?)
  };
  let fixed_len = chunk_fixed_len(field.tp);
  let (offset_li, data_len) = match fixed_len {
    Some(width) => {
      let data_len = width
        .checked_mul(len)
        .ok_or(KvError::Coprocessor("chunk column length overflow"))?;
      (None, data_len)
    }
    None => {
      let required = len.saturating_add(1).saturating_mul(8);
      if cursor.len() < required {
        return Err(KvError::Coprocessor("chunk offset table is truncated"));
      }
      let mut offset_li = Vec::with_capacity(len.saturating_add(1));
      let mut previous = 0_usize;
      for _ in 0..=len {
        let raw = read_i64_le(cursor)?;
        let offset =
          usize::try_from(raw).map_err(|_| KvError::Coprocessor("negative chunk column offset"))?;
        if offset < previous {
          return Err(KvError::Coprocessor(
            "chunk column offsets are not monotonic",
          ));
        }
        previous = offset;
        offset_li.push(offset);
      }
      let end = *offset_li
        .last()
        .ok_or(KvError::Coprocessor("missing chunk column offset"))?;
      (Some(offset_li), end)
    }
  };
  // `take_byte_slice` already proved the payload length, and the offset table
  // above is monotonic and ends at `data.len()`. The per-row layout is
  // therefore known up front, so the row loop indexes proven slices instead of
  // re-checking the same bounds for every cell.
  let data = take_byte_slice(cursor, data_len)?;
  // The bitmap was taken with exactly `bitmap_len` bytes, so a row index below
  // `len` always addresses an existing byte.
  let is_null = |row: usize| bitmap.is_some_and(|bitmap| bitmap[row >> 3] & (1 << (row & 7)) == 0);
  let mut value_li = Vec::with_capacity(len);
  match (fixed_len, offset_li) {
    (Some(FIXED_CELL_LEN_4), _) => {
      let (cell_li, _) = data.as_chunks::<FIXED_CELL_LEN_4>();
      value_li.extend(cell_li.iter().enumerate().map(|(row, cell)| {
        if is_null(row) {
          CoprValue::Null
        } else {
          decode_fixed4(field, cell)
        }
      }));
    }
    (Some(FIXED_CELL_LEN_8), _) => {
      let (cell_li, _) = data.as_chunks::<FIXED_CELL_LEN_8>();
      value_li.extend(cell_li.iter().enumerate().map(|(row, cell)| {
        if is_null(row) {
          CoprValue::Null
        } else {
          decode_fixed8(field, cell)
        }
      }));
    }
    (Some(_), _) => {
      // The only other fixed width is a decimal cell.
      let (cell_li, _) = data.as_chunks::<DECIMAL_CELL_LEN>();
      value_li.extend(cell_li.iter().enumerate().map(|(row, cell)| {
        if is_null(row) {
          CoprValue::Null
        } else {
          decode_chunk_decimal(cell).map_or(CoprValue::Null, CoprValue::Decimal)
        }
      }));
    }
    (None, Some(offset_li)) => {
      // `offset_li` has `len + 1` monotonic entries ending at `data.len()`.
      value_li.extend(offset_li.windows(2).enumerate().map(|(row, pair)| {
        if is_null(row) {
          CoprValue::Null
        } else {
          decode_variable_cell(field, &data[pair[0]..pair[1]])
        }
      }));
    }
    (None, None) => {}
  }
  Ok(value_li)
}

/// Decodes one four-byte fixed cell of `field`.
fn decode_fixed4(field: &FieldType, cell: &[u8; FIXED_CELL_LEN_4]) -> CoprValue {
  match field.tp {
    TP_FLOAT => CoprValue::Float(f64::from(f32::from_le_bytes(*cell))),
    _ => CoprValue::Null,
  }
}

/// Decodes one eight-byte fixed cell of `field`.
fn decode_fixed8(field: &FieldType, cell: &[u8; FIXED_CELL_LEN_8]) -> CoprValue {
  match field.tp {
    TP_DOUBLE => CoprValue::Float(f64::from_le_bytes(*cell)),
    TP_LONG_LONG | 1 | 2 | 3 | 9 | 13 => {
      if field.flag & UNSIGNED_FLAG != 0 {
        CoprValue::Uint(u64::from_le_bytes(*cell))
      } else {
        CoprValue::Int(i64::from_le_bytes(*cell))
      }
    }
    TP_DURATION => CoprValue::Int(i64::from_le_bytes(*cell) / NANO_PER_MICRO),
    TP_DATE => MyTime::unpack_chunk_bit(u64::from_le_bytes(*cell))
      .to_unix_day()
      .map_or(CoprValue::Null, |day| CoprValue::Int(i64::from(day))),
    TP_TIMESTAMP | TP_DATETIME => MyTime::unpack_chunk_bit(u64::from_le_bytes(*cell))
      .to_unix_micro()
      .map_or(CoprValue::Null, CoprValue::Int),
    _ => CoprValue::Null,
  }
}

/// Decodes one variable-width chunk cell of `field`.
fn decode_variable_cell(field: &FieldType, raw: &[u8]) -> CoprValue {
  match field.tp {
    TP_BLOB => CoprValue::Bytea(LocalHipByt::from(raw)),
    // TiDB stores JSON in its own binary representation, not UTF-8 text.
    TP_JSON => CoprValue::Bytea(LocalHipByt::from(raw)),
    TP_VECTOR_FLOAT32 => {
      let mut slice = raw;
      match VectorFloat32Ref::decode(&mut slice) {
        Ok(vector) => CoprValue::Vector(
          vector
            .as_raw()
            .as_chunks::<4>()
            .0
            .iter()
            .map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]))
            .collect(),
        ),
        Err(_) => CoprValue::Null,
      }
    }
    _ => CoprValue::Text(String::from_utf8_lossy(raw).into_owned().into()),
  }
}

/// Decodes one `u32_le(dim) || f32_le[]` vector payload.
fn decode_vector_raw(raw: &[u8]) -> Vec<f32> {
  let Some(dim) = raw
    .get(..4)
    .and_then(|cell| cell.try_into().ok())
    .map(u32::from_le_bytes)
  else {
    return Vec::new();
  };
  let dim = usize::try_from(dim).unwrap_or(0);
  raw
    .get(4..)
    .unwrap_or(&[])
    .as_chunks::<4>()
    .0
    .iter()
    .take(dim)
    .map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]))
    .collect()
}

/// Reads one little-endian `u32`.
fn read_u32_le(cursor: &mut &[u8]) -> KvResult<u32> {
  let raw = take_byte_slice(cursor, 4)?;
  let cell: [u8; 4] = raw
    .try_into()
    .map_err(|_| KvError::Coprocessor("truncated chunk header"))?;
  Ok(u32::from_le_bytes(cell))
}

/// Reads one little-endian `i64`.
fn read_i64_le(cursor: &mut &[u8]) -> KvResult<i64> {
  let raw = take_byte_slice(cursor, 8)?;
  let cell: [u8; 8] = raw
    .try_into()
    .map_err(|_| KvError::Coprocessor("truncated chunk offset"))?;
  Ok(i64::from_le_bytes(cell))
}

/// Splits `len` bytes off the front of `cursor`.
fn take_byte_slice<'a>(cursor: &mut &'a [u8], len: usize) -> KvResult<&'a [u8]> {
  let (head, tail) = cursor
    .split_at_checked(len)
    .ok_or(KvError::Coprocessor("truncated chunk payload"))?;
  *cursor = tail;
  Ok(head)
}
