//! Wire-format decoding straight into [`CoprColumnData`] buffers.

use core::{mem::{replace, take}, str::from_utf8};

use anydb_base::SqlDecimal;
use anydb_kv_proto::tipb::{self, FieldType};
use anydb_tuple::{
  Error as TupleError, MyTime, NANO_PER_MICRO, VectorFloat32Ref, decode_chunk_decimal,
  decode_chunk_decimal_parts,
};

use super::{
  CoprColumnData, DECIMAL_CELL_LEN, FIXED_CELL_LEN_4, FIXED_CELL_LEN_8, bitmap_is_null,
  buf::append_bitmap,
};
use crate::{
  copr::{
    TP_BLOB, TP_DATE, TP_DATETIME, TP_DOUBLE, TP_DURATION, TP_FLOAT, TP_JSON, TP_LONG_LONG,
    TP_NEW_DECIMAL, TP_TIMESTAMP, TP_VECTOR_FLOAT32, UNSIGNED_FLAG,
  },
  error::{KvError, KvResult},
};

/// Concatenated row handles and their `u32` offset table.
pub(super) type HandlePair = (Vec<u8>, Vec<u32>);

/// Extracts optional row handles without allocating when `row_meta_li` is empty.
pub(super) fn extract_row_meta_handle_li(row_meta_li: &[tipb::RowMeta]) -> KvResult<HandlePair> {
  if row_meta_li.is_empty() {
    return Ok((Vec::new(), Vec::new()));
  }
  let byte_len = row_meta_li
    .len()
    .checked_mul(8)
    .ok_or(KvError::Coprocessor("chunk row metadata overflow"))?;
  u32::try_from(byte_len).map_err(|_| KvError::Coprocessor("batch handle buffer exceeds u32::MAX"))?;
  let mut handle_buf = Vec::with_capacity(byte_len);
  let mut handle_off = Vec::with_capacity(row_meta_li.len().saturating_add(1));
  handle_off.push(0);
  for meta in row_meta_li {
    handle_buf.extend_from_slice(&meta.handle.to_be_bytes());
    let end = u32::try_from(handle_buf.len())
      .map_err(|_| KvError::Coprocessor("batch handle buffer exceeds u32::MAX"))?;
    handle_off.push(end);
  }
  Ok((handle_buf, handle_off))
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

/// Decodes one wire chunk column directly into its compact columnar buffer.
pub(super) fn decode_chunk_column(
  cursor: &mut &[u8],
  field: &FieldType,
) -> KvResult<(CoprColumnData, usize)> {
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
  let data = take_byte_slice(cursor, data_len)?;
  let null_bitmap = bitmap.map(<[u8]>::to_vec);
  let col = match (fixed_len, offset_li) {
    (Some(FIXED_CELL_LEN_4), _) => decode_fixed4_col(field, data, null_bitmap)?,
    (Some(FIXED_CELL_LEN_8), _) => decode_fixed8_col(field, data, bitmap, null_bitmap)?,
    (Some(_), _) => decode_decimal_col(data, bitmap, null_bitmap)?,
    (None, Some(offset_li)) => decode_var_col(field, data, &offset_li, bitmap, null_bitmap)?,
    (None, None) => {
      return Err(KvError::Coprocessor("missing chunk column offset"));
    }
  };
  Ok((col, len))
}

/// Decodes one four-byte fixed column directly into a contiguous `Vec<f32>`.
fn decode_fixed4_col(
  field: &FieldType,
  data: &[u8],
  null_bitmap: Option<Vec<u8>>,
) -> KvResult<CoprColumnData> {
  if field.tp != TP_FLOAT {
    return Err(KvError::Coprocessor("unknown four-byte chunk cell type"));
  }
  let (cell_li, _) = data.as_chunks::<FIXED_CELL_LEN_4>();
  let value_li: Vec<f32> = cell_li
    .iter()
    .map(|cell| f32::from_le_bytes(*cell))
    .collect();
  Ok(CoprColumnData::Float4 {
    value_li,
    null_bitmap,
  })
}

/// Decodes one eight-byte fixed column directly into a contiguous native slice.
fn decode_fixed8_col(
  field: &FieldType,
  data: &[u8],
  bitmap: Option<&[u8]>,
  null_bitmap: Option<Vec<u8>>,
) -> KvResult<CoprColumnData> {
  let (cell_li, _) = data.as_chunks::<FIXED_CELL_LEN_8>();
  match field.tp {
    TP_DOUBLE => {
      let value_li: Vec<f64> = cell_li
        .iter()
        .map(|cell| f64::from_le_bytes(*cell))
        .collect();
      Ok(CoprColumnData::Float8 {
        value_li,
        null_bitmap,
      })
    }
    TP_LONG_LONG | 1 | 2 | 3 | 9 | 13 => {
      if field.flag & UNSIGNED_FLAG != 0 {
        let value_li: Vec<u64> = cell_li
          .iter()
          .map(|cell| u64::from_le_bytes(*cell))
          .collect();
        Ok(CoprColumnData::Uint {
          value_li,
          null_bitmap,
        })
      } else {
        let value_li: Vec<i64> = cell_li
          .iter()
          .map(|cell| i64::from_le_bytes(*cell))
          .collect();
        Ok(CoprColumnData::Int {
          value_li,
          null_bitmap,
        })
      }
    }
    TP_DURATION => {
      let value_li: Vec<i64> = cell_li
        .iter()
        .enumerate()
        .map(|(row, cell)| {
          if bitmap_is_null(bitmap, row) {
            0
          } else {
            i64::from_le_bytes(*cell) / NANO_PER_MICRO
          }
        })
        .collect();
      Ok(CoprColumnData::Int {
        value_li,
        null_bitmap,
      })
    }
    TP_DATE => {
      let mut value_li = Vec::with_capacity(cell_li.len());
      for (row, cell) in cell_li.iter().enumerate() {
        if bitmap_is_null(bitmap, row) {
          value_li.push(0);
        } else {
          let day = MyTime::unpack_chunk_bit(u64::from_le_bytes(*cell))
            .to_unix_day()
            .map_err(|_| KvError::Coprocessor("invalid date chunk cell"))?;
          value_li.push(i64::from(day));
        }
      }
      Ok(CoprColumnData::Int {
        value_li,
        null_bitmap,
      })
    }
    TP_TIMESTAMP | TP_DATETIME => {
      let mut value_li = Vec::with_capacity(cell_li.len());
      for (row, cell) in cell_li.iter().enumerate() {
        if bitmap_is_null(bitmap, row) {
          value_li.push(0);
        } else {
          let micro = MyTime::unpack_chunk_bit(u64::from_le_bytes(*cell))
            .to_unix_micro()
            .map_err(|_| KvError::Coprocessor("invalid datetime chunk cell"))?;
          value_li.push(micro);
        }
      }
      Ok(CoprColumnData::Int {
        value_li,
        null_bitmap,
      })
    }
    _ => Err(KvError::Coprocessor("unknown eight-byte chunk cell type")),
  }
}

/// Decodes one `TP_NEW_DECIMAL` column preserving exact `SqlDecimal` values.
fn decode_decimal_col(
  data: &[u8],
  bitmap: Option<&[u8]>,
  null_bitmap: Option<Vec<u8>>,
) -> KvResult<CoprColumnData> {
  let (cell_li, _) = data.as_chunks::<DECIMAL_CELL_LEN>();
  if let Some(col) = decode_decimal_fixed(cell_li, bitmap, &null_bitmap)? {
    return Ok(col);
  }
  decode_decimal_legacy(cell_li, bitmap, null_bitmap)
}

/// Decodes uniform-scale small chunk cells directly into a Copy decimal lane.
fn decode_decimal_fixed(
  cell_li: &[[u8; DECIMAL_CELL_LEN]],
  bitmap: Option<&[u8]>,
  null_bitmap: &Option<Vec<u8>>,
) -> KvResult<Option<CoprColumnData>> {
  let mut values64 = Vec::with_capacity(cell_li.len());
  let mut values128: Option<Vec<i128>> = None;
  let mut scale: Option<i16> = None;
  let mut fits_i64 = true;
  for (row, cell) in cell_li.iter().enumerate() {
    if bitmap_is_null(bitmap, row) {
      if let Some(values) = values128.as_mut() {
        values.push(0);
      } else {
        values64.push(0);
      }
      continue;
    }
    let parts = decode_chunk_decimal_parts(cell)
      .map_err(|_| KvError::Coprocessor("invalid decimal chunk cell"))?;
    let Some((coef, frac, precision)) = parts else {
      return Ok(None);
    };
    if *scale.get_or_insert(frac) != frac {
      return Ok(None);
    }
    if fits_i64
      && precision <= 18
      && let Ok(value) = i64::try_from(coef)
    {
      values64.push(value);
      continue;
    }
    if fits_i64 {
      let mut promoted = Vec::with_capacity(cell_li.len());
      promoted.extend(values64.drain(..).map(i128::from));
      promoted.push(coef);
      values128 = Some(promoted);
      fits_i64 = false;
    } else if let Some(values) = values128.as_mut() {
      values.push(coef);
    }
  }
  let scale = scale.unwrap_or(0);
  if fits_i64 {
    return Ok(Some(CoprColumnData::Decimal64 {
      value_li: values64,
      scale,
      null_bitmap: null_bitmap.clone(),
    }));
  }
  Ok(Some(CoprColumnData::Decimal128 {
    value_li: values128.unwrap_or_default(),
    scale,
    null_bitmap: null_bitmap.clone(),
  }))
}

/// Decodes mixed-scale or wide chunk cells into legacy `SqlDecimal` values.
fn decode_decimal_legacy(
  cell_li: &[[u8; DECIMAL_CELL_LEN]],
  bitmap: Option<&[u8]>,
  null_bitmap: Option<Vec<u8>>,
) -> KvResult<CoprColumnData> {
  let mut value_li = Vec::with_capacity(cell_li.len());
  match bitmap {
    None => {
      for cell in cell_li {
        let dec = decode_chunk_decimal(cell)
          .map_err(|_| KvError::Coprocessor("invalid decimal chunk cell"))?;
        value_li.push(dec);
      }
    }
    Some(bitmap) => {
      let zero = SqlDecimal::from(0_i128);
      for (row, cell) in cell_li.iter().enumerate() {
        if bitmap_is_null(Some(bitmap), row) {
          value_li.push(zero.clone());
        } else {
          let dec = decode_chunk_decimal(cell)
            .map_err(|_| KvError::Coprocessor("invalid decimal chunk cell"))?;
          value_li.push(dec);
        }
      }
    }
  }
  Ok(CoprColumnData::Decimal {
    value_li,
    null_bitmap,
  })
}

/// Decodes one variable-width column (`Text`, `Bytea`/`Json`, or `VectorFloat32`).
fn decode_var_col(
  field: &FieldType,
  data: &[u8],
  offset_li: &[usize],
  bitmap: Option<&[u8]>,
  null_bitmap: Option<Vec<u8>>,
) -> KvResult<CoprColumnData> {
  match field.tp {
    TP_BLOB | TP_JSON => {
      let off_li = to_u32_offset_li(offset_li)?;
      Ok(CoprColumnData::Bytea {
        byte_li: data.to_vec(),
        off_li,
        null_bitmap,
      })
    }
    TP_VECTOR_FLOAT32 => decode_vector_col(data, offset_li, bitmap, null_bitmap),
    _ => decode_text_col(data, offset_li, bitmap, null_bitmap),
  }
}

/// Decodes a UTF-8 text column with single-pass validation and bulk copy.
fn decode_text_col(
  data: &[u8],
  offset_li: &[usize],
  bitmap: Option<&[u8]>,
  null_bitmap: Option<Vec<u8>>,
) -> KvResult<CoprColumnData> {
  if bitmap.is_none() {
    // Validate the contiguous buffer once and verify every cell boundary lands
    // on a UTF-8 character boundary before copying the whole payload at once.
    let text =
      from_utf8(data).map_err(|_| KvError::Coprocessor("text datum is not valid UTF-8"))?;
    for &offset in offset_li {
      if !text.is_char_boundary(offset) {
        return Err(KvError::Coprocessor("text datum is not valid UTF-8"));
      }
    }
    let off_li = to_u32_offset_li(offset_li)?;
    return Ok(CoprColumnData::Text {
      byte_li: data.to_vec(),
      off_li,
      null_bitmap: None,
    });
  }
  // When nulls are present, skip validating null slots (which may carry raw
  // filler bytes) and compact only valid non-null slices into one UTF-8 buffer.
  let mut byte_li = Vec::with_capacity(data.len());
  let mut off_li = Vec::with_capacity(offset_li.len());
  off_li.push(0);
  for (row, pair) in offset_li.windows(2).enumerate() {
    if !bitmap_is_null(bitmap, row) {
      let raw = &data[pair[0]..pair[1]];
      from_utf8(raw).map_err(|_| KvError::Coprocessor("text datum is not valid UTF-8"))?;
      byte_li.extend_from_slice(raw);
    }
    let end = u32::try_from(byte_li.len())
      .map_err(|_| KvError::Coprocessor("chunk column offset exceeds u32::MAX"))?;
    off_li.push(end);
  }
  Ok(CoprColumnData::Text {
    byte_li,
    off_li,
    null_bitmap,
  })
}

/// Decodes a `VectorFloat32` column into one flat `f32` buffer plus offsets.
fn decode_vector_col(
  data: &[u8],
  offset_li: &[usize],
  bitmap: Option<&[u8]>,
  null_bitmap: Option<Vec<u8>>,
) -> KvResult<CoprColumnData> {
  let mut value_li = Vec::new();
  let mut off_li = Vec::with_capacity(offset_li.len());
  off_li.push(0);
  for (row, pair) in offset_li.windows(2).enumerate() {
    if !bitmap_is_null(bitmap, row) {
      let mut slice = &data[pair[0]..pair[1]];
      let vector = VectorFloat32Ref::decode(&mut slice).map_err(vector_error)?;
      if !slice.is_empty() {
        return Err(KvError::Coprocessor("trailing bytes in vector payload"));
      }
      let (cell_li, _) = vector.as_raw().as_chunks::<FIXED_CELL_LEN_4>();
      value_li.extend(cell_li.iter().map(|chunk| f32::from_le_bytes(*chunk)));
    }
    let end = u32::try_from(value_li.len())
      .map_err(|_| KvError::Coprocessor("chunk vector offset exceeds u32::MAX"))?;
    off_li.push(end);
  }
  Ok(CoprColumnData::Vector {
    value_li,
    off_li,
    null_bitmap,
  })
}

/// Converts validated `usize` offsets into compact `u32` offsets.
fn to_u32_offset_li(offset_li: &[usize]) -> KvResult<Vec<u32>> {
  let mut out = Vec::with_capacity(offset_li.len());
  for &offset in offset_li {
    out.push(
      u32::try_from(offset)
        .map_err(|_| KvError::Coprocessor("chunk column offset exceeds u32::MAX"))?,
    );
  }
  Ok(out)
}

/// Maps a tuple codec failure onto a coprocessor error.
fn vector_error(error: TupleError) -> KvError {
  match error {
    TupleError::VectorNotFinite(_) => KvError::Coprocessor("vector element is not finite"),
    _ => KvError::Coprocessor("malformed vector payload"),
  }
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

impl CoprColumnData {
  /// Converts any decimal-family column into legacy `SqlDecimal` values.
  fn into_decimal_parts(self) -> (Vec<SqlDecimal>, Option<Vec<u8>>) {
    match self {
      Self::Decimal {
        value_li,
        null_bitmap,
      } => (value_li, null_bitmap),
      Self::Decimal64 {
        value_li,
        scale,
        null_bitmap,
      } => (
        value_li
          .into_iter()
          .map(|value| SqlDecimal::small(i128::from(value), scale))
          .collect(),
        null_bitmap,
      ),
      Self::Decimal128 {
        value_li,
        scale,
        null_bitmap,
      } => (
        value_li
          .into_iter()
          .map(|value| SqlDecimal::small(value, scale))
          .collect(),
        null_bitmap,
      ),
      _ => unreachable!("non-decimal column passed to decimal conversion"),
    }
  }
}

/// Appends two decimal-family columns, promoting narrow variants when lossless.
pub(super) fn append_decimal_family(
  left: &mut CoprColumnData,
  right: CoprColumnData,
  left_len: usize,
  right_len: usize,
) -> KvResult<()> {
  let mut replacement = None;
  if let CoprColumnData::Decimal64 {
    value_li: left_value,
    scale: left_scale,
    null_bitmap: left_bitmap,
  } = left
  {
    match &right {
      CoprColumnData::Decimal64 {
        value_li: right_value,
        scale: right_scale,
        null_bitmap: right_bitmap,
      } if *left_scale == *right_scale => {
        left_value.extend_from_slice(right_value);
        append_bitmap(left_bitmap, left_len, right_bitmap.as_deref(), right_len);
        return Ok(());
      }
      CoprColumnData::Decimal128 {
        value_li: right_value,
        scale: right_scale,
        null_bitmap: right_bitmap,
      } if *left_scale == *right_scale => {
        let old = take(left_value);
        let mut combined = Vec::with_capacity(old.len().saturating_add(right_value.len()));
        combined.extend(old.into_iter().map(i128::from));
        combined.extend(right_value.iter().copied());
        let mut bitmap = left_bitmap.take();
        append_bitmap(&mut bitmap, left_len, right_bitmap.as_deref(), right_len);
        replacement = Some(CoprColumnData::Decimal128 {
          value_li: combined,
          scale: *right_scale,
          null_bitmap: bitmap,
        });
      }
      _ => {}
    }
  }
  if let Some(new_left) = replacement {
    *left = new_left;
    return Ok(());
  }
  if let CoprColumnData::Decimal128 {
    value_li: left_value,
    scale: left_scale,
    null_bitmap: left_bitmap,
  } = left
  {
    match &right {
      CoprColumnData::Decimal128 {
        value_li: right_value,
        scale: right_scale,
        null_bitmap: right_bitmap,
      } if *left_scale == *right_scale => {
        left_value.extend_from_slice(right_value);
        append_bitmap(left_bitmap, left_len, right_bitmap.as_deref(), right_len);
        return Ok(());
      }
      CoprColumnData::Decimal64 {
        value_li: right_value,
        scale: right_scale,
        null_bitmap: right_bitmap,
      } if *left_scale == *right_scale => {
        left_value.extend(right_value.iter().map(|value| i128::from(*value)));
        append_bitmap(left_bitmap, left_len, right_bitmap.as_deref(), right_len);
        return Ok(());
      }
      _ => {}
    }
  }
  let left_owned = replace(
    left,
    CoprColumnData::Decimal {
      value_li: Vec::new(),
      null_bitmap: None,
    },
  );
  let (mut left_value, mut left_bitmap) = left_owned.into_decimal_parts();
  let (right_value, right_bitmap) = right.into_decimal_parts();
  left_value.extend(right_value);
  append_bitmap(
    &mut left_bitmap,
    left_len,
    right_bitmap.as_deref(),
    right_len,
  );
  *left = CoprColumnData::Decimal {
    value_li: left_value,
    null_bitmap: left_bitmap,
  };
  Ok(())
}
