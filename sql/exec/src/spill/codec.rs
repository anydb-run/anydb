use core::str::from_utf8;

use anydb_base::{Error as BaseError, JsonbRef, SqlInterval, decode_datum, encode_datum};
use jiff::Timestamp;
use uuid::Uuid;

use crate::chunk::column::{
  ColumnVec,
  buf::{ByteBuf, FixedBuf},
};

/// Maximum supported `timetz` microseconds since midnight (`24:00:00`).
const TIMETZ_MAX_MICRO: i64 = 86_400_000_000;
/// Maximum supported `timetz` UTC offset in seconds (`±15:59:59`).
const TIMETZ_MAX_OFFSET_SEC: i32 = 15 * 3_600 + 59 * 60 + 59;

/// Sentinel byte at offset 8 marking columnar batch payloads.
const COLUMNAR_BATCH_TAG: u8 = 0xFE;

const COL_BOOL: u8 = 1;
const COL_I8: u8 = 2;
const COL_U8: u8 = 3;
const COL_I16: u8 = 4;
const COL_U16: u8 = 5;
const COL_I32: u8 = 6;
const COL_U32: u8 = 7;
const COL_I64: u8 = 8;
const COL_U64: u8 = 9;
const COL_F32: u8 = 10;
const COL_F64: u8 = 11;
const COL_DATE: u8 = 12;
const COL_TIME: u8 = 13;
const COL_OID: u8 = 14;
const COL_TIMESTAMP: u8 = 15;
const COL_INTERVAL: u8 = 16;
const COL_UUID: u8 = 17;
const COL_I128: u8 = 18;
const COL_U128: u8 = 19;
const COL_TIMETZ: u8 = 20;
const COL_DEC64: u8 = 21;
const COL_DEC128: u8 = 22;
const COL_TEXT: u8 = 23;
const COL_BYTEA: u8 = 24;
const COL_JSONB: u8 = 25;
const COL_DATUM: u8 = 26;

/// Maps shared codec failures onto executor spill errors.
fn map_codec_err(err: BaseError) -> Error {
  match err {
    BaseError::Codec(reason) => Error::CorruptSpill(reason),
    other => Error::from(other),
  }
}

/// Encodes a row range of one columnar chunk as a contiguous column-batch payload.
pub fn encode_chunk_range(
  col_ty: &[SqlType],
  chunk: &DataChunk,
  start: usize,
  end: usize,
) -> Result<Vec<u8>> {
  if start > end || end > chunk.row_len() || col_ty.len() > chunk.col_len() {
    return Err(Error::RowWidth);
  }
  let col_cnt =
    u32::try_from(col_ty.len()).map_err(|_| Error::CorruptSpill("row column count overflow"))?;
  let row_cnt = u32::try_from(end.saturating_sub(start))
    .map_err(|_| Error::CorruptSpill("row count overflow"))?;
  let mut out = Vec::with_capacity((row_cnt as usize).saturating_mul(col_ty.len().max(1) * 8) + 16);
  out.extend_from_slice(&col_cnt.to_le_bytes());
  out.extend_from_slice(&row_cnt.to_le_bytes());
  if col_ty.is_empty() || start == end {
    return Ok(out);
  }
  out.push(COLUMNAR_BATCH_TAG);
  let dense = chunk.sel_row_li().is_none();
  for (col, &ty) in col_ty.iter().enumerate() {
    if dense
      && let Some(lane) = chunk.lane(col)
      && lane.ty() == ty
    {
      encode_dense_lane(lane, start, end, &mut out)?;
      continue;
    }
    out.push(COL_DATUM);
    for row in start..end {
      let value = chunk.datum(row, col).ok_or(Error::RowWidth)?;
      encode_datum(value, &mut out).map_err(map_codec_err)?;
    }
  }
  Ok(out)
}

/// Decodes one block directly into a columnar [`DataChunk`].
pub fn decode_chunk(col_ty: &[SqlType], raw: &[u8], expected_row_cnt: usize) -> Result<DataChunk> {
  let col_len = read_u32(raw, 0)? as usize;
  let row_len = read_u32(raw, 4)? as usize;
  if col_len != col_ty.len() {
    return Err(Error::CorruptSpill(
      "column count does not match the schema",
    ));
  }
  if row_len != expected_row_cnt {
    return Err(Error::CorruptSpill("row count does not match the header"));
  }
  if col_len == 0 || row_len == 0 {
    if raw.len() != 8 {
      return Err(Error::CorruptSpill("trailing bytes after the last row"));
    }
    return if col_len == 0 {
      DataChunk::with_row_cnt(col_ty.to_vec(), row_len)
    } else {
      Ok(DataChunk::with_lane_capacity(col_ty.to_vec(), 0))
    };
  }
  if raw.get(8) != Some(&COLUMNAR_BATCH_TAG) {
    return Err(Error::CorruptSpill("missing columnar batch tag"));
  }
  decode_columnar_batch(col_ty, raw, row_len)
}

fn decode_columnar_batch(col_ty: &[SqlType], raw: &[u8], row_len: usize) -> Result<DataChunk> {
  let mut offset = 9;
  let mut col_li = Vec::with_capacity(col_ty.len());
  for &ty in col_ty {
    let lane = decode_lane(ty, row_len, raw, &mut offset)?;
    col_li.push(lane);
  }
  if offset != raw.len() {
    return Err(Error::CorruptSpill("trailing bytes after the last row"));
  }
  DataChunk::from_lane_li(col_ty.to_vec(), col_li, row_len, None)
}

fn push_null_mask<F: Fn(usize) -> bool>(start: usize, end: usize, is_null: F, out: &mut Vec<u8>) {
  let has_null = (start..end).any(&is_null);
  if !has_null {
    out.push(0);
    return;
  }
  out.push(1);
  let row_cnt = end - start;
  let byte_len = row_cnt.div_ceil(8);
  let base = out.len();
  out.resize(base + byte_len, 0);
  for idx in 0..row_cnt {
    if is_null(start + idx) {
      out[base + (idx >> 3)] |= 1_u8 << (idx & 7);
    }
  }
}

fn pack_null_words(raw: &[u8], offset: &mut usize, row_len: usize) -> Result<Vec<u64>> {
  let flag = take_u8(raw, offset)?;
  match flag {
    0 => Ok(Vec::new()),
    1 => {
      let byte_len = row_len.div_ceil(8);
      let bytes = take_slice(raw, offset, byte_len)?;
      let tail = row_len % 8;
      if tail != 0
        && let Some(&last) = bytes.last()
        && (last >> tail) != 0
      {
        return Err(Error::CorruptSpill("null bitmap padding bits are non-zero"));
      }
      Ok(bytes_to_u64_words(bytes, row_len))
    }
    _ => Err(Error::CorruptSpill("invalid column null flag")),
  }
}

fn bytes_to_u64_words(bytes: &[u8], bit_len: usize) -> Vec<u64> {
  let word_cnt = bit_len.div_ceil(64);
  let mut word_li = Vec::with_capacity(word_cnt);
  for chunk in bytes.chunks(8) {
    let mut buf = [0_u8; 8];
    buf[..chunk.len()].copy_from_slice(chunk);
    word_li.push(u64::from_le_bytes(buf));
  }
  let tail = bit_len % 64;
  if tail != 0
    && let Some(last) = word_li.last_mut()
  {
    *last &= (1_u64 << tail) - 1;
  }
  word_li
}

fn encode_fixed_slice<T: Copy, const N: usize>(
  tag: u8,
  buf: &FixedBuf<T>,
  start: usize,
  end: usize,
  out: &mut Vec<u8>,
  to_le: impl Fn(T) -> [u8; N],
) -> Result<()> {
  let slice = buf.value_li.get(start..end).ok_or(Error::RowWidth)?;
  out.push(tag);
  push_null_mask(start, end, |row| buf.is_null(row), out);
  out.reserve(slice.len().saturating_mul(N));
  for &val in slice {
    out.extend_from_slice(&to_le(val));
  }
  Ok(())
}

fn encode_byte_lane(
  tag: u8,
  buf: &ByteBuf,
  start: usize,
  end: usize,
  out: &mut Vec<u8>,
) -> Result<()> {
  let row_cnt = end - start;
  let byte_start = buf.off_li.get(start).copied().ok_or(Error::RowWidth)? as usize;
  let byte_end = buf.off_li.get(end).copied().ok_or(Error::RowWidth)? as usize;
  let payload = buf
    .buf_li
    .get(byte_start..byte_end)
    .ok_or(Error::RowWidth)?;
  let total_bytes =
    u32::try_from(payload.len()).map_err(|_| Error::CorruptSpill("column byte overflow"))?;
  let base_off = buf.off_li[start];
  out.push(tag);
  push_null_mask(start, end, |row| buf.is_null(row), out);
  if byte_lane_uses_fsst(tag) {
    return encode_text_lane(buf, start, end, out);
  }
  out.extend_from_slice(&total_bytes.to_le_bytes());
  out.reserve(row_cnt.saturating_mul(4).saturating_add(payload.len()));
  for &off in buf.off_li.get(start + 1..=end).ok_or(Error::RowWidth)? {
    let rel = off.checked_sub(base_off).ok_or(Error::RowWidth)?;
    out.extend_from_slice(&rel.to_le_bytes());
  }
  out.extend_from_slice(payload);
  Ok(())
}

fn encode_dense_lane(lane: &ColumnVec, start: usize, end: usize, out: &mut Vec<u8>) -> Result<()> {
  match lane {
    ColumnVec::Bool(buf) => {
      if end > buf.len() {
        return Err(Error::RowWidth);
      }
      out.push(COL_BOOL);
      push_null_mask(start, end, |row| buf.is_null(row), out);
      let row_cnt = end - start;
      let byte_len = row_cnt.div_ceil(8);
      let base = out.len();
      out.resize(base + byte_len, 0);
      for idx in 0..row_cnt {
        if buf.bool_at(start + idx).ok_or(Error::RowWidth)? {
          out[base + (idx >> 3)] |= 1_u8 << (idx & 7);
        }
      }
      Ok(())
    }
    ColumnVec::Int1(buf) => encode_fixed_slice(COL_I8, buf, start, end, out, i8::to_le_bytes),
    ColumnVec::Uint1(buf) => encode_fixed_slice(COL_U8, buf, start, end, out, u8::to_le_bytes),
    ColumnVec::Int2(buf) => encode_fixed_slice(COL_I16, buf, start, end, out, i16::to_le_bytes),
    ColumnVec::Uint2(buf) => encode_fixed_slice(COL_U16, buf, start, end, out, u16::to_le_bytes),
    ColumnVec::Int4(buf) => encode_fixed_slice(COL_I32, buf, start, end, out, i32::to_le_bytes),
    ColumnVec::Uint4(buf) => encode_fixed_slice(COL_U32, buf, start, end, out, u32::to_le_bytes),
    ColumnVec::Float4(buf) => encode_fixed_slice(COL_F32, buf, start, end, out, f32::to_le_bytes),
    ColumnVec::Date(buf) => encode_fixed_slice(COL_DATE, buf, start, end, out, i32::to_le_bytes),
    ColumnVec::Oid(buf) => encode_fixed_slice(COL_OID, buf, start, end, out, u32::to_le_bytes),
    ColumnVec::Int8(buf) => encode_fixed_slice(COL_I64, buf, start, end, out, i64::to_le_bytes),
    ColumnVec::Uint8(buf) => encode_fixed_slice(COL_U64, buf, start, end, out, u64::to_le_bytes),
    ColumnVec::Float8(buf) => encode_fixed_slice(COL_F64, buf, start, end, out, f64::to_le_bytes),
    ColumnVec::Time(buf) => encode_fixed_slice(COL_TIME, buf, start, end, out, i64::to_le_bytes),
    ColumnVec::Timestamp(buf) => encode_fixed_slice(COL_TIMESTAMP, buf, start, end, out, |ts| {
      ts.as_microsecond().to_le_bytes()
    }),
    ColumnVec::Interval(buf) => {
      let slice = buf.value_li.get(start..end).ok_or(Error::RowWidth)?;
      out.push(COL_INTERVAL);
      push_null_mask(start, end, |row| buf.is_null(row), out);
      out.reserve(slice.len().saturating_mul(16));
      for iv in slice {
        out.extend_from_slice(&iv.month.to_le_bytes());
        out.extend_from_slice(&iv.day.to_le_bytes());
        out.extend_from_slice(&iv.micro.to_le_bytes());
      }
      Ok(())
    }
    ColumnVec::Uuid(buf) => encode_fixed_slice(COL_UUID, buf, start, end, out, |u| *u.as_bytes()),
    ColumnVec::Int128(buf) => encode_fixed_slice(COL_I128, buf, start, end, out, i128::to_le_bytes),
    ColumnVec::Uint128(buf) => {
      encode_fixed_slice(COL_U128, buf, start, end, out, u128::to_le_bytes)
    }
    ColumnVec::TimeTz(buf) => {
      let slice = buf.value_li.get(start..end).ok_or(Error::RowWidth)?;
      out.push(COL_TIMETZ);
      push_null_mask(start, end, |row| buf.is_null(row), out);
      out.reserve(slice.len().saturating_mul(12));
      for &(micro, offset) in slice {
        out.extend_from_slice(&micro.to_le_bytes());
        out.extend_from_slice(&offset.to_le_bytes());
      }
      Ok(())
    }
    ColumnVec::Decimal64 { buf, scale, .. } => {
      let slice = buf.value_li.get(start..end).ok_or(Error::RowWidth)?;
      out.push(COL_DEC64);
      push_null_mask(start, end, |row| buf.is_null(row), out);
      out.extend_from_slice(&scale.to_le_bytes());
      out.reserve(slice.len().saturating_mul(8));
      for &val in slice {
        out.extend_from_slice(&val.to_le_bytes());
      }
      Ok(())
    }
    ColumnVec::Decimal128 { buf, scale, .. } => {
      let slice = buf.value_li.get(start..end).ok_or(Error::RowWidth)?;
      out.push(COL_DEC128);
      push_null_mask(start, end, |row| buf.is_null(row), out);
      out.extend_from_slice(&scale.to_le_bytes());
      out.reserve(slice.len().saturating_mul(16));
      for &val in slice {
        out.extend_from_slice(&val.to_le_bytes());
      }
      Ok(())
    }
    ColumnVec::Text(buf) => encode_byte_lane(COL_TEXT, buf, start, end, out),
    ColumnVec::Bytea(buf) => encode_byte_lane(COL_BYTEA, buf, start, end, out),
    ColumnVec::Jsonb(buf) => encode_byte_lane(COL_JSONB, buf, start, end, out),
    ColumnVec::Decimal(_) | ColumnVec::Owned(_) => {
      out.push(COL_DATUM);
      for row in start..end {
        let value = lane.datum(row).ok_or(Error::RowWidth)?;
        encode_datum(value, out).map_err(map_codec_err)?;
      }
      Ok(())
    }
  }
}

fn decode_fixed_vec<T, const N: usize>(
  raw: &[u8],
  offset: &mut usize,
  row_len: usize,
  from_le: impl Fn([u8; N]) -> Result<T>,
) -> Result<Vec<T>> {
  let byte_len = row_len
    .checked_mul(N)
    .ok_or(Error::CorruptSpill("column payload overflow"))?;
  let bytes = take_slice(raw, offset, byte_len)?;
  let mut out = Vec::with_capacity(row_len);
  for arr in bytes.as_chunks::<N>().0 {
    out.push(from_le(*arr)?);
  }
  Ok(out)
}

fn decode_byte_lane(
  ty: SqlType,
  tag: u8,
  raw: &[u8],
  offset: &mut usize,
  row_len: usize,
) -> Result<ColumnVec> {
  if byte_lane_uses_fsst(tag) {
    return decode_text_lane(ty, raw, offset, row_len);
  }
  let null_words = pack_null_words(raw, offset, row_len)?;
  let total_bytes = take_u32(raw, offset)? as usize;
  let off_bytes = row_len
    .checked_mul(4)
    .ok_or(Error::CorruptSpill("column offset table overflow"))?;
  let off_raw = take_slice(raw, offset, off_bytes)?;
  let payload = take_slice(raw, offset, total_bytes)?;
  let mut off_li = Vec::with_capacity(row_len.saturating_add(1));
  off_li.push(0_u32);
  let mut prev = 0_usize;
  for (row, chunk) in off_raw.as_chunks::<4>().0.iter().enumerate() {
    let cur = u32::from_le_bytes(*chunk);
    let cur_usize = cur as usize;
    if cur_usize < prev || cur_usize > total_bytes {
      return Err(Error::CorruptSpill("column byte offset out of range"));
    }
    let is_null = null_words
      .get(row / 64)
      .is_some_and(|w| w & (1_u64 << (row % 64)) != 0);
    if is_null {
      if cur_usize != prev {
        return Err(Error::CorruptSpill("null row carries non-empty byte span"));
      }
    } else {
      let slice = &payload[prev..cur_usize];
      match tag {
        COL_TEXT => {
          from_utf8(slice).map_err(|_| Error::CorruptSpill("text is not UTF-8"))?;
        }
        COL_BYTEA if ty == SqlType::Hash16 && slice.len() != 16 => {
          return Err(Error::CorruptSpill("hash16 width mismatch"));
        }
        COL_BYTEA if ty == SqlType::Hash32 && slice.len() != 32 => {
          return Err(Error::CorruptSpill("hash32 width mismatch"));
        }
        COL_JSONB if JsonbRef::from_bytes(slice).is_none() => {
          return Err(Error::CorruptSpill("jsonb"));
        }
        _ => {}
      }
    }
    off_li.push(cur);
    prev = cur_usize;
  }
  if prev != total_bytes {
    return Err(Error::CorruptSpill("column byte payload length mismatch"));
  }
  let mut buf = ByteBuf::with_capacity(ty, 0);
  if null_words.is_empty() {
    buf.buf_li = payload.to_vec();
    buf.off_li = off_li;
  } else {
    buf.buf_li.reserve(total_bytes);
    buf.off_li.reserve(row_len);
    for row in 0..row_len {
      let is_null = null_words
        .get(row / 64)
        .is_some_and(|w| w & (1_u64 << (row % 64)) != 0);
      if is_null {
        buf.push_null()?;
      } else {
        let start = off_li[row] as usize;
        let end = off_li[row + 1] as usize;
        buf.push(&payload[start..end])?;
      }
    }
  }
  Ok(match tag {
    COL_TEXT => ColumnVec::Text(buf),
    COL_BYTEA => ColumnVec::Bytea(buf),
    COL_JSONB => ColumnVec::Jsonb(buf),
    _ => return Err(Error::CorruptSpill("invalid byte column tag")),
  })
}

fn decode_lane(ty: SqlType, row_len: usize, raw: &[u8], offset: &mut usize) -> Result<ColumnVec> {
  let tag = take_u8(raw, offset)?;
  if tag == COL_DATUM {
    if row_len > raw.len().saturating_sub(*offset) {
      return Err(Error::CorruptSpill("row shape exceeds the payload"));
    }
    let mut lane = ColumnVec::with_capacity(ty, row_len);
    for _ in 0..row_len {
      let (value, used) = decode_datum(raw, *offset).map_err(map_codec_err)?;
      if !datum_matches_type(&value, ty) {
        return Err(Error::CorruptSpill(
          "datum value does not match schema type",
        ));
      }
      lane.push_datum(value.as_datum())?;
      *offset = offset
        .checked_add(used)
        .ok_or(Error::CorruptSpill("row offset overflow"))?;
    }
    return Ok(lane);
  }
  if !tag_matches_type(tag, ty) {
    return Err(Error::CorruptSpill(
      "column batch tag does not match schema",
    ));
  }
  match tag {
    COL_BOOL => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let bit_bytes = take_slice(raw, offset, row_len.div_ceil(8))?;
      let tail = row_len % 8;
      if tail != 0
        && let Some(&last) = bit_bytes.last()
        && (last >> tail) != 0
      {
        return Err(Error::CorruptSpill("bool padding bits are non-zero"));
      }
      let bit_li = bytes_to_u64_words(bit_bytes, row_len);
      Ok(ColumnVec::from_bool_parts(ty, bit_li, row_len, null_words))
    }
    COL_I8 => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let vals = decode_fixed_vec(raw, offset, row_len, |b: [u8; 1]| Ok(i8::from_le_bytes(b)))?;
      Ok(ColumnVec::Int1(FixedBuf::from_parts(ty, vals, null_words)))
    }
    COL_U8 => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let vals = decode_fixed_vec(raw, offset, row_len, |b: [u8; 1]| Ok(u8::from_le_bytes(b)))?;
      Ok(ColumnVec::Uint1(FixedBuf::from_parts(ty, vals, null_words)))
    }
    COL_I16 => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let vals = decode_fixed_vec(raw, offset, row_len, |b: [u8; 2]| Ok(i16::from_le_bytes(b)))?;
      Ok(ColumnVec::Int2(FixedBuf::from_parts(ty, vals, null_words)))
    }
    COL_U16 => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let vals = decode_fixed_vec(raw, offset, row_len, |b: [u8; 2]| Ok(u16::from_le_bytes(b)))?;
      Ok(ColumnVec::Uint2(FixedBuf::from_parts(ty, vals, null_words)))
    }
    COL_I32 | COL_DATE => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let vals = decode_fixed_vec(raw, offset, row_len, |b: [u8; 4]| Ok(i32::from_le_bytes(b)))?;
      let buf = FixedBuf::from_parts(ty, vals, null_words);
      Ok(if tag == COL_DATE {
        ColumnVec::Date(buf)
      } else {
        ColumnVec::Int4(buf)
      })
    }
    COL_U32 | COL_OID => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let vals = decode_fixed_vec(raw, offset, row_len, |b: [u8; 4]| Ok(u32::from_le_bytes(b)))?;
      let buf = FixedBuf::from_parts(ty, vals, null_words);
      Ok(if tag == COL_OID {
        ColumnVec::Oid(buf)
      } else {
        ColumnVec::Uint4(buf)
      })
    }
    COL_F32 => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let vals = decode_fixed_vec(raw, offset, row_len, |b: [u8; 4]| Ok(f32::from_le_bytes(b)))?;
      Ok(ColumnVec::Float4(FixedBuf::from_parts(
        ty, vals, null_words,
      )))
    }
    COL_I64 | COL_TIME => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let vals = decode_fixed_vec(raw, offset, row_len, |b: [u8; 8]| Ok(i64::from_le_bytes(b)))?;
      let buf = FixedBuf::from_parts(ty, vals, null_words);
      Ok(if tag == COL_TIME {
        ColumnVec::Time(buf)
      } else {
        ColumnVec::Int8(buf)
      })
    }
    COL_U64 => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let vals = decode_fixed_vec(raw, offset, row_len, |b: [u8; 8]| Ok(u64::from_le_bytes(b)))?;
      Ok(ColumnVec::Uint8(FixedBuf::from_parts(ty, vals, null_words)))
    }
    COL_F64 => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let vals = decode_fixed_vec(raw, offset, row_len, |b: [u8; 8]| Ok(f64::from_le_bytes(b)))?;
      Ok(ColumnVec::Float8(FixedBuf::from_parts(
        ty, vals, null_words,
      )))
    }
    COL_TIMESTAMP => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let vals = decode_fixed_vec(raw, offset, row_len, |b: [u8; 8]| {
        Timestamp::from_microsecond(i64::from_le_bytes(b))
          .map_err(|_| Error::CorruptSpill("timestamp"))
      })?;
      Ok(ColumnVec::Timestamp(FixedBuf::from_parts(
        ty, vals, null_words,
      )))
    }
    COL_INTERVAL => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let vals = decode_fixed_vec(raw, offset, row_len, |b: [u8; 16]| {
        let month = i32::from_le_bytes([b[0], b[1], b[2], b[3]]);
        let day = i32::from_le_bytes([b[4], b[5], b[6], b[7]]);
        let micro = i64::from_le_bytes([b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]]);
        Ok(SqlInterval { month, day, micro })
      })?;
      Ok(ColumnVec::Interval(FixedBuf::from_parts(
        ty, vals, null_words,
      )))
    }
    COL_UUID => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let vals = decode_fixed_vec(raw, offset, row_len, |b: [u8; 16]| Ok(Uuid::from_bytes(b)))?;
      Ok(ColumnVec::Uuid(FixedBuf::from_parts(ty, vals, null_words)))
    }
    COL_I128 => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let vals = decode_fixed_vec(raw, offset, row_len, |b: [u8; 16]| {
        Ok(i128::from_le_bytes(b))
      })?;
      Ok(ColumnVec::Int128(FixedBuf::from_parts(
        ty, vals, null_words,
      )))
    }
    COL_U128 => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let vals = decode_fixed_vec(raw, offset, row_len, |b: [u8; 16]| {
        Ok(u128::from_le_bytes(b))
      })?;
      Ok(ColumnVec::Uint128(FixedBuf::from_parts(
        ty, vals, null_words,
      )))
    }
    COL_TIMETZ => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let vals = decode_fixed_vec(raw, offset, row_len, |b: [u8; 12]| {
        let micro = i64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]);
        let tz = i32::from_le_bytes([b[8], b[9], b[10], b[11]]);
        if !(0..=TIMETZ_MAX_MICRO).contains(&micro)
          || !(-TIMETZ_MAX_OFFSET_SEC..=TIMETZ_MAX_OFFSET_SEC).contains(&tz)
        {
          return Err(Error::CorruptSpill("timetz out of range"));
        }
        Ok((micro, tz))
      })?;
      Ok(ColumnVec::TimeTz(FixedBuf::from_parts(
        ty, vals, null_words,
      )))
    }
    COL_DEC64 => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let scale = i16::from_le_bytes(
        take_slice(raw, offset, 2)?
          .try_into()
          .map_err(|_| Error::CorruptSpill("decimal scale"))?,
      );
      if !(0..=MAX_SMALL_SCALE).contains(&scale) {
        return Err(Error::CorruptSpill("decimal scale out of range"));
      }
      let vals = decode_fixed_vec(raw, offset, row_len, |b: [u8; 8]| Ok(i64::from_le_bytes(b)))?;
      Ok(ColumnVec::from_dec64_parts(ty, vals, scale, null_words))
    }
    COL_DEC128 => {
      let null_words = pack_null_words(raw, offset, row_len)?;
      let scale = i16::from_le_bytes(
        take_slice(raw, offset, 2)?
          .try_into()
          .map_err(|_| Error::CorruptSpill("decimal scale"))?,
      );
      if !(0..=MAX_SMALL_SCALE).contains(&scale) {
        return Err(Error::CorruptSpill("decimal scale out of range"));
      }
      let vals = decode_fixed_vec(raw, offset, row_len, |b: [u8; 16]| {
        Ok(i128::from_le_bytes(b))
      })?;
      Ok(ColumnVec::from_dec128_parts(ty, vals, scale, null_words))
    }
    COL_TEXT | COL_BYTEA | COL_JSONB => decode_byte_lane(ty, tag, raw, offset, row_len),
    _ => Err(Error::CorruptSpill("unknown column batch tag")),
  }
}

const fn tag_matches_type(tag: u8, ty: SqlType) -> bool {
  matches!(
    (tag, ty),
    (COL_BOOL, SqlType::Bool)
      | (COL_I8, SqlType::Int1)
      | (COL_U8, SqlType::Uint1)
      | (COL_I16, SqlType::Int2)
      | (COL_U16, SqlType::Uint2)
      | (COL_I32, SqlType::Int4)
      | (COL_U32, SqlType::Uint4)
      | (COL_I64, SqlType::Int8)
      | (COL_U64, SqlType::Uint8)
      | (COL_F32, SqlType::Float4)
      | (COL_F64, SqlType::Float8)
      | (COL_DATE, SqlType::Date)
      | (COL_TIME, SqlType::Time)
      | (COL_OID, SqlType::Oid)
      | (COL_TIMESTAMP, SqlType::Timestamp | SqlType::TimestampTz)
      | (COL_INTERVAL, SqlType::Interval)
      | (COL_UUID, SqlType::Uuid)
      | (COL_I128, SqlType::Int128)
      | (COL_U128, SqlType::Uint128)
      | (COL_TIMETZ, SqlType::TimeTz)
      | (COL_DEC64 | COL_DEC128, SqlType::Numeric | SqlType::Money)
      | (
        COL_TEXT,
        SqlType::Text
          | SqlType::Char
          | SqlType::Name
          | SqlType::Varchar
          | SqlType::Bpchar
          | SqlType::Clob
          | SqlType::Citext
          | SqlType::Hstore
          | SqlType::Cstring
          | SqlType::Unknown
      )
      | (
        COL_BYTEA,
        SqlType::Bytea | SqlType::Raw | SqlType::Blob | SqlType::Hash16 | SqlType::Hash32,
      )
      | (COL_JSONB, SqlType::Jsonb)
  )
}

fn read_u32(raw: &[u8], offset: usize) -> Result<u32> {
  let end = offset
    .checked_add(4)
    .ok_or(Error::CorruptSpill("fixed field offset overflow"))?;
  raw
    .get(offset..end)
    .and_then(|slice| <[u8; 4]>::try_from(slice).ok())
    .map(u32::from_le_bytes)
    .ok_or(Error::CorruptSpill("fixed field"))
}

fn take_u8(raw: &[u8], offset: &mut usize) -> Result<u8> {
  let byte = raw
    .get(*offset)
    .copied()
    .ok_or(Error::CorruptSpill("truncated column batch"))?;
  *offset = offset
    .checked_add(1)
    .ok_or(Error::CorruptSpill("column offset overflow"))?;
  Ok(byte)
}

fn take_u32(raw: &[u8], offset: &mut usize) -> Result<u32> {
  let val = read_u32(raw, *offset)?;
  *offset = offset
    .checked_add(4)
    .ok_or(Error::CorruptSpill("column offset overflow"))?;
  Ok(val)
}

fn take_slice<'a>(raw: &'a [u8], offset: &mut usize, len: usize) -> Result<&'a [u8]> {
  let end = offset
    .checked_add(len)
    .ok_or(Error::CorruptSpill("column slice offset overflow"))?;
  let slice = raw
    .get(*offset..end)
    .ok_or(Error::CorruptSpill("truncated column slice"))?;
  *offset = end;
  Ok(slice)
}
