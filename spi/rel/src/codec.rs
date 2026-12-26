//! Canonical `SROW` row binary codec implementing [`anydb_spi_type::RowCodec`].

use core::{mem::take, str::from_utf8};

use anydb_spi_type::{
  ArrayRef, ColId, ColSchema, CompactI128, CompactU128, Datum, DecodedRow, InetAddr, OwnedDatum,
  RowCodec, RowRef, RowScratch, SqlInterval, SqlType, TypeErr, TypeResult, UuidBytes,
};

use crate::error::{RelErr, RelResult};

/// Magic header tagging canonical SPI relational rows.
pub const SPI_ROW_MAGIC: [u8; 4] = *b"SROW";

const TAG_NULL: u8 = 0;
const TAG_BOOL: u8 = 1;
const TAG_INT1: u8 = 2;
const TAG_UINT1: u8 = 3;
const TAG_INT2: u8 = 4;
const TAG_UINT2: u8 = 5;
const TAG_INT4: u8 = 6;
const TAG_UINT4: u8 = 7;
const TAG_INT8: u8 = 8;
const TAG_UINT8: u8 = 9;
const TAG_INT128: u8 = 10;
const TAG_UINT128: u8 = 11;
const TAG_FLOAT4: u8 = 12;
const TAG_FLOAT8: u8 = 13;
const TAG_TEXT: u8 = 14;
const TAG_BYTEA: u8 = 15;
const TAG_UUID: u8 = 16;
const TAG_TIMESTAMP: u8 = 17;
const TAG_DATE: u8 = 18;
const TAG_TIME: u8 = 19;
const TAG_TIMETZ: u8 = 20;
const TAG_INTERVAL: u8 = 21;
const TAG_VECTOR: u8 = 22;
const TAG_OID: u8 = 23;
const TAG_JSONB: u8 = 24;
const TAG_INET: u8 = 25;
const TAG_NUMERIC: u8 = 26;
const TAG_ARRAY: u8 = 27;

/// Zero-state canonical implementation of [`RowCodec`] for SPI relational rows.
#[derive(Debug, Clone, Copy, Default)]
pub struct SpiRowCodec;

impl RowCodec for SpiRowCodec {
  fn encode_row(
    &self,
    _schema: &[ColSchema],
    row: &RowRef<'_>,
    out: &mut Vec<u8>,
  ) -> TypeResult<()> {
    let count = u32::try_from(row.len()).map_err(|_| TypeErr::Overflow)?;
    out.reserve(8 + row.len() * 12);
    out.extend_from_slice(&SPI_ROW_MAGIC);
    out.extend_from_slice(&count.to_be_bytes());
    for (col_id, datum) in row.iter() {
      out.extend_from_slice(&col_id.get().to_be_bytes());
      write_datum(out, datum)?;
    }
    Ok(())
  }

  fn decode_row<'a>(
    &self,
    _schema: &[ColSchema],
    bytes: &'a [u8],
    col_li: &[ColId],
    scratch: &'a mut RowScratch,
  ) -> TypeResult<DecodedRow<'a>> {
    scratch.clear();
    if bytes.len() < 8 || bytes.get(..4) != Some(&SPI_ROW_MAGIC) {
      return Err(TypeErr::InvalidValue("invalid SROW magic header"));
    }
    let mut pos = 4usize;
    let count = read_u32_at(bytes, &mut pos)? as usize;
    let want_all = col_li.is_empty();
    for _ in 0..count {
      let col_id = ColId::new(read_u32_at(bytes, &mut pos)?);
      let keep = want_all || col_li.contains(&col_id);
      decode_cell_at(bytes, &mut pos, col_id, keep, scratch)?;
    }
    if pos != bytes.len() {
      return Err(TypeErr::InvalidValue("trailing bytes in SROW payload"));
    }
    Ok(scratch.view(bytes))
  }
}

/// Encodes `(ColId, OwnedDatum)` pairs into a canonical `SROW` buffer.
pub fn encode_spi_row(col_li: &[(ColId, OwnedDatum)]) -> RelResult<Vec<u8>> {
  let count = u32::try_from(col_li.len())
    .map_err(|_| RelErr::TypeMismatch(Box::from("row column count overflow")))?;
  let mut out = Vec::with_capacity(8 + col_li.len() * 16);
  out.extend_from_slice(&SPI_ROW_MAGIC);
  out.extend_from_slice(&count.to_be_bytes());
  for (col_id, val) in col_li {
    out.extend_from_slice(&col_id.get().to_be_bytes());
    write_datum(&mut out, val.as_datum())?;
  }
  Ok(out)
}

/// Decodes a canonical `SROW` buffer into owned `(ColId, OwnedDatum)` pairs.
pub fn decode_spi_row(raw: &[u8]) -> RelResult<Vec<(ColId, OwnedDatum)>> {
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row(&[], raw, &[], &mut scratch)
    .map_err(|err| RelErr::TypeMismatch(err.to_string().into_boxed_str()))?;
  let mut out = Vec::with_capacity(decoded.len());
  for (col_id, datum) in decoded.iter() {
    out.push((col_id, datum.to_owned()));
  }
  Ok(out)
}

/// Decodes a `SROW` payload into `scratch` and projects only `col_li` (or all if empty).
pub fn project_spi_row(raw: &[u8], col_li: &[ColId]) -> RelResult<Vec<u8>> {
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row(&[], raw, col_li, &mut scratch)
    .map_err(|err| RelErr::TypeMismatch(err.to_string().into_boxed_str()))?;
  let count = u32::try_from(decoded.len())
    .map_err(|_| RelErr::TypeMismatch(Box::from("projected column count overflow")))?;
  let mut out = Vec::with_capacity(8 + decoded.len() * 12);
  out.extend_from_slice(&SPI_ROW_MAGIC);
  out.extend_from_slice(&count.to_be_bytes());
  for (col_id, datum) in decoded.iter() {
    out.extend_from_slice(&col_id.get().to_be_bytes());
    write_datum(&mut out, datum)?;
  }
  Ok(out)
}

/// Encodes a `u64` slice into the flat `SqlType::Uint8Array` payload format.
pub fn encode_u64_array(val_li: &[u64]) -> Vec<u8> {
  let mut out = Vec::with_capacity(4 + val_li.len() * 8);
  out.extend_from_slice(&(val_li.len() as u32).to_be_bytes());
  for &val in val_li {
    out.extend_from_slice(&val.to_be_bytes());
  }
  out
}

/// Decodes a flat `SqlType::Uint8Array` payload back into `Vec<u64>`.
pub fn decode_u64_array(raw: &[u8]) -> RelResult<Vec<u64>> {
  let mut pos = 0usize;
  let count = read_u32_at(raw, &mut pos)
    .map_err(|err| RelErr::TypeMismatch(err.to_string().into_boxed_str()))? as usize;
  let expected = count
    .checked_mul(8)
    .and_then(|n| n.checked_add(4))
    .ok_or_else(|| RelErr::TypeMismatch(Box::from("u64 array length overflow")))?;
  if raw.len() != expected {
    return Err(RelErr::TypeMismatch(Box::from("truncated u64 array")));
  }
  let body = raw
    .get(4..)
    .ok_or_else(|| RelErr::TypeMismatch(Box::from("truncated u64 array")))?;
  let (chunk_li, rem) = body.as_chunks::<8>();
  if !rem.is_empty() {
    return Err(RelErr::TypeMismatch(Box::from("invalid u64 array element")));
  }
  let mut out = Vec::with_capacity(count);
  for chunk in chunk_li {
    out.push(u64::from_be_bytes(*chunk));
  }
  Ok(out)
}

/// Decodes one canonical `SROW` payload into caller-reused `scratch` and maps the
/// zero-copy row through `f`.
///
/// Unlike [`decode_spi_row`] nothing is owned per row: scan loops keep one
/// [`RowScratch`] alive across batches and read columns through [`get_u64`] and
/// its siblings. A malformed payload fails before `f` runs.
pub fn decode_row_ref_with<'a, T>(
  raw: &'a [u8],
  scratch: &'a mut RowScratch,
  f: impl FnOnce(&DecodedRow<'a>) -> RelResult<T>,
) -> RelResult<T> {
  let decoded = SpiRowCodec
    .decode_row(&[], raw, &[], scratch)
    .map_err(|err| RelErr::TypeMismatch(err.to_string().into_boxed_str()))?;
  f(&decoded)
}

/// Builds the error for a required column that is absent from the row or SQL `NULL`.
#[inline]
fn absent_col(col: ColId) -> RelErr {
  RelErr::Type(Box::new(TypeErr::ColumnNotFound(col.get())))
}

/// Builds the error for a column whose datum is not the expected SQL type.
fn wrong_col(col: ColId, expect: &'static str, datum: Datum<'_>) -> RelErr {
  let actual = datum.sql_type().map_or("null", SqlType::name);
  RelErr::TypeMismatch(
    format!("column {} holds {actual}, expected {expect}", col.get()).into_boxed_str(),
  )
}

/// Reads a required `u8` column.
///
/// An absent or `NULL` column fails with [`TypeErr::ColumnNotFound`] so callers
/// can tell schema drift from a wrong datum, which fails with [`RelErr::TypeMismatch`].
#[inline]
pub fn get_u8(row: &DecodedRow<'_>, col: ColId) -> RelResult<u8> {
  match row.get(col) {
    Some(Datum::Uint1(v)) => Ok(v),
    Some(Datum::Null) | None => Err(absent_col(col)),
    Some(other) => Err(wrong_col(col, "u8", other)),
  }
}

/// Reads a required `u16` column under the same error contract as [`get_u8`].
#[inline]
pub fn get_u16(row: &DecodedRow<'_>, col: ColId) -> RelResult<u16> {
  match row.get(col) {
    Some(Datum::Uint2(v)) => Ok(v),
    Some(Datum::Null) | None => Err(absent_col(col)),
    Some(other) => Err(wrong_col(col, "u16", other)),
  }
}

/// Reads a required `u32` column under the same error contract as [`get_u8`].
#[inline]
pub fn get_u32(row: &DecodedRow<'_>, col: ColId) -> RelResult<u32> {
  match row.get(col) {
    Some(Datum::Uint4(v)) => Ok(v),
    Some(Datum::Null) | None => Err(absent_col(col)),
    Some(other) => Err(wrong_col(col, "u32", other)),
  }
}

/// Reads a required `u64` column under the same error contract as [`get_u8`].
#[inline]
pub fn get_u64(row: &DecodedRow<'_>, col: ColId) -> RelResult<u64> {
  match row.get(col) {
    Some(Datum::Uint8(v)) => Ok(v),
    Some(Datum::Null) | None => Err(absent_col(col)),
    Some(other) => Err(wrong_col(col, "u64", other)),
  }
}

/// Reads a required `bool` column under the same error contract as [`get_u8`].
#[inline]
pub fn get_bool(row: &DecodedRow<'_>, col: ColId) -> RelResult<bool> {
  match row.get(col) {
    Some(Datum::Bool(v)) => Ok(v),
    Some(Datum::Null) | None => Err(absent_col(col)),
    Some(other) => Err(wrong_col(col, "bool", other)),
  }
}

/// Reads a required `text` column, borrowing the UTF-8 bytes of the source row.
#[inline]
pub fn get_str<'a>(row: &DecodedRow<'a>, col: ColId) -> RelResult<&'a str> {
  match row.get(col) {
    Some(Datum::Text(v)) => Ok(v),
    Some(Datum::Null) | None => Err(absent_col(col)),
    Some(other) => Err(wrong_col(col, "text", other)),
  }
}

/// Reads a required `bytea` column, borrowing the bytes of the source row.
#[inline]
pub fn get_bytes<'a>(row: &DecodedRow<'a>, col: ColId) -> RelResult<&'a [u8]> {
  match row.get(col) {
    Some(Datum::Bytea(v)) => Ok(v),
    Some(Datum::Null) | None => Err(absent_col(col)),
    Some(other) => Err(wrong_col(col, "bytea", other)),
  }
}

/// Reads a nullable `bytea` column; an absent column counts as `NULL`.
#[inline]
pub fn get_opt_bytes<'a>(row: &DecodedRow<'a>, col: ColId) -> RelResult<Option<&'a [u8]>> {
  match row.get(col) {
    None | Some(Datum::Null) => Ok(None),
    Some(Datum::Bytea(v)) => Ok(Some(v)),
    Some(other) => Err(wrong_col(col, "bytea", other)),
  }
}

/// Appends one tagged [`Datum`] into `out`.
pub(crate) fn write_datum(out: &mut Vec<u8>, datum: Datum<'_>) -> TypeResult<()> {
  match datum {
    Datum::Null => out.push(TAG_NULL),
    Datum::Bool(v) => {
      out.push(TAG_BOOL);
      out.push(u8::from(v));
    }
    Datum::Int1(v) => {
      out.push(TAG_INT1);
      out.push(v as u8);
    }
    Datum::Uint1(v) => {
      out.push(TAG_UINT1);
      out.push(v);
    }
    Datum::Int2(v) => {
      out.push(TAG_INT2);
      out.extend_from_slice(&v.to_be_bytes());
    }
    Datum::Uint2(v) => {
      out.push(TAG_UINT2);
      out.extend_from_slice(&v.to_be_bytes());
    }
    Datum::Int4(v) => {
      out.push(TAG_INT4);
      out.extend_from_slice(&v.to_be_bytes());
    }
    Datum::Uint4(v) => {
      out.push(TAG_UINT4);
      out.extend_from_slice(&v.to_be_bytes());
    }
    Datum::Int8(v) => {
      out.push(TAG_INT8);
      out.extend_from_slice(&v.to_be_bytes());
    }
    Datum::Uint8(v) => {
      out.push(TAG_UINT8);
      out.extend_from_slice(&v.to_be_bytes());
    }
    Datum::Int128(v) => {
      out.push(TAG_INT128);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Uint128(v) => {
      out.push(TAG_UINT128);
      out.extend_from_slice(&v.to_le_bytes());
    }
    Datum::Float4(v) => {
      out.push(TAG_FLOAT4);
      out.extend_from_slice(&v.to_bits().to_be_bytes());
    }
    Datum::Float8(v) => {
      out.push(TAG_FLOAT8);
      out.extend_from_slice(&v.to_bits().to_be_bytes());
    }
    Datum::Text(v) => write_tagged_bytes(out, TAG_TEXT, v.as_bytes())?,
    Datum::Bytea(v) => write_tagged_bytes(out, TAG_BYTEA, v)?,
    Datum::Uuid(v) => {
      out.push(TAG_UUID);
      out.extend_from_slice(v.as_bytes());
    }
    Datum::Timestamp(v) => {
      out.push(TAG_TIMESTAMP);
      out.extend_from_slice(&v.to_be_bytes());
    }
    Datum::Date(v) => {
      out.push(TAG_DATE);
      out.extend_from_slice(&v.to_be_bytes());
    }
    Datum::Time(v) => {
      out.push(TAG_TIME);
      out.extend_from_slice(&v.to_be_bytes());
    }
    Datum::TimeTz(v, off) => {
      out.push(TAG_TIMETZ);
      out.extend_from_slice(&v.to_be_bytes());
      out.extend_from_slice(&off.to_be_bytes());
    }
    Datum::Interval(v) => {
      out.push(TAG_INTERVAL);
      out.extend_from_slice(&v.month.to_be_bytes());
      out.extend_from_slice(&v.day.to_be_bytes());
      out.extend_from_slice(&v.micro.to_be_bytes());
    }
    Datum::Vector(v) => {
      let len = u32::try_from(v.len()).map_err(|_| TypeErr::Overflow)?;
      out.push(TAG_VECTOR);
      out.extend_from_slice(&len.to_be_bytes());
      out.reserve(v.len() * 4);
      for &elem in v {
        out.extend_from_slice(&elem.to_le_bytes());
      }
    }
    Datum::Oid(v) => {
      out.push(TAG_OID);
      out.extend_from_slice(&v.to_be_bytes());
    }
    Datum::Jsonb(v) => write_tagged_bytes(out, TAG_JSONB, v.as_bytes())?,
    Datum::Inet(v) => {
      out.push(TAG_INET);
      match v {
        InetAddr::V4 { addr, prefix } => {
          out.push(4);
          out.push(prefix);
          out.extend_from_slice(&addr);
        }
        InetAddr::V6 { addr, prefix } => {
          out.push(6);
          out.push(prefix);
          out.extend_from_slice(&addr);
        }
      }
    }
    Datum::Numeric(v) => write_tagged_bytes(out, TAG_NUMERIC, v.as_bytes())?,
    Datum::Array(v) => write_tagged_bytes(out, TAG_ARRAY, v.as_bytes())?,
  }
  Ok(())
}

#[inline]
fn write_tagged_bytes(out: &mut Vec<u8>, tag: u8, raw: &[u8]) -> TypeResult<()> {
  let len = u32::try_from(raw.len()).map_err(|_| TypeErr::Overflow)?;
  out.push(tag);
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(raw);
  Ok(())
}

#[inline]
fn read_slice<'a>(bytes: &'a [u8], pos: &mut usize, len: usize) -> TypeResult<&'a [u8]> {
  let end = pos.checked_add(len).ok_or(TypeErr::Overflow)?;
  let slice = bytes.get(*pos..end).ok_or(TypeErr::Truncated)?;
  *pos = end;
  Ok(slice)
}

#[inline]
fn read_u8_at(bytes: &[u8], pos: &mut usize) -> TypeResult<u8> {
  let s = read_slice(bytes, pos, 1)?;
  Ok(s[0])
}

#[inline]
fn read_u16_at(bytes: &[u8], pos: &mut usize) -> TypeResult<u16> {
  let s = read_slice(bytes, pos, 2)?;
  Ok(u16::from_be_bytes([s[0], s[1]]))
}

#[inline]
fn read_u32_at(bytes: &[u8], pos: &mut usize) -> TypeResult<u32> {
  let s = read_slice(bytes, pos, 4)?;
  Ok(u32::from_be_bytes([s[0], s[1], s[2], s[3]]))
}

#[inline]
fn read_u64_at(bytes: &[u8], pos: &mut usize) -> TypeResult<u64> {
  let s = read_slice(bytes, pos, 8)?;
  Ok(u64::from_be_bytes([
    s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
  ]))
}

fn decode_cell_at(
  bytes: &[u8],
  pos: &mut usize,
  col_id: ColId,
  keep: bool,
  scratch: &mut RowScratch,
) -> TypeResult<()> {
  let tag = read_u8_at(bytes, pos)?;
  match tag {
    TAG_NULL => {
      if keep {
        scratch.push_scalar(col_id, Datum::Null)?;
      }
    }
    TAG_BOOL => {
      let v = read_u8_at(bytes, pos)? != 0;
      if keep {
        scratch.push_scalar(col_id, Datum::Bool(v))?;
      }
    }
    TAG_INT1 => {
      let v = read_u8_at(bytes, pos)? as i8;
      if keep {
        scratch.push_scalar(col_id, Datum::Int1(v))?;
      }
    }
    TAG_UINT1 => {
      let v = read_u8_at(bytes, pos)?;
      if keep {
        scratch.push_scalar(col_id, Datum::Uint1(v))?;
      }
    }
    TAG_INT2 => {
      let v = read_u16_at(bytes, pos)? as i16;
      if keep {
        scratch.push_scalar(col_id, Datum::Int2(v))?;
      }
    }
    TAG_UINT2 => {
      let v = read_u16_at(bytes, pos)?;
      if keep {
        scratch.push_scalar(col_id, Datum::Uint2(v))?;
      }
    }
    TAG_INT4 => {
      let v = read_u32_at(bytes, pos)? as i32;
      if keep {
        scratch.push_scalar(col_id, Datum::Int4(v))?;
      }
    }
    TAG_UINT4 => {
      let v = read_u32_at(bytes, pos)?;
      if keep {
        scratch.push_scalar(col_id, Datum::Uint4(v))?;
      }
    }
    TAG_INT8 => {
      let v = read_u64_at(bytes, pos)? as i64;
      if keep {
        scratch.push_scalar(col_id, Datum::Int8(v))?;
      }
    }
    TAG_UINT8 => {
      let v = read_u64_at(bytes, pos)?;
      if keep {
        scratch.push_scalar(col_id, Datum::Uint8(v))?;
      }
    }
    TAG_INT128 => {
      let s = read_slice(bytes, pos, 16)?;
      let arr: [u8; 16] = s.try_into().map_err(|_| TypeErr::Truncated)?;
      if keep {
        scratch.push_scalar(col_id, Datum::Int128(CompactI128::from_le_bytes(arr)))?;
      }
    }
    TAG_UINT128 => {
      let s = read_slice(bytes, pos, 16)?;
      let arr: [u8; 16] = s.try_into().map_err(|_| TypeErr::Truncated)?;
      if keep {
        scratch.push_scalar(col_id, Datum::Uint128(CompactU128::from_le_bytes(arr)))?;
      }
    }
    TAG_FLOAT4 => {
      let v = f32::from_bits(read_u32_at(bytes, pos)?);
      if keep {
        scratch.push_scalar(col_id, Datum::Float4(v))?;
      }
    }
    TAG_FLOAT8 => {
      let v = f64::from_bits(read_u64_at(bytes, pos)?);
      if keep {
        scratch.push_scalar(col_id, Datum::Float8(v))?;
      }
    }
    TAG_TEXT => {
      let len = read_u32_at(bytes, pos)?;
      let off = u32::try_from(*pos).map_err(|_| TypeErr::Overflow)?;
      let raw = read_slice(bytes, pos, len as usize)?;
      if keep {
        scratch.push_text_span(col_id, off, len, bytes)?;
      } else {
        from_utf8(raw).map_err(|_| TypeErr::InvalidUtf8)?;
      }
    }
    TAG_BYTEA => {
      let len = read_u32_at(bytes, pos)?;
      let off = u32::try_from(*pos).map_err(|_| TypeErr::Overflow)?;
      read_slice(bytes, pos, len as usize)?;
      if keep {
        scratch.push_bytea_span(col_id, off, len, bytes)?;
      }
    }
    TAG_UUID => {
      let s = read_slice(bytes, pos, 16)?;
      let arr: [u8; 16] = s.try_into().map_err(|_| TypeErr::Truncated)?;
      if keep {
        scratch.push_scalar(col_id, Datum::Uuid(UuidBytes::new(arr)))?;
      }
    }
    TAG_TIMESTAMP => {
      let v = read_u64_at(bytes, pos)? as i64;
      if keep {
        scratch.push_scalar(col_id, Datum::Timestamp(v))?;
      }
    }
    TAG_DATE => {
      let v = read_u32_at(bytes, pos)? as i32;
      if keep {
        scratch.push_scalar(col_id, Datum::Date(v))?;
      }
    }
    TAG_TIME => {
      let v = read_u64_at(bytes, pos)? as i64;
      if keep {
        scratch.push_scalar(col_id, Datum::Time(v))?;
      }
    }
    TAG_TIMETZ => {
      let v = read_u64_at(bytes, pos)? as i64;
      let off = read_u32_at(bytes, pos)? as i32;
      if keep {
        scratch.push_scalar(col_id, Datum::TimeTz(v, off))?;
      }
    }
    TAG_INTERVAL => {
      let month = read_u32_at(bytes, pos)? as i32;
      let day = read_u32_at(bytes, pos)? as i32;
      let micro = read_u64_at(bytes, pos)? as i64;
      if keep {
        scratch.push_scalar(col_id, Datum::Interval(SqlInterval { month, day, micro }))?;
      }
    }
    TAG_VECTOR => {
      let count = read_u32_at(bytes, pos)? as usize;
      let byte_len = count.checked_mul(4).ok_or(TypeErr::Overflow)?;
      let raw = read_slice(bytes, pos, byte_len)?;
      if keep {
        scratch.push_vector_le_bytes(col_id, raw)?;
      }
    }
    TAG_OID => {
      let v = read_u32_at(bytes, pos)?;
      if keep {
        scratch.push_scalar(col_id, Datum::Oid(v))?;
      }
    }
    TAG_JSONB => {
      let len = read_u32_at(bytes, pos)?;
      let off = u32::try_from(*pos).map_err(|_| TypeErr::Overflow)?;
      read_slice(bytes, pos, len as usize)?;
      if keep {
        scratch.push_jsonb_span(col_id, off, len, bytes)?;
      }
    }
    TAG_INET => {
      let family = read_u8_at(bytes, pos)?;
      let prefix = read_u8_at(bytes, pos)?;
      let inet = match family {
        4 => {
          let s = read_slice(bytes, pos, 4)?;
          let addr: [u8; 4] = s.try_into().map_err(|_| TypeErr::Truncated)?;
          InetAddr::v4(addr, prefix)?
        }
        6 => {
          let s = read_slice(bytes, pos, 16)?;
          let addr: [u8; 16] = s.try_into().map_err(|_| TypeErr::Truncated)?;
          InetAddr::v6(addr, prefix)?
        }
        _ => return Err(TypeErr::InvalidValue("unknown inet family tag")),
      };
      if keep {
        scratch.push_scalar(col_id, Datum::Inet(inet))?;
      }
    }
    TAG_NUMERIC => {
      let len = read_u32_at(bytes, pos)?;
      let off = u32::try_from(*pos).map_err(|_| TypeErr::Overflow)?;
      read_slice(bytes, pos, len as usize)?;
      if keep {
        scratch.push_numeric_span(col_id, off, len, bytes)?;
      }
    }
    TAG_ARRAY => {
      let len = read_u32_at(bytes, pos)?;
      let off = u32::try_from(*pos).map_err(|_| TypeErr::Overflow)?;
      read_slice(bytes, pos, len as usize)?;
      if keep {
        scratch.push_array_span(col_id, off, len, bytes)?;
      }
    }
    _ => return Err(TypeErr::InvalidValue("unknown SROW datum tag")),
  }
  Ok(())
}

/// Wraps borrowed array bytes into [`ArrayRef`].
#[inline]
pub const fn array_ref_from_bytes(raw: &[u8]) -> ArrayRef<'_> {
  ArrayRef::new(raw)
}

/// Extracts ordered key values for `key_col_li` from a decoded row.
pub fn extract_key_li(row: &[(ColId, OwnedDatum)], key_col_li: &[ColId]) -> Vec<OwnedDatum> {
  let mut out = Vec::with_capacity(key_col_li.len());
  for cid in key_col_li {
    let found = row
      .iter()
      .find(|(id, _)| id == cid)
      .map(|(_, v)| v.clone())
      .unwrap_or(OwnedDatum::Null);
    out.push(found);
  }
  out
}

/// Returns whether any datum in `col_li` is SQL `NULL`.
#[inline]
pub fn has_null_owned(col_li: &[OwnedDatum]) -> bool {
  col_li.iter().any(|d| matches!(d, OwnedDatum::Null))
}

/// Returns whether any borrowed datum in `col_li` is SQL `NULL`.
#[inline]
pub fn has_null_datum(col_li: &[Datum<'_>]) -> bool {
  col_li.iter().any(|d| d.is_null())
}

/// Lowercase alphanumeric tokenizer returning sorted deduplicated tokens.
pub fn tokenize_text(text: &str) -> Vec<String> {
  let mut out = Vec::new();
  let mut cur = String::new();
  for ch in text.chars() {
    if ch.is_alphanumeric() {
      for low in ch.to_lowercase() {
        cur.push(low);
      }
    } else if !cur.is_empty() {
      out.push(take(&mut cur));
    }
  }
  if !cur.is_empty() {
    out.push(cur);
  }
  out.sort();
  out.dedup();
  out
}
