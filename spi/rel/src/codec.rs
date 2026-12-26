//! Unified compact O(1) row binary codec implementing [`anydb_spi_type::RowCodec`].
//!
//! Layout (`SF15`):
//! - Schema-driven dense mode (`!schema.is_empty()`):
//!   `2B header | opt NULL bitmap | fixed section | var offset table (u16/u32 LE) | var data`
//! - Self-contained mode (`schema.is_empty()`, `RowBuilder` / `encode_spi_row`):
//!   `2B header | opt NULL bitmap | opt col_id_li | non-null type tags | offset table (u16/u32 LE) | payload`

use core::mem::take;

use anydb_spi_type::{
  ArrayRef, ColId, ColSchema, Datum, DecodedRow, OwnedDatum, RowCodec, RowRef, RowScratch, SqlType,
  TypeErr, TypeResult,
};

use crate::{
  codec_wire::{
    EXT_COL_CNT_SENTINEL, FLAG_BIG_IDS, FLAG_BIG_OFF, FLAG_DENSE_IDS, FLAG_HAS_NULL, FLAG_MASK,
    FLAG_SCHEMA_DENSE, ROW_VERSION, ROW_VERSION_MASK, TAG_NULL, base_header_len,
    check_schema_dense_meta, fixed_byte_width, id_at_le, offset_at_le, push_decoded_span,
    tag_for_sql_type, write_compact_datum, write_header, write_offset_le,
  },
  error::{RelErr, RelResult},
};

/// Zero-state canonical implementation of [`RowCodec`] for SPI relational rows.
#[derive(Debug, Clone, Copy, Default)]
pub struct SpiRowCodec;

impl RowCodec for SpiRowCodec {
  fn encode_row(
    &self,
    schema: &[ColSchema],
    row: &RowRef<'_>,
    out: &mut Vec<u8>,
  ) -> TypeResult<()> {
    if schema.is_empty() {
      return encode_self_contained_iter(row.len(), row.iter(), out);
    }
    encode_schema_dense(schema, row, out)
  }

  fn decode_row<'a>(
    &self,
    schema: &[ColSchema],
    bytes: &'a [u8],
    col_li: &[ColId],
    scratch: &'a mut RowScratch,
  ) -> TypeResult<DecodedRow<'a>> {
    scratch.clear();
    if bytes.len() < 2 {
      return Err(TypeErr::Truncated);
    }
    let ver_flags = bytes[0];
    if (ver_flags & ROW_VERSION_MASK) != ROW_VERSION {
      return Err(TypeErr::InvalidValue("invalid compact row version header"));
    }
    let flags = ver_flags & !ROW_VERSION_MASK;
    if (flags & !FLAG_MASK) != 0 {
      return Err(TypeErr::InvalidValue("unknown compact row header flags"));
    }
    if (flags & FLAG_SCHEMA_DENSE) != 0 {
      if schema.is_empty() {
        return Err(TypeErr::InvalidValue(
          "schema-driven compact row requires non-empty schema",
        ));
      }
      return decode_schema_dense(schema, flags, bytes, col_li, scratch);
    }
    decode_self_contained(flags, bytes, col_li, scratch)
  }
}

#[inline]
fn read_col_cnt(bytes: &[u8]) -> TypeResult<(usize, usize)> {
  if bytes.len() < 2 {
    return Err(TypeErr::Truncated);
  }
  if bytes[1] < EXT_COL_CNT_SENTINEL {
    Ok((usize::from(bytes[1]), 2))
  } else {
    let raw = bytes.get(2..4).ok_or(TypeErr::Truncated)?;
    Ok((usize::from(u16::from_le_bytes([raw[0], raw[1]])), 4))
  }
}

fn encode_schema_dense(
  schema: &[ColSchema],
  row: &RowRef<'_>,
  out: &mut Vec<u8>,
) -> TypeResult<()> {
  let col_cnt = schema.len();
  if col_cnt > u16::MAX as usize {
    return Err(TypeErr::Overflow);
  }
  let has_null = schema
    .iter()
    .any(|col| matches!(row.get(col.col_id), None | Some(Datum::Null)));
  let bitmap_len = if has_null { col_cnt.div_ceil(8) } else { 0 };
  let base_len = base_header_len(col_cnt);

  let mut fixed_len = 0_usize;
  let mut var_cnt = 0_usize;
  for col in schema {
    if let Some(w) = fixed_byte_width(col.ty) {
      fixed_len = fixed_len.checked_add(w).ok_or(TypeErr::Overflow)?;
    } else {
      var_cnt += 1;
    }
  }

  let start = out.len();
  let front_len = base_len + bitmap_len;
  out.resize(start + front_len + fixed_len, 0);

  let mut var_end_li = Vec::with_capacity(var_cnt);
  let mut var_buf = Vec::new();
  let mut cur_fixed = start + front_len;

  for (slot, col) in schema.iter().enumerate() {
    let val = row.get(col.col_id).unwrap_or(Datum::Null);
    if matches!(val, Datum::Null) {
      if has_null {
        out[start + base_len + (slot >> 3)] |= 1_u8 << (slot & 7);
      }
      if let Some(w) = fixed_byte_width(col.ty) {
        cur_fixed += w;
      } else {
        var_end_li.push(var_buf.len());
      }
      continue;
    }

    if let Some(w) = fixed_byte_width(col.ty) {
      let val_start = out.len();
      let _ = write_compact_datum(out, val)?;
      let written = out.len() - val_start;
      if written != w {
        out.truncate(start);
        return Err(TypeErr::InvalidValue(
          "fixed schema column payload width mismatch",
        ));
      }
      out.copy_within(val_start..val_start + w, cur_fixed);
      out.truncate(val_start);
      cur_fixed += w;
    } else {
      let _ = write_compact_datum(&mut var_buf, val)?;
      var_end_li.push(var_buf.len());
    }
  }

  let big_off = var_buf.len() > u16::MAX as usize;
  let off_w = if big_off { 4 } else { 2 };
  let off_start = out.len();
  out.resize(off_start + var_cnt * off_w, 0);
  let mut off_pos = off_start;
  for end in var_end_li {
    write_offset_le(out, &mut off_pos, big_off, end);
  }
  out.extend_from_slice(&var_buf);

  let mut flags = FLAG_SCHEMA_DENSE;
  if has_null {
    flags |= FLAG_HAS_NULL;
  }
  if big_off {
    flags |= FLAG_BIG_OFF;
  }
  let mut hdr_pos = start;
  write_header(out, &mut hdr_pos, flags, col_cnt);
  Ok(())
}

fn decode_schema_dense<'a>(
  schema: &[ColSchema],
  flags: u8,
  bytes: &'a [u8],
  col_li: &[ColId],
  scratch: &'a mut RowScratch,
) -> TypeResult<DecodedRow<'a>> {
  let (col_cnt, mut pos) = read_col_cnt(bytes)?;
  check_schema_dense_meta(schema, col_cnt)?;
  let has_null = (flags & FLAG_HAS_NULL) != 0;
  let big_off = (flags & FLAG_BIG_OFF) != 0;
  let off_w = if big_off { 4 } else { 2 };

  let bitmap = if has_null {
    let b_len = col_cnt.div_ceil(8);
    let end = pos.checked_add(b_len).ok_or(TypeErr::Overflow)?;
    let slice = bytes.get(pos..end).ok_or(TypeErr::Truncated)?;
    pos = end;
    slice
  } else {
    &[]
  };
  if !bitmap.is_empty() && !col_cnt.is_multiple_of(8) {
    let unused_mask = !((1_u8 << (col_cnt % 8)) - 1);
    if (bitmap[bitmap.len() - 1] & unused_mask) != 0 {
      return Err(TypeErr::InvalidValue("non-zero null bitmap padding"));
    }
  }

  let mut fixed_total = 0_usize;
  let mut var_cnt = 0_usize;
  for col in &schema[..col_cnt] {
    if let Some(w) = fixed_byte_width(col.ty) {
      fixed_total = fixed_total.checked_add(w).ok_or(TypeErr::Overflow)?;
    } else {
      var_cnt += 1;
    }
  }

  let fixed_base = pos;
  let off_base = fixed_base
    .checked_add(fixed_total)
    .ok_or(TypeErr::Overflow)?;
  let var_off_bytes = var_cnt.checked_mul(off_w).ok_or(TypeErr::Overflow)?;
  let var_data_base = off_base
    .checked_add(var_off_bytes)
    .ok_or(TypeErr::Overflow)?;
  let offset_raw = bytes
    .get(off_base..var_data_base)
    .ok_or(TypeErr::Truncated)?;
  let var_payload_len = if var_cnt == 0 {
    0
  } else {
    offset_at_le(offset_raw, big_off, var_cnt - 1).ok_or(TypeErr::Truncated)?
  };
  let expected_end = var_data_base
    .checked_add(var_payload_len)
    .ok_or(TypeErr::Overflow)?;
  if expected_end != bytes.len() {
    return Err(TypeErr::InvalidValue("compact dense row length mismatch"));
  }

  let want_all = col_li.is_empty();
  let mut cur_fixed = fixed_base;
  let mut cur_var = 0_usize;
  for (slot, col) in schema[..col_cnt].iter().enumerate() {
    let keep = want_all || col_li.contains(&col.col_id);
    let is_null = !bitmap.is_empty() && ((bitmap[slot >> 3] >> (slot & 7)) & 1 != 0);
    if let Some(w) = fixed_byte_width(col.ty) {
      if keep {
        if is_null {
          scratch.push_scalar(col.col_id, Datum::Null)?;
        } else {
          let tag = tag_for_sql_type(col.ty)?;
          push_decoded_span(bytes, cur_fixed, cur_fixed + w, col.col_id, tag, scratch)?;
        }
      }
      cur_fixed += w;
    } else {
      let end = offset_at_le(offset_raw, big_off, cur_var).ok_or(TypeErr::Truncated)?;
      let start = if cur_var == 0 {
        0
      } else {
        offset_at_le(offset_raw, big_off, cur_var - 1).ok_or(TypeErr::Truncated)?
      };
      if end < start || var_data_base + end > bytes.len() {
        return Err(TypeErr::Truncated);
      }
      if keep {
        if is_null {
          if start != end {
            return Err(TypeErr::InvalidValue("null variable column must be empty"));
          }
          scratch.push_scalar(col.col_id, Datum::Null)?;
        } else {
          let tag = tag_for_sql_type(col.ty)?;
          push_decoded_span(
            bytes,
            var_data_base + start,
            var_data_base + end,
            col.col_id,
            tag,
            scratch,
          )?;
        }
      }
      cur_var += 1;
    }
  }
  Ok(scratch.view(bytes))
}

/// Metadata entry staged before patching a self-contained compact row header.
#[derive(Clone, Copy)]
pub(crate) struct PendingSelfCol {
  pub(crate) col_id: u32,
  pub(crate) tag: u8,
  pub(crate) end_off: usize,
}

/// Writes a self-contained compact row header in front of `buf[payload_start..]` already holding payload bytes.
pub(crate) fn finalize_self_contained_row(
  buf: &mut Vec<u8>,
  payload_start: usize,
  cols: &[PendingSelfCol],
  has_null: bool,
  dense_ids: bool,
  max_id: u32,
) -> TypeResult<()> {
  let col_cnt = cols.len();
  if col_cnt > u16::MAX as usize {
    return Err(TypeErr::Overflow);
  }
  let payload_len = buf.len().saturating_sub(payload_start);
  let big_off = payload_len > u16::MAX as usize;
  let big_ids = !dense_ids && max_id > u32::from(u8::MAX);
  let mut flags = 0_u8;
  if has_null {
    flags |= FLAG_HAS_NULL;
  }
  if big_off {
    flags |= FLAG_BIG_OFF;
  }
  if dense_ids {
    flags |= FLAG_DENSE_IDS;
  }
  if big_ids {
    flags |= FLAG_BIG_IDS;
  }

  let base_len = base_header_len(col_cnt);
  let bitmap_len = if has_null { col_cnt.div_ceil(8) } else { 0 };
  let id_len = if dense_ids {
    0
  } else {
    col_cnt * if big_ids { 4 } else { 1 }
  };
  let non_null_cnt = cols.iter().filter(|c| c.tag != TAG_NULL).count();
  let off_w = if big_off { 4 } else { 2 };
  let head_len = base_len + bitmap_len + id_len + non_null_cnt + col_cnt * off_w;

  let total_len = payload_start + head_len + payload_len;
  buf.resize(total_len, 0);
  if payload_len > 0 {
    buf.copy_within(
      payload_start..payload_start + payload_len,
      payload_start + head_len,
    );
  }
  buf[payload_start..payload_start + head_len].fill(0);

  let mut pos = payload_start;
  write_header(buf, &mut pos, flags, col_cnt);
  if has_null {
    for (slot, col) in cols.iter().enumerate() {
      if col.tag == TAG_NULL {
        buf[pos + (slot >> 3)] |= 1_u8 << (slot & 7);
      }
    }
    pos += bitmap_len;
  }
  if !dense_ids {
    for col in cols {
      if big_ids {
        buf[pos..pos + 4].copy_from_slice(&col.col_id.to_le_bytes());
        pos += 4;
      } else {
        buf[pos] = col.col_id as u8;
        pos += 1;
      }
    }
  }
  for col in cols {
    if col.tag != TAG_NULL {
      buf[pos] = col.tag;
      pos += 1;
    }
  }
  for col in cols {
    write_offset_le(buf, &mut pos, big_off, col.end_off);
  }
  Ok(())
}

pub(crate) fn encode_self_contained_iter<'a>(
  col_cnt: usize,
  iter: impl Iterator<Item = (ColId, Datum<'a>)>,
  out: &mut Vec<u8>,
) -> TypeResult<()> {
  if col_cnt > u16::MAX as usize {
    return Err(TypeErr::Overflow);
  }
  let payload_start = out.len();
  let mut cols = Vec::with_capacity(col_cnt);
  let mut has_null = false;
  let mut dense_ids = true;
  let mut max_id = 0_u32;

  for (idx, (col_id, datum)) in iter.enumerate() {
    let raw_id = col_id.get();
    if raw_id as usize != idx + 1 {
      dense_ids = false;
    }
    max_id = max_id.max(raw_id);
    let tag = write_compact_datum(out, datum)?;
    if tag == TAG_NULL {
      has_null = true;
    }
    cols.push(PendingSelfCol {
      col_id: raw_id,
      tag,
      end_off: out.len() - payload_start,
    });
  }
  finalize_self_contained_row(out, payload_start, &cols, has_null, dense_ids, max_id)
}

fn decode_self_contained<'a>(
  flags: u8,
  bytes: &'a [u8],
  col_li: &[ColId],
  scratch: &'a mut RowScratch,
) -> TypeResult<DecodedRow<'a>> {
  let (col_cnt, mut pos) = read_col_cnt(bytes)?;
  let has_null = (flags & FLAG_HAS_NULL) != 0;
  let big_off = (flags & FLAG_BIG_OFF) != 0;
  let dense_ids = (flags & FLAG_DENSE_IDS) != 0;
  let big_ids = (flags & FLAG_BIG_IDS) != 0;
  if dense_ids && big_ids {
    return Err(TypeErr::InvalidValue(
      "dense self-contained row cannot set FLAG_BIG_IDS",
    ));
  }
  let off_w = if big_off { 4 } else { 2 };

  let bitmap = if has_null {
    let b_len = col_cnt.div_ceil(8);
    let end = pos.checked_add(b_len).ok_or(TypeErr::Overflow)?;
    let slice = bytes.get(pos..end).ok_or(TypeErr::Truncated)?;
    pos = end;
    slice
  } else {
    &[]
  };
  if !bitmap.is_empty() && !col_cnt.is_multiple_of(8) {
    let unused_mask = !((1_u8 << (col_cnt % 8)) - 1);
    if (bitmap[bitmap.len() - 1] & unused_mask) != 0 {
      return Err(TypeErr::InvalidValue("non-zero null bitmap padding"));
    }
  }

  let id_raw = if dense_ids {
    &[]
  } else {
    let id_w = if big_ids { 4 } else { 1 };
    let id_len = col_cnt.checked_mul(id_w).ok_or(TypeErr::Overflow)?;
    let end = pos.checked_add(id_len).ok_or(TypeErr::Overflow)?;
    let slice = bytes.get(pos..end).ok_or(TypeErr::Truncated)?;
    pos = end;
    slice
  };

  let null_cnt = if has_null {
    (0..col_cnt)
      .filter(|&slot| (bitmap[slot >> 3] >> (slot & 7)) & 1 != 0)
      .count()
  } else {
    0
  };
  let non_null_cnt = col_cnt - null_cnt;
  let tags_end = pos.checked_add(non_null_cnt).ok_or(TypeErr::Overflow)?;
  let tags = bytes.get(pos..tags_end).ok_or(TypeErr::Truncated)?;
  pos = tags_end;

  let off_len = col_cnt.checked_mul(off_w).ok_or(TypeErr::Overflow)?;
  let off_end = pos.checked_add(off_len).ok_or(TypeErr::Overflow)?;
  let offset_raw = bytes.get(pos..off_end).ok_or(TypeErr::Truncated)?;
  let payload_base = off_end;

  let expected_payload = if col_cnt == 0 {
    0
  } else {
    offset_at_le(offset_raw, big_off, col_cnt - 1).ok_or(TypeErr::Truncated)?
  };
  let expected_end = payload_base
    .checked_add(expected_payload)
    .ok_or(TypeErr::Overflow)?;
  if expected_end != bytes.len() {
    return Err(TypeErr::InvalidValue(
      "trailing or missing bytes in compact row",
    ));
  }

  let want_all = col_li.is_empty();
  let mut tag_idx = 0_usize;
  let mut prev_end = 0_usize;
  for slot in 0..col_cnt {
    let col_id = if dense_ids {
      ColId::new((slot + 1) as u32)
    } else {
      ColId::new(id_at_le(id_raw, big_ids, slot).ok_or(TypeErr::Truncated)?)
    };
    let end = offset_at_le(offset_raw, big_off, slot).ok_or(TypeErr::Truncated)?;
    if end < prev_end {
      return Err(TypeErr::InvalidValue("regressing column offset"));
    }
    let is_null = has_null && ((bitmap[slot >> 3] >> (slot & 7)) & 1 != 0);
    let tag = if is_null {
      if end != prev_end {
        return Err(TypeErr::InvalidValue("null column must have zero span"));
      }
      TAG_NULL
    } else {
      let t = *tags.get(tag_idx).ok_or(TypeErr::Truncated)?;
      if t == TAG_NULL {
        return Err(TypeErr::InvalidValue("non-null column carried null tag"));
      }
      tag_idx += 1;
      t
    };
    let keep = want_all || col_li.contains(&col_id);
    if keep {
      push_decoded_span(
        bytes,
        payload_base + prev_end,
        payload_base + end,
        col_id,
        tag,
        scratch,
      )?;
    }
    prev_end = end;
  }
  Ok(scratch.view(bytes))
}

/// Encodes `(ColId, OwnedDatum)` pairs into the compact O(1) SPI row buffer.
pub fn encode_spi_row(col_li: &[(ColId, OwnedDatum)]) -> RelResult<Vec<u8>> {
  let mut out = Vec::with_capacity(8 + col_li.len() * 12);
  encode_self_contained_iter(
    col_li.len(),
    col_li.iter().map(|(id, v)| (*id, v.as_datum())),
    &mut out,
  )
  .map_err(|err| RelErr::TypeMismatch(err.to_string().into_boxed_str()))?;
  Ok(out)
}

/// Decodes a compact SPI row buffer into owned `(ColId, OwnedDatum)` pairs.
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

/// Projects `col_li` (or all columns if empty) directly from raw self-contained compact row bytes.
pub fn project_spi_row(raw: &[u8], col_li: &[ColId]) -> RelResult<Vec<u8>> {
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row(&[], raw, col_li, &mut scratch)
    .map_err(|err| RelErr::TypeMismatch(err.to_string().into_boxed_str()))?;
  let mut out = Vec::with_capacity(8 + decoded.len() * 12);
  encode_self_contained_iter(decoded.len(), decoded.iter(), &mut out)
    .map_err(|err| RelErr::TypeMismatch(err.to_string().into_boxed_str()))?;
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
  let len_raw: [u8; 4] = raw
    .get(..4)
    .and_then(|s| s.try_into().ok())
    .ok_or_else(|| RelErr::TypeMismatch(Box::from("truncated u64 array")))?;
  let count = u32::from_be_bytes(len_raw) as usize;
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

/// Decodes one compact SPI row payload into caller-reused `scratch` and maps the zero-copy view.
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

#[inline]
fn absent_col(col: ColId) -> RelErr {
  RelErr::Type(Box::new(TypeErr::ColumnNotFound(col.get())))
}

fn wrong_col(col: ColId, expect: &'static str, datum: Datum<'_>) -> RelErr {
  let actual = datum.sql_type().map_or("null", SqlType::name);
  RelErr::TypeMismatch(
    format!("column {} holds {actual}, expected {expect}", col.get()).into_boxed_str(),
  )
}

/// Reads a required `u8` column.
#[inline]
pub fn get_u8(row: &DecodedRow<'_>, col: ColId) -> RelResult<u8> {
  match row.get(col) {
    Some(Datum::Uint1(v)) => Ok(v),
    Some(Datum::Null) | None => Err(absent_col(col)),
    Some(other) => Err(wrong_col(col, "u8", other)),
  }
}

/// Reads a required `u16` column.
#[inline]
pub fn get_u16(row: &DecodedRow<'_>, col: ColId) -> RelResult<u16> {
  match row.get(col) {
    Some(Datum::Uint2(v)) => Ok(v),
    Some(Datum::Null) | None => Err(absent_col(col)),
    Some(other) => Err(wrong_col(col, "u16", other)),
  }
}

/// Reads a required `u32` column.
#[inline]
pub fn get_u32(row: &DecodedRow<'_>, col: ColId) -> RelResult<u32> {
  match row.get(col) {
    Some(Datum::Uint4(v)) => Ok(v),
    Some(Datum::Null) | None => Err(absent_col(col)),
    Some(other) => Err(wrong_col(col, "u32", other)),
  }
}

/// Reads a required `u64` column.
#[inline]
pub fn get_u64(row: &DecodedRow<'_>, col: ColId) -> RelResult<u64> {
  match row.get(col) {
    Some(Datum::Uint8(v)) => Ok(v),
    Some(Datum::Null) | None => Err(absent_col(col)),
    Some(other) => Err(wrong_col(col, "u64", other)),
  }
}

/// Reads a required `bool` column.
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
