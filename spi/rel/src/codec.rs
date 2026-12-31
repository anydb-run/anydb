//! Unified compact O(1) row binary codec implementing [`anydb_spi_type::RowCodec`].
//!
//! Layout (`SF15`):
//! - Schema-driven dense mode (`!schema.is_empty()`):
//!   `2B header | opt NULL bitmap | fixed section | var offset table (u16/u32 LE) | var data | checksum trailer`
//! - Self-contained mode (`schema.is_empty()`, `RowBuilder` / `encode_spi_row`):
//!   `2B header | opt NULL bitmap | opt col_id_li | non-null type tags | offset table (u16/u32 LE) | payload | checksum trailer`
//! - Every frame carries a mandatory 13-byte AAD-bound CRC32C trailer.
//!   Header byte 0 uses the SPI-only `0xC0` version prefix, distinct from Row v2 `0xA0`.

use core::mem::take;

use anydb_spi_type::{
  ArrayRef, ColId, ColSchema, Datum, DecodedRow, OwnedDatum, RowCodec, RowKeyAad, RowRef,
  RowScratch, SqlType, TypeErr, TypeResult,
};

use crate::{
  codec_proj::{
    ColSelector, parse_row_header, project_self_contained_inner, read_col_cnt, read_null_bitmap,
    walk_self_contained_selected,
  },
  codec_wire::{
    FLAG_BIG_IDS, FLAG_BIG_OFF, FLAG_DENSE_IDS, FLAG_HAS_NULL, FLAG_SCHEMA_DENSE, TAG_NULL,
    append_row_trailer, base_header_len, check_schema_dense_meta, default_row_aad,
    fixed_byte_width, offset_at_le, push_decoded_span, tag_for_sql_type, verify_row_frame,
    write_compact_datum, write_header, write_offset_le,
  },
  error::{RelErr, RelResult},
};

/// Zero-state canonical implementation of [`RowCodec`] for SPI relational rows.
#[derive(Debug, Clone, Copy, Default)]
pub struct SpiRowCodec;

impl SpiRowCodec {
  /// Encodes `row` with the mandatory AAD-bound checksum trailer.
  pub fn encode_row_with_aad(
    &self,
    schema: &[ColSchema],
    row: &RowRef<'_>,
    out: &mut Vec<u8>,
    aad: RowKeyAad<'_>,
  ) -> TypeResult<()> {
    if schema.is_empty() {
      return encode_self_contained_iter(row.len(), row.iter(), out, aad);
    }
    let mark = out.len();
    let result = encode_schema_dense(schema, row, out, aad);
    if result.is_err() {
      out.truncate(mark);
    }
    result
  }

  /// Decodes projected columns after verifying the mandatory AAD-bound checksum trailer.
  pub fn decode_row_with_aad<'a>(
    &self,
    schema: &[ColSchema],
    bytes: &'a [u8],
    col_li: &[ColId],
    scratch: &'a mut RowScratch,
    aad: RowKeyAad<'_>,
  ) -> TypeResult<DecodedRow<'a>> {
    scratch.clear();
    let flags = parse_row_header(bytes)?;
    let body = verify_row_frame(bytes, aad)?;
    if (flags & FLAG_SCHEMA_DENSE) != 0 {
      if schema.is_empty() {
        return Err(TypeErr::InvalidValue(
          "schema-driven compact row requires non-empty schema",
        ));
      }
      return decode_schema_dense(schema, flags, body, col_li, scratch);
    }
    decode_self_contained(flags, bytes, body, col_li, scratch)
  }
}

impl RowCodec for SpiRowCodec {
  fn encode_row(
    &self,
    schema: &[ColSchema],
    row: &RowRef<'_>,
    out: &mut Vec<u8>,
  ) -> TypeResult<()> {
    self.encode_row_with_aad(schema, row, out, default_row_aad())
  }

  fn decode_row<'a>(
    &self,
    schema: &[ColSchema],
    bytes: &'a [u8],
    col_li: &[ColId],
    scratch: &'a mut RowScratch,
  ) -> TypeResult<DecodedRow<'a>> {
    self.decode_row_with_aad(schema, bytes, col_li, scratch, default_row_aad())
  }
}

fn encode_schema_dense(
  schema: &[ColSchema],
  row: &RowRef<'_>,
  out: &mut Vec<u8>,
  aad: RowKeyAad<'_>,
) -> TypeResult<()> {
  let col_cnt = schema.len();
  if col_cnt > u16::MAX as usize {
    return Err(TypeErr::Overflow);
  }
  let id_li = &row.col_id_li[..row.len()];
  if let Some(prefix) = id_li.get(..col_cnt)
    && prefix
      .iter()
      .copied()
      .eq(schema.iter().map(|col| col.col_id))
    && prefix.is_sorted_by(|a, b| a < b)
  {
    return write_dense(schema, |slot, _| row.datum_li[slot], out, aad);
  }

  // Sort slot numbers, not values. The first slot wins on duplicate IDs, as in RowRef::get.
  let mut index: Vec<_> = id_li.iter().copied().zip(0..).collect();
  index.sort_unstable();
  write_dense(
    schema,
    |_, id| {
      let pos = index.partition_point(|&(key, _)| key < id);
      match index.get(pos) {
        Some(&(key, slot)) if key == id => row.datum_li[slot],
        _ => Datum::Null,
      }
    },
    out,
    aad,
  )
}

fn write_dense<'a>(
  schema: &[ColSchema],
  value: impl Fn(usize, ColId) -> Datum<'a>,
  out: &mut Vec<u8>,
  aad: RowKeyAad<'_>,
) -> TypeResult<()> {
  let frame_start = out.len();
  let mut hdr_pos = frame_start;
  let bitmap = hdr_pos + base_header_len(schema.len());
  out.resize(bitmap, 0);
  let mut flags = FLAG_SCHEMA_DENSE;
  let mut var_cnt = 0;
  for (slot, col) in schema.iter().enumerate() {
    let val = value(slot, col.col_id);
    col.validate_value(val)?;
    if val.is_null() {
      // Delay the bitmap until the first NULL, so fixed-width rows need no pre-scan.
      if flags & FLAG_HAS_NULL == 0 {
        flags |= FLAG_HAS_NULL;
        let len = schema.len().div_ceil(8);
        let end = out.len();
        out.resize(end + len, 0);
        out.copy_within(bitmap..end, bitmap + len);
        out[bitmap..bitmap + len].fill(0);
      }
      out[bitmap + (slot >> 3)] |= 1 << (slot & 7);
    }
    if let Some(width) = fixed_byte_width(col.ty) {
      let end = out.len() + width;
      if val.is_null() {
        out.resize(end, 0);
      } else {
        write_compact_datum(out, val)?;
        if out.len() != end {
          return Err(TypeErr::InvalidValue(
            "fixed schema column payload width mismatch",
          ));
        }
      }
    } else {
      var_cnt += 1;
    }
  }

  if var_cnt != 0 {
    let var_li = schema
      .iter()
      .enumerate()
      .filter(|(_, col)| fixed_byte_width(col.ty).is_none())
      .map(|(slot, col)| value(slot, col.col_id));
    if write_dense_var(out, var_cnt, var_li)? {
      flags |= FLAG_BIG_OFF;
    }
  }
  write_header(out, &mut hdr_pos, flags, schema.len());
  append_row_trailer(out, frame_start, aad)?;
  Ok(())
}

/// Append variable payloads directly and report whether their end offsets need 32 bits.
fn write_dense_var<'a>(
  out: &mut Vec<u8>,
  count: usize,
  var_li: impl Iterator<Item = Datum<'a>>,
) -> TypeResult<bool> {
  let base = out.len();
  let mut pos = base;
  let mut payload = base + 2 * count;
  let mut wide = false;
  out.resize(payload, 0);
  for (written, val) in var_li.enumerate() {
    write_compact_datum(out, val)?;
    let end = out.len() - payload;
    if end > u32::MAX as usize {
      return Err(TypeErr::Overflow);
    }
    if !wide && end > u16::MAX as usize {
      // Widen backwards in place so later offsets cannot overwrite earlier ones.
      wide = true;
      let old_end = out.len();
      out.resize(old_end + 2 * count, 0);
      out.copy_within(payload..old_end, payload + 2 * count);
      payload += 2 * count;
      for idx in (0..written).rev() {
        let offset = offset_at_le(&out[base..pos], false, idx).ok_or(TypeErr::Truncated)?;
        write_offset_le(out, &mut (base + 4 * idx), true, offset);
      }
      pos = base + 4 * written;
    }
    write_offset_le(out, &mut pos, wide, end);
  }
  Ok(wide)
}

fn decode_schema_dense<'a>(
  schema: &[ColSchema],
  flags: u8,
  bytes: &'a [u8],
  col_li: &[ColId],
  scratch: &'a mut RowScratch,
) -> TypeResult<DecodedRow<'a>> {
  let (col_cnt, mut pos) = read_col_cnt(bytes)?;
  check_schema_dense_meta(schema, col_cnt, !col_li.is_empty())?;
  let has_null = (flags & FLAG_HAS_NULL) != 0;
  let big_off = (flags & FLAG_BIG_OFF) != 0;
  let off_w = if big_off { 4 } else { 2 };
  let bitmap = read_null_bitmap(bytes, &mut pos, col_cnt, has_null)?;

  let (mut fixed_total, mut var_cnt) = (0_usize, 0_usize);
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
  let var_data_base = off_base
    .checked_add(var_cnt.checked_mul(off_w).ok_or(TypeErr::Overflow)?)
    .ok_or(TypeErr::Overflow)?;
  let offset_raw = bytes
    .get(off_base..var_data_base)
    .ok_or(TypeErr::Truncated)?;
  let var_payload_len = if var_cnt == 0 {
    0
  } else {
    offset_at_le(offset_raw, big_off, var_cnt - 1).ok_or(TypeErr::Truncated)?
  };
  if var_data_base
    .checked_add(var_payload_len)
    .ok_or(TypeErr::Overflow)?
    != bytes.len()
  {
    return Err(TypeErr::InvalidValue("compact dense row length mismatch"));
  }

  let mut selector = ColSelector::new(col_li);
  let (mut cur_fixed, mut cur_var) = (fixed_base, 0_usize);
  for (slot, col) in schema[..col_cnt].iter().enumerate() {
    let keep = selector.matches(col.col_id);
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
          let (s, e) = (var_data_base + start, var_data_base + end);
          push_decoded_span(bytes, s, e, col.col_id, tag, scratch)?;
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

#[derive(Clone, Copy)]
pub(crate) struct SelfLayout {
  pub(crate) col_cnt: usize,
  pub(crate) flags: u8,
  pub(crate) has_null: bool,
  pub(crate) dense_ids: bool,
  pub(crate) big_ids: bool,
  pub(crate) big_off: bool,
  pub(crate) bitmap_len: usize,
  pub(crate) head_len: usize,
}

pub(crate) fn build_self_layout(
  col_cnt: usize,
  non_null_cnt: usize,
  payload_len: usize,
  has_null: bool,
  dense_ids: bool,
  max_id: u32,
) -> TypeResult<SelfLayout> {
  if col_cnt > u16::MAX as usize {
    return Err(TypeErr::Overflow);
  }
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
  let bitmap_len = if has_null { col_cnt.div_ceil(8) } else { 0 };
  let id_len = if dense_ids {
    0
  } else {
    col_cnt * if big_ids { 4 } else { 1 }
  };
  let off_w = if big_off { 4 } else { 2 };
  let head_len = base_header_len(col_cnt) + bitmap_len + id_len + non_null_cnt + col_cnt * off_w;
  Ok(SelfLayout {
    col_cnt,
    flags,
    has_null,
    dense_ids,
    big_ids,
    big_off,
    bitmap_len,
    head_len,
  })
}

pub(crate) fn write_self_header<I: Iterator<Item = PendingSelfCol> + Clone>(
  buf: &mut [u8],
  layout: SelfLayout,
  cols: I,
) {
  let mut pos = 0;
  write_header(buf, &mut pos, layout.flags, layout.col_cnt);
  if layout.has_null {
    for (slot, col) in cols.clone().enumerate() {
      if col.tag == TAG_NULL {
        buf[pos + (slot >> 3)] |= 1_u8 << (slot & 7);
      }
    }
    pos += layout.bitmap_len;
  }
  if !layout.dense_ids {
    for col in cols.clone() {
      if layout.big_ids {
        buf[pos..pos + 4].copy_from_slice(&col.col_id.to_le_bytes());
        pos += 4;
      } else {
        buf[pos] = col.col_id as u8;
        pos += 1;
      }
    }
  }
  for col in cols.clone() {
    if col.tag != TAG_NULL {
      buf[pos] = col.tag;
      pos += 1;
    }
  }
  for col in cols {
    write_offset_le(buf, &mut pos, layout.big_off, col.end_off);
  }
}

/// Borrowed metadata describing a self-contained row pending header finalization.
pub(crate) struct SelfRowFinalizeSpec<'a> {
  pub(crate) payload_start: usize,
  pub(crate) cols: &'a [PendingSelfCol],
  pub(crate) has_null: bool,
  pub(crate) dense_ids: bool,
  pub(crate) max_id: u32,
  pub(crate) aad: RowKeyAad<'a>,
}

impl<'a> SelfRowFinalizeSpec<'a> {
  #[inline]
  pub(crate) fn new(
    payload_start: usize,
    cols: &'a [PendingSelfCol],
    has_null: bool,
    dense_ids: bool,
    max_id: u32,
    aad: RowKeyAad<'a>,
  ) -> Self {
    Self {
      payload_start,
      cols,
      has_null,
      dense_ids,
      max_id,
      aad,
    }
  }
}

/// Writes a self-contained compact row header in front of `buf[payload_start..]` already holding payload bytes.
pub(crate) fn finalize_self_contained_row(
  buf: &mut Vec<u8>,
  spec: SelfRowFinalizeSpec<'_>,
) -> TypeResult<()> {
  let SelfRowFinalizeSpec {
    payload_start,
    cols,
    has_null,
    dense_ids,
    max_id,
    aad,
  } = spec;
  let payload_len = buf.len().saturating_sub(payload_start);
  let non_null_cnt = cols.iter().filter(|c| c.tag != TAG_NULL).count();
  let layout = build_self_layout(
    cols.len(),
    non_null_cnt,
    payload_len,
    has_null,
    dense_ids,
    max_id,
  )?;
  buf.resize(payload_start + layout.head_len + payload_len, 0);
  if payload_len > 0 {
    buf.copy_within(
      payload_start..payload_start + payload_len,
      payload_start + layout.head_len,
    );
  }
  buf[payload_start..payload_start + layout.head_len].fill(0);
  write_self_header(
    &mut buf[payload_start..payload_start + layout.head_len],
    layout,
    cols.iter().copied(),
  );
  append_row_trailer(buf, payload_start, aad)?;
  Ok(())
}

pub(crate) fn encode_self_contained_iter<'a>(
  col_cnt: usize,
  iter: impl Iterator<Item = (ColId, Datum<'a>)>,
  out: &mut Vec<u8>,
  aad: RowKeyAad<'_>,
) -> TypeResult<()> {
  if col_cnt > u16::MAX as usize {
    return Err(TypeErr::Overflow);
  }
  let payload_start = out.len();
  let mut cols = Vec::with_capacity(col_cnt);
  let (mut has_null, mut dense_ids, mut max_id) = (false, true, 0_u32);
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
  finalize_self_contained_row(
    out,
    SelfRowFinalizeSpec::new(payload_start, &cols, has_null, dense_ids, max_id, aad),
  )
}

fn decode_self_contained<'a>(
  flags: u8,
  bytes: &'a [u8],
  body: &[u8],
  col_li: &[ColId],
  scratch: &'a mut RowScratch,
) -> TypeResult<DecodedRow<'a>> {
  walk_self_contained_selected(flags, body, col_li, |col_id, tag, s, e| {
    push_decoded_span(bytes, s, e, col_id, tag, scratch)
  })?;
  Ok(scratch.view(bytes))
}

/// Encodes `(ColId, OwnedDatum)` pairs into the compact O(1) SPI row buffer.
pub fn encode_spi_row(col_li: &[(ColId, OwnedDatum)]) -> RelResult<Vec<u8>> {
  encode_spi_row_with_aad(col_li, default_row_aad())
}

/// Encodes `(ColId, OwnedDatum)` pairs with the mandatory AAD-bound checksum trailer.
pub fn encode_spi_row_with_aad(
  col_li: &[(ColId, OwnedDatum)],
  aad: RowKeyAad<'_>,
) -> RelResult<Vec<u8>> {
  let mut out = Vec::with_capacity(8 + col_li.len() * 12);
  encode_self_contained_iter(
    col_li.len(),
    col_li.iter().map(|(id, v)| (*id, v.as_datum())),
    &mut out,
    aad,
  )
  .map_err(|err| RelErr::TypeMismatch(err.to_string().into_boxed_str()))?;
  Ok(out)
}

/// Decodes a compact SPI row buffer into owned `(ColId, OwnedDatum)` pairs.
pub fn decode_spi_row(raw: &[u8]) -> RelResult<Vec<(ColId, OwnedDatum)>> {
  decode_spi_row_with_aad(raw, default_row_aad())
}

/// Decodes a compact SPI row buffer after verifying its AAD-bound checksum trailer.
pub fn decode_spi_row_with_aad(
  raw: &[u8],
  aad: RowKeyAad<'_>,
) -> RelResult<Vec<(ColId, OwnedDatum)>> {
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row_with_aad(&[], raw, &[], &mut scratch, aad)
    .map_err(|err| RelErr::TypeMismatch(err.to_string().into_boxed_str()))?;
  Ok(decoded.iter().map(|(c, d)| (c, d.to_owned())).collect())
}

/// Projects `col_li` (or all columns if empty) directly from raw self-contained compact row bytes.
pub fn project_spi_row(raw: &[u8], col_li: &[ColId]) -> RelResult<Vec<u8>> {
  project_spi_row_with_aad(raw, col_li, default_row_aad())
}

/// Projects self-contained row bytes after verifying the source AAD-bound checksum trailer.
pub fn project_spi_row_with_aad(
  raw: &[u8],
  col_li: &[ColId],
  aad: RowKeyAad<'_>,
) -> RelResult<Vec<u8>> {
  project_self_contained_inner(raw, col_li, aad)
    .map_err(|err| RelErr::TypeMismatch(err.to_string().into_boxed_str()))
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
  Ok(chunk_li.iter().map(|c| u64::from_be_bytes(*c)).collect())
}

/// Decodes one compact SPI row payload into caller-reused `scratch` and maps the zero-copy view.
pub fn decode_row_ref_with<'a, T>(
  raw: &'a [u8],
  scratch: &'a mut RowScratch,
  f: impl FnOnce(&DecodedRow<'a>) -> RelResult<T>,
) -> RelResult<T> {
  decode_row_ref_with_aad(raw, scratch, default_row_aad(), f)
}

/// Decodes one compact SPI row payload with an explicit AAD into caller-reused `scratch`.
pub fn decode_row_ref_with_aad<'a, T>(
  raw: &'a [u8],
  scratch: &'a mut RowScratch,
  aad: RowKeyAad<'_>,
  f: impl FnOnce(&DecodedRow<'a>) -> RelResult<T>,
) -> RelResult<T> {
  let decoded = SpiRowCodec
    .decode_row_with_aad(&[], raw, &[], scratch, aad)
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

macro_rules! impl_req_getter {
  ($doc:expr, $name:ident, $ty:ty, $variant:ident, $label:expr) => {
    #[doc = $doc]
    #[inline]
    pub fn $name(row: &DecodedRow<'_>, col: ColId) -> RelResult<$ty> {
      match row.get(col) {
        Some(Datum::$variant(v)) => Ok(v),
        Some(Datum::Null) | None => Err(absent_col(col)),
        Some(other) => Err(wrong_col(col, $label, other)),
      }
    }
  };
}

impl_req_getter!("Reads a required `u8` column.", get_u8, u8, Uint1, "u8");
impl_req_getter!("Reads a required `u16` column.", get_u16, u16, Uint2, "u16");
impl_req_getter!("Reads a required `u32` column.", get_u32, u32, Uint4, "u32");
impl_req_getter!("Reads a required `u64` column.", get_u64, u64, Uint8, "u64");
impl_req_getter!(
  "Reads a required `bool` column.",
  get_bool,
  bool,
  Bool,
  "bool"
);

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
  key_col_li
    .iter()
    .map(|cid| {
      row
        .iter()
        .find(|(id, _)| id == cid)
        .map(|(_, v)| v.clone())
        .unwrap_or(OwnedDatum::Null)
    })
    .collect()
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
