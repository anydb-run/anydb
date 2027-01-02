//! Columnar `TCF2` format stored inside sealed transition spill segments.
//!
//! Uniform-width batches are encoded column-major with a per-column null bitmap
//! (`1 bit/row`) and tag-elided fixed-width payloads so NULLs cost 1 bit and
//! homogeneous fixed-width columns omit per-cell type tags. Ragged-width batches
//! use a compact per-row null bitmap fallback. [`tier_codec::pack_anyframe`] +
//! [`tier_codec::unpack_anyframe_exact`] provide the `AnyFrame v1` CRC32C envelope
//! and adaptive compression.

use anydb_base::{Error as BaseError, OwnedDatum, decode_datum, encode_datum};
use tier_codec::{
  CodecError, DEFAULT_MAX_FRAME_RAW_BYTES, DefaultCodecPolicy, TierProfile, pack_anyframe,
  unpack_anyframe_exact,
};

use crate::{after::AfterEvent, error::EngineError, meta::Event, row::RowImage};

const FRAME_MAGIC: [u8; 4] = *b"TCF2";
const FRAME_VER: u16 = 1;
const SEG_FLAG_COLUMNAR: u8 = 0x01;
const SEG_FLAG_RAGGED: u8 = 0x00;
const COL_MODE_ALL_NULL: u8 = 0;
const COL_MODE_FIXED_TAG: u8 = 1;
const COL_MODE_TAGGED: u8 = 2;

fn pack_frame(raw: &[u8], err_msg: &'static str) -> Result<Vec<u8>, EngineError> {
  let policy = DefaultCodecPolicy::new();
  pack_anyframe(FRAME_MAGIC, FRAME_VER, TierProfile::Hot, raw, &policy).map_err(|err| match err {
    CodecError::RawLenExceeded { .. } => {
      EngineError::SpillCodec("transition segment exceeds max frame size")
    }
    _ => EngineError::SpillCodec(err_msg),
  })
}

fn unpack_frame(raw: &[u8]) -> Result<Vec<u8>, EngineError> {
  unpack_anyframe_exact(FRAME_MAGIC, FRAME_VER, raw, DEFAULT_MAX_FRAME_RAW_BYTES)
    .map_err(|_| corrupt())
}

/// Capacity hint ceiling for a decoded segment, in rows.
const ROW_HINT_MAX: usize = 1024;
/// Capacity hint ceiling for one decoded row, in values.
const VALUE_HINT_MAX: usize = 256;

fn corrupt() -> EngineError {
  EngineError::SpillCodec("transition segment is malformed")
}

fn codec_error(error: BaseError) -> EngineError {
  match error {
    BaseError::Codec(reason) => EngineError::SpillCodec(reason),
    BaseError::NumericNotFinite => EngineError::SpillCodec("vector element is not finite"),
    _ => corrupt(),
  }
}

/// Encodes and frames a whole segment in `TCF2` columnar format.
pub(crate) fn encode_segment(row_li: &[RowImage]) -> Result<Vec<u8>, EngineError> {
  let count = u32::try_from(row_li.len()).map_err(|_| corrupt())?;
  let mut out = Vec::new();
  if let Some(first) = row_li.first()
    && !first.val_li.is_empty()
    && row_li
      .iter()
      .all(|row| row.val_li.len() == first.val_li.len())
  {
    let col_cnt = u32::try_from(first.val_li.len()).map_err(|_| corrupt())?;
    out.extend_from_slice(&count.to_le_bytes());
    out.push(SEG_FLAG_COLUMNAR);
    out.extend_from_slice(&col_cnt.to_le_bytes());
    encode_columnar_body(row_li, first.val_li.len(), &mut out)?;
  } else {
    out.extend_from_slice(&count.to_le_bytes());
    out.push(SEG_FLAG_RAGGED);
    for row in row_li {
      encode_row(row, &mut out)?;
    }
  }
  pack_frame(&out, "transition segment encoding failed")
}

/// Unframes and decodes a whole `TCF2` segment.
pub(crate) fn decode_segment(raw: &[u8]) -> Result<Vec<RowImage>, EngineError> {
  let body = unpack_frame(raw)?;
  let mut offset = 0usize;
  let count = take_u32(&body, &mut offset)? as usize;
  let flags = take_u8(&body, &mut offset)?;
  let row_li = match flags {
    SEG_FLAG_COLUMNAR => {
      let col_cnt = take_u32(&body, &mut offset)? as usize;
      decode_columnar_body(&body, &mut offset, count, col_cnt)?
    }
    SEG_FLAG_RAGGED => {
      let remaining = body.len().saturating_sub(offset);
      // Every ragged row consumes at least 4 bytes (`width: u32`).
      if count
        .checked_mul(4)
        .is_none_or(|min_bytes| min_bytes > remaining)
      {
        return Err(corrupt());
      }
      let mut rem_mem_budget = DEFAULT_MAX_FRAME_RAW_BYTES;
      let mut rows = Vec::with_capacity(count.min(ROW_HINT_MAX));
      for _ in 0..count {
        rows.push(decode_row(&body, &mut offset, &mut rem_mem_budget)?);
      }
      rows
    }
    _ => return Err(corrupt()),
  };
  if offset != body.len() {
    return Err(corrupt());
  }
  Ok(row_li)
}

/// Returns the fixed payload byte width after `tag` for tagless columnar encoding,
/// or `None` for variable-width / null tags.
const fn fixed_datum_payload_len(tag: u8) -> Option<usize> {
  match tag {
    1..=3 => Some(1),
    4 | 5 => Some(2),
    6 | 7 | 12 | 18 | 23 => Some(4),
    28 => Some(6),
    8 | 9 | 13 | 17 | 19 | 29 => Some(8),
    20 => Some(12),
    10 | 11 | 16 | 21 | 33 => Some(16),
    34 => Some(32),
    _ => None,
  }
}

fn encode_columnar_body(
  row_li: &[RowImage],
  col_cnt: usize,
  out: &mut Vec<u8>,
) -> Result<(), EngineError> {
  let row_cnt = row_li.len();
  let bitmap_len = row_cnt.div_ceil(8);
  let mut cell_scratch = Vec::with_capacity(32);
  for col in 0..col_cnt {
    let bitmap_start = out.len();
    out.resize(bitmap_start + bitmap_len, 0);
    let mut uniform_fixed: Option<(u8, usize)> = None;
    let mut all_null = true;
    let mut can_strip_tag = true;
    for (r, row) in row_li.iter().enumerate() {
      let datum = &row.val_li[col];
      if matches!(datum, OwnedDatum::Null) {
        out[bitmap_start + (r >> 3)] |= 1_u8 << (r & 7);
        continue;
      }
      all_null = false;
      cell_scratch.clear();
      encode_datum(datum.as_datum(), &mut cell_scratch).map_err(codec_error)?;
      let tag = *cell_scratch.first().ok_or_else(corrupt)?;
      if can_strip_tag {
        match (uniform_fixed, fixed_datum_payload_len(tag)) {
          (None, Some(w)) if cell_scratch.len() == 1 + w => {
            uniform_fixed = Some((tag, w));
          }
          (Some((prev_tag, w)), Some(_)) if prev_tag == tag && cell_scratch.len() == 1 + w => {}
          _ => {
            can_strip_tag = false;
          }
        }
      }
    }
    if all_null {
      out.push(COL_MODE_ALL_NULL);
    } else if let Some((tag, _)) = uniform_fixed
      && can_strip_tag
    {
      out.push(COL_MODE_FIXED_TAG);
      out.push(tag);
      for row in row_li {
        let datum = &row.val_li[col];
        if matches!(datum, OwnedDatum::Null) {
          continue;
        }
        cell_scratch.clear();
        encode_datum(datum.as_datum(), &mut cell_scratch).map_err(codec_error)?;
        out.extend_from_slice(&cell_scratch[1..]);
      }
    } else {
      out.push(COL_MODE_TAGGED);
      for row in row_li {
        let datum = &row.val_li[col];
        if matches!(datum, OwnedDatum::Null) {
          continue;
        }
        encode_datum(datum.as_datum(), out).map_err(codec_error)?;
      }
    }
  }
  Ok(())
}

fn validate_bitmap_padding(bitmap: &[u8], bit_cnt: usize) -> Result<(), EngineError> {
  let rem = bit_cnt & 7;
  if rem != 0
    && let Some(&last) = bitmap.last()
    && (last >> rem) != 0
  {
    return Err(corrupt());
  }
  Ok(())
}

fn decode_columnar_body(
  body: &[u8],
  offset: &mut usize,
  row_cnt: usize,
  col_cnt: usize,
) -> Result<Vec<RowImage>, EngineError> {
  if row_cnt == 0 || col_cnt == 0 {
    return Err(corrupt());
  }
  let remaining = body.len().saturating_sub(*offset);
  let bitmap_len = row_cnt.div_ceil(8);
  // Each column requires at least `bitmap_len` bytes plus 1 `col_mode` byte.
  let min_col_bytes = bitmap_len.checked_add(1).ok_or_else(corrupt)?;
  let min_total = col_cnt.checked_mul(min_col_bytes).ok_or_else(corrupt)?;
  if min_total > remaining {
    return Err(corrupt());
  }
  let cell_cnt = row_cnt.checked_mul(col_cnt).ok_or_else(corrupt)?;
  let slot_bytes = cell_cnt
    .checked_mul(size_of::<OwnedDatum>())
    .ok_or_else(corrupt)?;
  let row_bytes = row_cnt
    .checked_mul(size_of::<RowImage>())
    .ok_or_else(corrupt)?;
  let decoded_mem = slot_bytes.checked_add(row_bytes).ok_or_else(corrupt)?;
  if decoded_mem > DEFAULT_MAX_FRAME_RAW_BYTES {
    return Err(corrupt());
  }
  let mut rows: Vec<Vec<OwnedDatum>> = Vec::with_capacity(row_cnt);
  for _ in 0..row_cnt {
    rows.push(vec![OwnedDatum::Null; col_cnt]);
  }
  let mut scratch = [0_u8; 33];
  for col in 0..col_cnt {
    let bm_end = offset.checked_add(bitmap_len).ok_or_else(corrupt)?;
    let bitmap = body.get(*offset..bm_end).ok_or_else(corrupt)?;
    validate_bitmap_padding(bitmap, row_cnt)?;
    *offset = bm_end;
    let mode = take_u8(body, offset)?;
    match mode {
      COL_MODE_ALL_NULL => {
        for r in 0..row_cnt {
          if (bitmap[r >> 3] & (1_u8 << (r & 7))) == 0 {
            return Err(corrupt());
          }
        }
      }
      COL_MODE_FIXED_TAG => {
        let tag = take_u8(body, offset)?;
        let width = fixed_datum_payload_len(tag).ok_or_else(corrupt)?;
        scratch[0] = tag;
        for (r, row) in rows.iter_mut().enumerate() {
          if (bitmap[r >> 3] & (1_u8 << (r & 7))) != 0 {
            continue;
          }
          let end = offset.checked_add(width).ok_or_else(corrupt)?;
          let payload = body.get(*offset..end).ok_or_else(corrupt)?;
          scratch[1..=width].copy_from_slice(payload);
          let (val, used) = decode_datum(&scratch[..=width], 0).map_err(codec_error)?;
          if used != 1 + width {
            return Err(corrupt());
          }
          *offset = end;
          let slot = row.get_mut(col).ok_or_else(corrupt)?;
          *slot = val;
        }
      }
      COL_MODE_TAGGED => {
        for (r, row) in rows.iter_mut().enumerate() {
          if (bitmap[r >> 3] & (1_u8 << (r & 7))) != 0 {
            continue;
          }
          let (val, used) = decode_datum(body, *offset).map_err(codec_error)?;
          *offset = offset.checked_add(used).ok_or_else(corrupt)?;
          let slot = row.get_mut(col).ok_or_else(corrupt)?;
          *slot = val;
        }
      }
      _ => return Err(corrupt()),
    }
  }
  Ok(rows.into_iter().map(|val_li| RowImage { val_li }).collect())
}

fn validate_after_event_flags(
  event: Event,
  has_old: bool,
  has_new: bool,
) -> Result<(), EngineError> {
  match (event, has_old, has_new) {
    (Event::Insert, true, _)
    | (Event::Delete, _, true)
    | (Event::Truncate, true, _)
    | (Event::Truncate, _, true) => Err(corrupt()),
    _ => Ok(()),
  }
}

/// Encodes and frames a unified `AFTER` event queue segment.
pub(crate) fn encode_after_segment(item_li: &[AfterEvent]) -> Result<Vec<u8>, EngineError> {
  let count = u32::try_from(item_li.len()).map_err(|_| corrupt())?;
  let capacity = item_li
    .iter()
    .map(|item| {
      let old_len = item.old.as_ref().map_or(0, |r| {
        4usize.saturating_add(r.val_li.len().saturating_mul(9))
      });
      let new_len = item.new.as_ref().map_or(0, |r| {
        4usize.saturating_add(r.val_li.len().saturating_mul(9))
      });
      9usize.saturating_add(old_len).saturating_add(new_len)
    })
    .sum::<usize>()
    .saturating_add(4);
  let mut out = Vec::with_capacity(capacity);
  out.extend_from_slice(&count.to_le_bytes());
  for item in item_li {
    let has_old = item.old.is_some();
    let has_new = item.new.is_some();
    validate_after_event_flags(item.event, has_old, has_new)?;
    let flags = (item.event as u8) | (u8::from(has_old) << 2) | (u8::from(has_new) << 3);
    out.push(flags);
    out.extend_from_slice(&item.queue_scope.to_le_bytes());
    out.extend_from_slice(&item.target_col_li_idx.to_le_bytes());
    if let Some(old) = &item.old {
      encode_row(old, &mut out)?;
    }
    if let Some(new) = &item.new {
      encode_row(new, &mut out)?;
    }
  }
  pack_frame(&out, "after-queue segment encoding failed")
}

/// Unframes and decodes a unified `AFTER` event queue segment.
pub(crate) fn decode_after_segment(raw: &[u8]) -> Result<Vec<AfterEvent>, EngineError> {
  let body = unpack_frame(raw)?;
  let raw_body = body.as_slice();
  let mut offset = 0usize;
  let count = take_u32(raw_body, &mut offset)? as usize;
  let remaining = raw_body.len().saturating_sub(offset);
  let mut rem_mem_budget = DEFAULT_MAX_FRAME_RAW_BYTES;
  let mut item_li = Vec::with_capacity(count.min(remaining).min(ROW_HINT_MAX));
  for _ in 0..count {
    rem_mem_budget = rem_mem_budget
      .checked_sub(size_of::<AfterEvent>())
      .ok_or_else(corrupt)?;
    let flags = take_u8(raw_body, &mut offset)?;
    if flags & 0xF0 != 0 {
      return Err(corrupt());
    }
    let event = match flags & 0x03 {
      0 => Event::Insert,
      1 => Event::Update,
      2 => Event::Delete,
      3 => Event::Truncate,
      _ => return Err(corrupt()),
    };
    let has_old = flags & 0x04 != 0;
    let has_new = flags & 0x08 != 0;
    validate_after_event_flags(event, has_old, has_new)?;
    let queue_scope = take_u32(raw_body, &mut offset)?;
    let target_col_li_idx = take_u32(raw_body, &mut offset)?;
    let old = if has_old {
      Some(decode_row(raw_body, &mut offset, &mut rem_mem_budget)?)
    } else {
      None
    };
    let new = if has_new {
      Some(decode_row(raw_body, &mut offset, &mut rem_mem_budget)?)
    } else {
      None
    };
    item_li.push(AfterEvent {
      queue_scope,
      event,
      target_col_li_idx,
      old,
      new,
    });
  }
  if offset != raw_body.len() {
    return Err(corrupt());
  }
  Ok(item_li)
}

fn encode_row(row: &RowImage, out: &mut Vec<u8>) -> Result<(), EngineError> {
  let width = u32::try_from(row.len()).map_err(|_| corrupt())?;
  out.extend_from_slice(&width.to_le_bytes());
  let bitmap_len = row.len().div_ceil(8);
  let bitmap_start = out.len();
  out.resize(bitmap_start + bitmap_len, 0);
  for (idx, value) in row.val_li.iter().enumerate() {
    if matches!(value, OwnedDatum::Null) {
      out[bitmap_start + (idx >> 3)] |= 1_u8 << (idx & 7);
    }
  }
  for value in &row.val_li {
    if !matches!(value, OwnedDatum::Null) {
      encode_datum(value.as_datum(), out).map_err(codec_error)?;
    }
  }
  Ok(())
}

fn decode_row(
  raw: &[u8],
  offset: &mut usize,
  rem_mem_budget: &mut usize,
) -> Result<RowImage, EngineError> {
  let width = take_u32(raw, offset)? as usize;
  let bitmap_len = width.div_ceil(8);
  let bm_end = offset.checked_add(bitmap_len).ok_or_else(corrupt)?;
  let bitmap = raw.get(*offset..bm_end).ok_or_else(corrupt)?;
  validate_bitmap_padding(bitmap, width)?;
  *offset = bm_end;
  let slot_bytes = width
    .checked_mul(size_of::<OwnedDatum>())
    .ok_or_else(corrupt)?;
  let row_bytes = size_of::<RowImage>()
    .checked_add(slot_bytes)
    .ok_or_else(corrupt)?;
  *rem_mem_budget = rem_mem_budget.checked_sub(row_bytes).ok_or_else(corrupt)?;
  let remaining = raw.len().saturating_sub(*offset);
  let mut val_li = Vec::with_capacity(
    width
      .min(remaining.saturating_add(bitmap_len * 8))
      .min(VALUE_HINT_MAX),
  );
  for idx in 0..width {
    if (bitmap[idx >> 3] & (1_u8 << (idx & 7))) != 0 {
      val_li.push(OwnedDatum::Null);
    } else {
      let (value, used) = decode_datum(raw, *offset).map_err(codec_error)?;
      val_li.push(value);
      *offset = offset.checked_add(used).ok_or_else(corrupt)?;
    }
  }
  Ok(RowImage { val_li })
}

fn take_u8(raw: &[u8], offset: &mut usize) -> Result<u8, EngineError> {
  let byte = *raw.get(*offset).ok_or_else(corrupt)?;
  *offset += 1;
  Ok(byte)
}

fn take_u32(raw: &[u8], offset: &mut usize) -> Result<u32, EngineError> {
  let end = offset.checked_add(4).ok_or_else(corrupt)?;
  let slice = raw.get(*offset..end).ok_or_else(corrupt)?;
  let value = u32::from_le_bytes(slice.try_into().map_err(|_| corrupt())?);
  *offset = end;
  Ok(value)
}
