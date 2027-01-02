//! Compact row format stored inside sealed transition spill segments.
//!
//! A segment is a `u32` row count followed by `(u32 width, value*)` rows. Every
//! value uses the shared tagged datum codec, so a segment decodes without
//! catalog access. [`tier_codec::pack_crc_frame`] + [`crc32c_simd`] add the
//! CRC32C trailer and adaptive compression for larger segments; short segments
//! stay verbatim.

use anydb_base::{Error as BaseError, decode_datum, encode_datum};
use crc32c_simd::crc32c;
use tier_codec::{
  CodecError, DEFAULT_MAX_FRAME_RAW_BYTES, DefaultCodecPolicy, TierProfile, pack_crc_frame,
  unpack_crc_frame,
};

use crate::{after::AfterEvent, error::EngineError, meta::Event, row::RowImage};

const FRAME_MAGIC: [u8; 4] = *b"TCF1";

fn pack_frame(raw: &[u8], err_msg: &'static str) -> Result<Vec<u8>, EngineError> {
  let policy = DefaultCodecPolicy::new();
  pack_crc_frame(&FRAME_MAGIC, TierProfile::Hot, raw, &policy, crc32c).map_err(|err| match err {
    CodecError::RawLenExceeded { .. } => {
      EngineError::SpillCodec("transition segment exceeds max frame size")
    }
    _ => EngineError::SpillCodec(err_msg),
  })
}

fn unpack_frame(raw: &[u8]) -> Result<Vec<u8>, EngineError> {
  unpack_crc_frame(&FRAME_MAGIC, raw, DEFAULT_MAX_FRAME_RAW_BYTES, crc32c).map_err(|_| corrupt())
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

/// Encodes and frames a whole segment.
pub(crate) fn encode_segment(row_li: &[RowImage]) -> Result<Vec<u8>, EngineError> {
  let count = u32::try_from(row_li.len()).map_err(|_| corrupt())?;
  let capacity = row_li
    .iter()
    .map(|row| 4usize.saturating_add(row.val_li.len().saturating_mul(9)))
    .sum::<usize>()
    .saturating_add(4);
  let mut out = Vec::with_capacity(capacity);
  out.extend_from_slice(&count.to_le_bytes());
  for row in row_li {
    encode_row(row, &mut out)?;
  }
  pack_frame(&out, "transition segment encoding failed")
}

/// Unframes and decodes a whole segment.
pub(crate) fn decode_segment(raw: &[u8]) -> Result<Vec<RowImage>, EngineError> {
  let body = unpack_frame(raw)?;
  let mut offset = 0usize;
  let count = take_u32(&body, &mut offset)? as usize;
  let remaining = body.len().saturating_sub(offset);
  let mut row_li = Vec::with_capacity(count.min(remaining).min(ROW_HINT_MAX));
  for _ in 0..count {
    row_li.push(decode_row(&body, &mut offset)?);
  }
  if offset != body.len() {
    return Err(corrupt());
  }
  Ok(row_li)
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
  let mut item_li = Vec::with_capacity(count.min(remaining).min(ROW_HINT_MAX));
  for _ in 0..count {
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
      Some(decode_row(raw_body, &mut offset)?)
    } else {
      None
    };
    let new = if has_new {
      Some(decode_row(raw_body, &mut offset)?)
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
  for value in &row.val_li {
    encode_datum(value.as_datum(), out).map_err(codec_error)?;
  }
  Ok(())
}

fn decode_row(raw: &[u8], offset: &mut usize) -> Result<RowImage, EngineError> {
  let width = take_u32(raw, offset)? as usize;
  let remaining = raw.len().saturating_sub(*offset);
  let mut val_li = Vec::with_capacity(width.min(remaining).min(VALUE_HINT_MAX));
  for _ in 0..width {
    let (value, used) = decode_datum(raw, *offset).map_err(codec_error)?;
    val_li.push(value);
    *offset = offset.checked_add(used).ok_or_else(corrupt)?;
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
