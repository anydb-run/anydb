//! Compact row format stored inside sealed transition spill segments.
//!
//! A segment is a `u32` row count followed by `(u32 width, value*)` rows. Every
//! value uses the shared tagged datum codec, so a segment decodes without
//! catalog access. [`tier_codec::LocalTierCodec`] + [`crc32c_simd`] add the
//! CRC32C trailer and adaptive compression for larger segments; short segments
//! stay verbatim.

use core::cell::RefCell;

use anydb_base::{Error as BaseError, decode_datum, encode_datum};
use crc32c_simd::crc32c;
use tier_codec::{CodecKind, DEFAULT_MAX_FRAME_RAW_BYTES, LocalTierCodec, TierProfile};

use crate::{after::AfterEvent, error::EngineError, meta::Event, row::RowImage};

const FRAME_MAGIC: [u8; 4] = *b"TCF1";
const FRAME_HEADER_LEN: usize = 4 + 1 + 4;
const FRAME_OVERHEAD: usize = FRAME_HEADER_LEN + 4;

thread_local! {
  static TRIGGER_CODEC: RefCell<Option<LocalTierCodec>> = const { RefCell::new(None) };
}

fn with_codec<T>(f: impl FnOnce(&mut LocalTierCodec) -> Result<T, EngineError>) -> Result<T, EngineError> {
  let mut f = Some(f);
  if let Ok(Some(res)) = TRIGGER_CODEC.try_with(|cell| {
    let Ok(mut slot) = cell.try_borrow_mut() else {
      return None;
    };
    if slot.is_none() {
      match LocalTierCodec::new() {
        Ok(codec) => *slot = Some(codec),
        Err(_) => return Some(Err(EngineError::SpillCodec("codec initialization failed"))),
      }
    }
    let codec = slot.as_mut()?;
    let func = f.take()?;
    Some(func(codec))
  }) {
    return res;
  }
  let mut codec = LocalTierCodec::new()
    .map_err(|_| EngineError::SpillCodec("codec initialization failed"))?;
  let Some(func) = f.take() else {
    return Err(EngineError::SpillCodec("codec closure consumed"));
  };
  func(&mut codec)
}

fn pack_frame(raw: &[u8], err_msg: &'static str) -> Result<Vec<u8>, EngineError> {
  if raw.len() > DEFAULT_MAX_FRAME_RAW_BYTES {
    return Err(EngineError::SpillCodec("transition segment exceeds max frame size"));
  }
  let raw_len = u32::try_from(raw.len()).map_err(|_| corrupt())?;
  with_codec(|codec| {
    let encoded = codec
      .encode_ref(raw, TierProfile::Hot, false)
      .map_err(|_| EngineError::SpillCodec(err_msg))?;
    let mut out = Vec::with_capacity(FRAME_OVERHEAD + encoded.payload.len());
    out.extend_from_slice(&FRAME_MAGIC);
    out.push(encoded.codec.tag());
    out.extend_from_slice(&raw_len.to_le_bytes());
    out.extend_from_slice(encoded.payload);
    let sum = crc32c(&out);
    out.extend_from_slice(&sum.to_le_bytes());
    Ok(out)
  })
}

fn unpack_frame(raw: &[u8]) -> Result<Vec<u8>, EngineError> {
  if raw.len() < FRAME_OVERHEAD || !raw.starts_with(&FRAME_MAGIC) {
    return Err(corrupt());
  }
  let body_end = raw.len() - 4;
  let expected_crc = u32::from_le_bytes([
    raw[body_end],
    raw[body_end + 1],
    raw[body_end + 2],
    raw[body_end + 3],
  ]);
  if crc32c(&raw[..body_end]) != expected_crc {
    return Err(corrupt());
  }
  let kind = CodecKind::from_tag(raw[4]).map_err(|_| corrupt())?;
  let raw_len = u32::from_le_bytes([raw[5], raw[6], raw[7], raw[8]]) as usize;
  if raw_len > DEFAULT_MAX_FRAME_RAW_BYTES {
    return Err(corrupt());
  }
  let payload = &raw[FRAME_HEADER_LEN..body_end];
  if kind == CodecKind::Raw && raw_len != payload.len() {
    return Err(corrupt());
  }
  with_codec(|codec| codec.decode(kind, payload, raw_len).map_err(|_| corrupt()))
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
    BaseError::NumericNotFinite => {
      EngineError::SpillCodec("vector element is not finite")
    }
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
    let flags = (item.event as u8)
      | (u8::from(item.old.is_some()) << 2)
      | (u8::from(item.new.is_some()) << 3);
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
    let event = match flags & 0x03 {
      0 => Event::Insert,
      1 => Event::Update,
      2 => Event::Delete,
      3 => Event::Truncate,
      _ => return Err(corrupt()),
    };
    let has_old = flags & 0x04 != 0;
    let has_new = flags & 0x08 != 0;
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
    *offset = offset
      .checked_add(used)
      .ok_or_else(corrupt)?;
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
