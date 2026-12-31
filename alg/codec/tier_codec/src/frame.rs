//! Thread-local codec reuse and CRC-verified framed encoding/decoding.

use core::cell::RefCell;

use crate::{
  backend::select_codec_or_bypass,
  codec::LocalTierCodec,
  error::CodecError,
  policy::{CodecKind, CodecPolicy, TierProfile},
};

/// Mask extracting the 3-bit [`CodecKind`] tag from the 1-byte frame header byte.
pub const CODEC_TAG_MASK: u8 = 0x07;

/// Frame header flag bit indicating a 4-byte little-endian `dict_id` follows `raw_len`.
pub const FRAME_FLAG_HAS_DICT_ID: u8 = 1 << 3;

thread_local! {
  // Keep the 64-byte-aligned LZ4 table off native TLS, including during thread teardown.
  static LOCAL_TIER_CODEC: RefCell<Option<Box<LocalTierCodec>>> = const { RefCell::new(None) };
}

/// Runs `f` with the thread-local [`LocalTierCodec`], failing explicitly with
/// [`CodecError::CodecBusy`] on re-entrant borrows or unavailable TLS storage.
pub fn with_local_tier_codec<R>(
  f: impl FnOnce(&mut LocalTierCodec) -> Result<R, CodecError>,
) -> Result<R, CodecError> {
  LOCAL_TIER_CODEC
    .try_with(|cell| {
      let mut slot = cell.try_borrow_mut().map_err(|_| CodecError::CodecBusy)?;
      let codec = match slot.as_mut() {
        Some(codec) => codec,
        None => slot.insert(Box::new(LocalTierCodec::new()?)),
      };
      f(codec)
    })
    .map_err(|_| CodecError::CodecBusy)?
}

fn finish_raw_crc_frame<C>(magic: &[u8], payload: &[u8], crc: C) -> Result<Vec<u8>, CodecError>
where
  C: FnOnce(&[u8]) -> u32,
{
  let total_len = magic
    .len()
    .checked_add(1)
    .and_then(|n| n.checked_add(payload.len()))
    .and_then(|n| n.checked_add(4))
    .ok_or(CodecError::OutputTooSmall)?;
  let mut out = Vec::with_capacity(total_len);
  out.extend_from_slice(magic);
  out.push(CodecKind::Raw.tag());
  out.extend_from_slice(payload);
  let sum = crc(&out);
  out.extend_from_slice(&sum.to_le_bytes());
  Ok(out)
}

/// Encodes `payload` under `policy` into a CRC-verified frame:
/// - `Raw`: `magic || (tag | flags)(1B) || payload || crc_le(4B)` (omits redundant `raw_len`)
/// - Compressed: `magic || (tag | flags)(1B) || raw_len_le(4B) || body || crc_le(4B)`
pub fn pack_crc_frame<P: CodecPolicy, C>(
  magic: &[u8],
  tier: TierProfile,
  payload: &[u8],
  policy: &P,
  crc: C,
) -> Result<Vec<u8>, CodecError>
where
  C: FnOnce(&[u8]) -> u32,
{
  let max_raw_bytes = policy.max_frame_raw_bytes();
  if payload.len() > max_raw_bytes {
    return Err(CodecError::RawLenExceeded {
      raw_len: payload.len(),
      max_raw_bytes,
    });
  }
  let raw_len = u32::try_from(payload.len()).map_err(|_| CodecError::RawLenExceeded {
    raw_len: payload.len(),
    max_raw_bytes,
  })?;
  let target = match select_codec_or_bypass(payload, tier, false, policy) {
    Ok(target) => target,
    Err(_) => return finish_raw_crc_frame(magic, payload, crc),
  };
  with_local_tier_codec(|codec| {
    let encoded = codec.encode_selected_ref(payload, tier, target, policy, None)?;
    let net_stored = encoded.payload.len().saturating_add(4);
    let fallback_raw =
      encoded.codec == CodecKind::Raw || !policy.accepts_compressed(payload.len(), net_stored);
    if fallback_raw {
      return finish_raw_crc_frame(magic, payload, crc);
    }
    let total_len = magic
      .len()
      .checked_add(5)
      .and_then(|n| n.checked_add(encoded.payload.len()))
      .and_then(|n| n.checked_add(4))
      .ok_or(CodecError::OutputTooSmall)?;
    let mut out = Vec::with_capacity(total_len);
    out.extend_from_slice(magic);
    out.push(encoded.codec.tag() & CODEC_TAG_MASK);
    out.extend_from_slice(&raw_len.to_le_bytes());
    out.extend_from_slice(encoded.payload);
    let sum = crc(&out);
    out.extend_from_slice(&sum.to_le_bytes());
    Ok(out)
  })
}

/// Verifies `magic`, the trailing 32-bit CRC, and declared bounds before
/// decoding one frame written by [`pack_crc_frame`].
///
/// `CodecKind::Raw` frames are validated and copied directly without touching
/// the thread-local [`LocalTierCodec`].
pub fn unpack_crc_frame<C>(
  magic: &[u8],
  raw: &[u8],
  max_raw_bytes: usize,
  crc: C,
) -> Result<Vec<u8>, CodecError>
where
  C: FnOnce(&[u8]) -> u32,
{
  let min_overhead = magic.len().checked_add(5).ok_or(CodecError::CorruptInput)?;
  if raw.len() < min_overhead || !raw.starts_with(magic) {
    return Err(CodecError::CorruptInput);
  }
  let body_end = raw.len() - 4;
  let expected_crc = u32::from_le_bytes([
    raw[body_end],
    raw[body_end + 1],
    raw[body_end + 2],
    raw[body_end + 3],
  ]);
  if crc(&raw[..body_end]) != expected_crc {
    return Err(CodecError::CorruptInput);
  }
  let tag_byte = raw[magic.len()];
  let flags = tag_byte & !CODEC_TAG_MASK;
  if (flags & !FRAME_FLAG_HAS_DICT_ID) != 0 {
    return Err(CodecError::UnknownCodecTag(tag_byte));
  }
  let kind = CodecKind::from_tag(tag_byte & CODEC_TAG_MASK)?;
  if kind == CodecKind::Raw {
    if (flags & FRAME_FLAG_HAS_DICT_ID) != 0 {
      return Err(CodecError::CorruptInput);
    }
    let payload = &raw[magic.len() + 1..body_end];
    if payload.len() > max_raw_bytes {
      return Err(CodecError::RawLenExceeded {
        raw_len: payload.len(),
        max_raw_bytes,
      });
    }
    return Ok(payload.to_vec());
  }
  let header_len = magic.len().checked_add(5).ok_or(CodecError::CorruptInput)?;
  if header_len > body_end {
    return Err(CodecError::CorruptInput);
  }
  let len_off = magic.len() + 1;
  let raw_len = u32::from_le_bytes([
    raw[len_off],
    raw[len_off + 1],
    raw[len_off + 2],
    raw[len_off + 3],
  ]) as usize;
  if raw_len > max_raw_bytes {
    return Err(CodecError::RawLenExceeded {
      raw_len,
      max_raw_bytes,
    });
  }
  if (flags & FRAME_FLAG_HAS_DICT_ID) != 0 {
    let dict_end = header_len.checked_add(4).ok_or(CodecError::CorruptInput)?;
    if dict_end > body_end {
      return Err(CodecError::CorruptInput);
    }
    let dict_id = u32::from_le_bytes([
      raw[header_len],
      raw[header_len + 1],
      raw[header_len + 2],
      raw[header_len + 3],
    ]);
    return Err(CodecError::DictRequired(dict_id));
  }
  let payload = &raw[header_len..body_end];
  let mut out = Vec::new();
  with_local_tier_codec(|codec| {
    let prev_max = codec.max_frame_raw_bytes();
    let prev_win = codec.max_window_log();
    let changed = max_raw_bytes > 0 && max_raw_bytes != prev_max;
    if changed {
      codec.set_limits(max_raw_bytes, prev_win)?;
    }
    let res = codec.decode_to_vec(kind, payload, raw_len, &mut out, None);
    if changed {
      let _ = codec.set_limits(prev_max, prev_win);
    }
    res
  })?;
  Ok(out)
}
