//! Castagnoli CRC32C checksums, adaptive compression framing, and LE read helpers.

use core::cell::RefCell;

pub use crc32c_simd::crc32c;
use tier_codec::{
  CodecKind, DEFAULT_MAX_WINDOW_LOG, DefaultCodecPolicy, LocalTierCodec, TierProfile,
};

use crate::error::{FormatErr, FormatResult};

/// Payloads strictly shorter than this stay uncompressed.
pub const COMPRESS_MIN_BYTES: usize = 256;
/// Minimum net space saving in basis points (`1_000` = 10.00%).
pub const MIN_SAVING_BPS: u16 = 1_000;
/// Default upper bound on uncompressed payload length (64 MiB).
pub const DEFAULT_MAX_RAW_LEN: usize = 64 * 1024 * 1024;

const EXCEEDS_U32: &str = "section exceeds u32 length";

thread_local! {
  static TIER_CODEC: RefCell<Option<LocalTierCodec>> = const { RefCell::new(None) };
}

fn with_tier_codec<T>(f: impl FnOnce(&mut LocalTierCodec) -> FormatResult<T>) -> FormatResult<T> {
  let mut f = Some(f);
  if let Ok(Some(res)) = TIER_CODEC.try_with(|cell| {
    let Ok(mut slot) = cell.try_borrow_mut() else {
      return None;
    };
    if slot.is_none() {
      match LocalTierCodec::new() {
        Ok(codec) => *slot = Some(codec),
        Err(err) => return Some(Err(FormatErr::Codec(format!("{err}").into()))),
      }
    }
    let codec = slot.as_mut()?;
    let func = f.take()?;
    Some(func(codec))
  }) {
    return res;
  }
  let mut codec = LocalTierCodec::new().map_err(|err| FormatErr::Codec(format!("{err}").into()))?;
  let Some(func) = f.take() else {
    return Err(FormatErr::Codec(Box::from("codec closure consumed")));
  };
  func(&mut codec)
}

/// Incremental Castagnoli CRC32C hasher avoiding intermediate concatenation buffers.
#[derive(Debug, Clone)]
pub struct Crc32cHasher {
  inner: crc32c_simd::Crc32cHasher,
}

impl Default for Crc32cHasher {
  fn default() -> Self {
    Self::new()
  }
}

impl Crc32cHasher {
  /// Creates a new incremental CRC32C hasher.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self {
      inner: crc32c_simd::Crc32cHasher::new(),
    }
  }

  /// Feeds additional bytes into the running digest.
  #[inline]
  pub fn update(&mut self, data: &[u8]) {
    self.inner.update(data);
  }

  /// Finalizes and returns the 32-bit CRC32C digest.
  #[inline]
  #[must_use]
  pub fn finalize(self) -> u32 {
    self.inner.finalize()
  }
}

/// Explicit on-disk compression algorithm tag for data blocks and WAL frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum CompressionKind {
  /// Uncompressed payload bytes.
  Raw = 0,
  /// Adaptive LZ4 payload bytes.
  Lz4Frame = 1,
  /// Zstandard (`mzstd`) payload bytes.
  Mzstd = 2,
}

impl CompressionKind {
  /// Decodes a wire tag byte into a [`CompressionKind`], rejecting unknown tags.
  #[inline]
  pub fn from_tag(tag: u8) -> FormatResult<Self> {
    match tag {
      0 => Ok(Self::Raw),
      1 => Ok(Self::Lz4Frame),
      2 => Ok(Self::Mzstd),
      other => Err(FormatErr::UnsupportedCodec(other)),
    }
  }
}

/// Returns `true` when `raw_len >= 256` and `stored_len` saves at least 10% (`MIN_SAVING_BPS`).
#[inline]
pub const fn meets_saving_threshold(raw_len: usize, stored_len: usize) -> bool {
  if raw_len < COMPRESS_MIN_BYTES || stored_len >= raw_len {
    return false;
  }
  ((raw_len - stored_len) as u128) * 10_000 >= (raw_len as u128) * (MIN_SAVING_BPS as u128)
}

/// Encodes `raw` using `requested`, falling back to [`CompressionKind::Raw`] when shorter than
/// 256 bytes or saving less than 10%.
pub fn encode_payload(
  requested: CompressionKind,
  raw: &[u8],
) -> FormatResult<(CompressionKind, Vec<u8>)> {
  if requested == CompressionKind::Raw || raw.len() < COMPRESS_MIN_BYTES {
    return Ok((CompressionKind::Raw, raw.to_vec()));
  }
  let tier = match requested {
    CompressionKind::Raw => return Ok((CompressionKind::Raw, raw.to_vec())),
    CompressionKind::Lz4Frame => TierProfile::Hot,
    CompressionKind::Mzstd => TierProfile::Warm,
  };
  let policy = DefaultCodecPolicy {
    min_compress_bytes: COMPRESS_MIN_BYTES,
    savings_shift: 5,
    ..DefaultCodecPolicy::new()
  };
  with_tier_codec(|codec| {
    let encoded = codec
      .encode_ref_with_policy(raw, tier, false, &policy, None)
      .map_err(|err| FormatErr::Codec(format!("{err}").into()))?;
    let kind = match encoded.codec {
      CodecKind::Raw => CompressionKind::Raw,
      CodecKind::Lz4Fast => CompressionKind::Lz4Frame,
      CodecKind::MzstdFrame | CodecKind::MzstdSolidSubBlock => CompressionKind::Mzstd,
    };
    if kind == CompressionKind::Raw || !meets_saving_threshold(raw.len(), encoded.payload.len()) {
      Ok((CompressionKind::Raw, raw.to_vec()))
    } else {
      Ok((kind, encoded.payload.to_vec()))
    }
  })
}

/// Decodes a compressed or raw payload while enforcing `raw_len <= max_raw_len` and exact length.
pub fn decode_payload(
  codec: CompressionKind,
  payload: &[u8],
  raw_len: usize,
  max_raw_len: usize,
) -> FormatResult<Vec<u8>> {
  if raw_len > max_raw_len {
    return Err(FormatErr::PayloadTooLarge {
      len: raw_len,
      limit: max_raw_len,
    });
  }
  let kind = match codec {
    CompressionKind::Raw => {
      if payload.len() != raw_len {
        return Err(FormatErr::InvalidBlock(Box::from(
          "raw payload length mismatch",
        )));
      }
      return Ok(payload.to_vec());
    }
    CompressionKind::Lz4Frame => CodecKind::Lz4Fast,
    CompressionKind::Mzstd => CodecKind::MzstdFrame,
  };
  with_tier_codec(|tier| {
    tier
      .set_limits(max_raw_len.max(1), DEFAULT_MAX_WINDOW_LOG)
      .map_err(|err| FormatErr::Codec(format!("{err}").into()))?;
    tier
      .decode(kind, payload, raw_len)
      .map_err(|err| FormatErr::Codec(format!("{err}").into()))
  })
}

pub(crate) fn checked_u32(len: usize) -> FormatResult<u32> {
  u32::try_from(len).map_err(|_| FormatErr::InvalidBlock(Box::from(EXCEEDS_U32)))
}

pub(crate) fn read_u16_le(buf: &[u8], off: usize) -> FormatResult<u16> {
  let slice = buf
    .get(off..off.checked_add(2).ok_or(FormatErr::Truncated)?)
    .ok_or(FormatErr::Truncated)?;
  Ok(u16::from_le_bytes([slice[0], slice[1]]))
}

pub(crate) fn read_u32_le(buf: &[u8], off: usize) -> FormatResult<u32> {
  let slice = buf
    .get(off..off.checked_add(4).ok_or(FormatErr::Truncated)?)
    .ok_or(FormatErr::Truncated)?;
  Ok(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

pub(crate) fn read_u64_le(buf: &[u8], off: usize) -> FormatResult<u64> {
  let slice = buf
    .get(off..off.checked_add(8).ok_or(FormatErr::Truncated)?)
    .ok_or(FormatErr::Truncated)?;
  Ok(u64::from_le_bytes([
    slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
  ]))
}
