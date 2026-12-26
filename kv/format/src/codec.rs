//! Castagnoli CRC32C checksums, adaptive compression framing, and LE read helpers.

use std::borrow::Cow;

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

/// Reusable single-core `!Send` compression and decompression scratch state.
pub struct FormatCodec {
  inner: LocalTierCodec,
}

impl FormatCodec {
  /// Allocates reusable LZ4 and Zstd compression and decompression tables.
  pub fn new() -> FormatResult<Self> {
    let inner = LocalTierCodec::new().map_err(|err| FormatErr::Codec(format!("{err}").into()))?;
    Ok(Self { inner })
  }

  /// Encodes `raw`, borrowing `raw` zero-copy on Raw/bypass or `self`'s scratch buffer when compressed.
  pub fn encode_payload_ref<'a>(
    &'a mut self,
    requested: CompressionKind,
    raw: &'a [u8],
  ) -> FormatResult<(CompressionKind, &'a [u8])> {
    if requested == CompressionKind::Raw || raw.len() < COMPRESS_MIN_BYTES {
      return Ok((CompressionKind::Raw, raw));
    }
    let tier = match requested {
      CompressionKind::Raw => return Ok((CompressionKind::Raw, raw)),
      CompressionKind::Lz4Frame => TierProfile::Hot,
      CompressionKind::Mzstd => TierProfile::Warm,
    };
    let policy = DefaultCodecPolicy {
      min_compress_bytes: COMPRESS_MIN_BYTES,
      savings_shift: 5,
      ..DefaultCodecPolicy::new()
    };
    let encoded = self
      .inner
      .encode_ref_with_policy(raw, tier, false, &policy, None)
      .map_err(|err| FormatErr::Codec(format!("{err}").into()))?;
    let kind = match encoded.codec {
      CodecKind::Raw => CompressionKind::Raw,
      CodecKind::Lz4Fast => CompressionKind::Lz4Frame,
      CodecKind::MzstdFrame | CodecKind::MzstdSolidSubBlock => CompressionKind::Mzstd,
    };
    if kind == CompressionKind::Raw || !meets_saving_threshold(raw.len(), encoded.payload.len()) {
      Ok((CompressionKind::Raw, raw))
    } else {
      Ok((kind, encoded.payload))
    }
  }

  /// Decodes `payload` into `Cow::Borrowed` for Raw or an owned `Vec<u8>` using reusable tables.
  pub fn decode_payload<'a>(
    &mut self,
    codec: CompressionKind,
    payload: &'a [u8],
    raw_len: usize,
    max_raw_len: usize,
  ) -> FormatResult<Cow<'a, [u8]>> {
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
        return Ok(Cow::Borrowed(payload));
      }
      CompressionKind::Lz4Frame => CodecKind::Lz4Fast,
      CompressionKind::Mzstd => CodecKind::MzstdFrame,
    };
    self
      .inner
      .set_limits(max_raw_len.max(1), DEFAULT_MAX_WINDOW_LOG)
      .map_err(|err| FormatErr::Codec(format!("{err}").into()))?;
    self
      .inner
      .decode(kind, payload, raw_len)
      .map(Cow::Owned)
      .map_err(|err| FormatErr::Codec(format!("{err}").into()))
  }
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

/// Encoded payload kind and zero-copy or owned byte slice.
pub type EncodedPayload<'a> = (CompressionKind, Cow<'a, [u8]>);

/// Encodes `raw` using `requested`, returning `Cow::Borrowed(raw)` zero-copy when Raw,
/// shorter than 256 bytes, or saving less than 10%.
pub fn encode_payload(requested: CompressionKind, raw: &[u8]) -> FormatResult<EncodedPayload<'_>> {
  if requested == CompressionKind::Raw || raw.len() < COMPRESS_MIN_BYTES {
    return Ok((CompressionKind::Raw, Cow::Borrowed(raw)));
  }
  let mut codec = FormatCodec::new()?;
  let (kind, encoded) = codec.encode_payload_ref(requested, raw)?;
  if kind == CompressionKind::Raw {
    Ok((CompressionKind::Raw, Cow::Borrowed(raw)))
  } else {
    Ok((kind, Cow::Owned(encoded.to_vec())))
  }
}

/// Decodes a compressed or raw payload while enforcing `raw_len <= max_raw_len` and exact length.
///
/// Returns `Cow::Borrowed(payload)` zero-copy when `codec` is [`CompressionKind::Raw`].
pub fn decode_payload(
  codec: CompressionKind,
  payload: &[u8],
  raw_len: usize,
  max_raw_len: usize,
) -> FormatResult<Cow<'_, [u8]>> {
  if raw_len > max_raw_len {
    return Err(FormatErr::PayloadTooLarge {
      len: raw_len,
      limit: max_raw_len,
    });
  }
  if codec == CompressionKind::Raw {
    if payload.len() != raw_len {
      return Err(FormatErr::InvalidBlock(Box::from(
        "raw payload length mismatch",
      )));
    }
    return Ok(Cow::Borrowed(payload));
  }
  let mut ctx = FormatCodec::new()?;
  ctx.decode_payload(codec, payload, raw_len, max_raw_len)
}

pub(crate) fn checked_u32(len: usize) -> FormatResult<u32> {
  u32::try_from(len).map_err(|_| FormatErr::InvalidBlock(Box::from(EXCEEDS_U32)))
}

// Unified fixed-width LE reader (pending DF1_27 `zerocopy` header structs).
#[inline]
fn read_le_arr<const N: usize>(buf: &[u8], off: usize) -> FormatResult<[u8; N]> {
  let end = off.checked_add(N).ok_or(FormatErr::Truncated)?;
  let slice = buf.get(off..end).ok_or(FormatErr::Truncated)?;
  let mut arr = [0_u8; N];
  arr.copy_from_slice(slice);
  Ok(arr)
}

#[inline]
pub(crate) fn read_u16_le(buf: &[u8], off: usize) -> FormatResult<u16> {
  Ok(u16::from_le_bytes(read_le_arr(buf, off)?))
}

#[inline]
pub(crate) fn read_u32_le(buf: &[u8], off: usize) -> FormatResult<u32> {
  Ok(u32::from_le_bytes(read_le_arr(buf, off)?))
}
