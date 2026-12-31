//! Castagnoli CRC32C checksums and adaptive compression framing.

use core::fmt::{Debug, Formatter, Result as FmtResult};
use std::borrow::Cow;

pub use crc32c_simd::{Crc32cHasher, crc32c};
pub use tier_codec::CodecKind;
use tier_codec::{
  CodecError, DEFAULT_MAX_WINDOW_LOG, DefaultCodecPolicy, LocalTierCodec, TierProfile,
  with_local_tier_codec,
};

use crate::error::{FormatErr, FormatResult};

/// Payloads strictly shorter than this stay uncompressed.
pub const COMPRESS_MIN_BYTES: usize = 256;
/// Minimum net space saving in basis points (`1_000` = 10.00%).
pub const MIN_SAVING_BPS: u16 = 1_000;
/// Default upper bound on uncompressed payload length (64 MiB).
pub const DEFAULT_MAX_RAW_LEN: usize = 64 * 1024 * 1024;

const EXCEEDS_U32: &str = "section exceeds u32 length";

const FORMAT_CODEC_POLICY: DefaultCodecPolicy = DefaultCodecPolicy {
  min_compress_bytes: COMPRESS_MIN_BYTES,
  min_saving_bps: MIN_SAVING_BPS,
  ..DefaultCodecPolicy::new()
};

/// Decodes an on-disk block or WAL codec tag, rejecting solid sub-block and unknown tags.
#[inline]
pub(crate) fn block_codec_from_tag(tag: u8) -> FormatResult<CodecKind> {
  match CodecKind::from_tag(tag) {
    Ok(CodecKind::Raw) => Ok(CodecKind::Raw),
    Ok(CodecKind::Lz4Fast) => Ok(CodecKind::Lz4Fast),
    Ok(CodecKind::MzstdFrame) => Ok(CodecKind::MzstdFrame),
    Ok(CodecKind::MzstdSolidSubBlock) | Err(_) => Err(FormatErr::UnsupportedCodec(tag)),
  }
}

/// Rejects codec kinds that cannot be stored in standalone block payloads.
#[inline]
fn ensure_payload_codec(codec: CodecKind) -> FormatResult<()> {
  match codec {
    CodecKind::Raw | CodecKind::Lz4Fast | CodecKind::MzstdFrame => Ok(()),
    CodecKind::MzstdSolidSubBlock => Err(FormatErr::UnsupportedCodec(codec.tag())),
  }
}

/// Maps a validated payload codec onto its tier compression profile.
#[inline]
const fn tier_profile(codec: CodecKind) -> Option<TierProfile> {
  match codec {
    CodecKind::Raw | CodecKind::MzstdSolidSubBlock => None,
    CodecKind::Lz4Fast => Some(TierProfile::Hot),
    CodecKind::MzstdFrame => Some(TierProfile::Warm),
  }
}

#[inline]
fn codec_err(err: CodecError) -> FormatErr {
  FormatErr::Codec(format!("{err}").into())
}

/// Reusable single-core `!Send` compression and decompression scratch state.
pub struct FormatCodec {
  inner: LocalTierCodec,
}

impl FormatCodec {
  /// Allocates reusable LZ4 and Zstd compression and decompression tables.
  pub fn new() -> FormatResult<Self> {
    let inner = LocalTierCodec::new().map_err(codec_err)?;
    Ok(Self { inner })
  }

  /// Encodes `raw`, borrowing `raw` zero-copy on Raw/bypass or `self`'s scratch buffer when compressed.
  pub fn encode_payload_ref<'a>(
    &'a mut self,
    requested: CodecKind,
    raw: &'a [u8],
  ) -> FormatResult<(CodecKind, &'a [u8])> {
    ensure_payload_codec(requested)?;
    let Some(tier) = tier_profile(requested) else {
      return Ok((CodecKind::Raw, raw));
    };
    let encoded = self
      .inner
      .encode_ref_with_policy(raw, tier, false, &FORMAT_CODEC_POLICY, None)
      .map_err(codec_err)?;
    let actual = encoded.codec;
    ensure_payload_codec(actual)?;
    Ok((actual, encoded.payload))
  }

  /// Decodes `payload` into `Cow::Borrowed` for Raw or an owned `Vec<u8>` using reusable tables.
  pub fn decode_payload<'a>(
    &mut self,
    codec: CodecKind,
    payload: &'a [u8],
    raw_len: usize,
    max_raw_len: usize,
  ) -> FormatResult<Cow<'a, [u8]>> {
    ensure_payload_codec(codec)?;
    if raw_len > max_raw_len {
      return Err(FormatErr::PayloadTooLarge {
        len: raw_len,
        limit: max_raw_len,
      });
    }
    if codec == CodecKind::Raw {
      if payload.len() != raw_len {
        return Err(FormatErr::InvalidBlock(Box::from(
          "raw payload length mismatch",
        )));
      }
      return Ok(Cow::Borrowed(payload));
    }
    let target_max = max_raw_len.max(1);
    if self.inner.max_frame_raw_bytes() != target_max
      || self.inner.max_window_log() != DEFAULT_MAX_WINDOW_LOG
    {
      self
        .inner
        .set_limits(target_max, DEFAULT_MAX_WINDOW_LOG)
        .map_err(codec_err)?;
    }
    let mut out = Vec::new();
    self
      .inner
      .decode_to_vec(codec, payload, raw_len, &mut out, None)
      .map_err(codec_err)?;
    Ok(Cow::Owned(out))
  }
}

impl Debug for FormatCodec {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("FormatCodec").finish_non_exhaustive()
  }
}

/// Encoded payload kind and zero-copy or owned byte slice.
pub type EncodedPayload<'a> = (CodecKind, Cow<'a, [u8]>);

/// Encodes `raw` using `requested`, returning `Cow::Borrowed(raw)` zero-copy when Raw,
/// shorter than 256 bytes, or saving less than 10%.
pub fn encode_payload(requested: CodecKind, raw: &[u8]) -> FormatResult<EncodedPayload<'_>> {
  ensure_payload_codec(requested)?;
  let Some(tier) = tier_profile(requested) else {
    return Ok((CodecKind::Raw, Cow::Borrowed(raw)));
  };
  if raw.len() < COMPRESS_MIN_BYTES {
    return Ok((CodecKind::Raw, Cow::Borrowed(raw)));
  }
  let (actual, payload) = with_local_tier_codec(|inner| {
    let encoded = inner.encode_ref_with_policy(raw, tier, false, &FORMAT_CODEC_POLICY, None)?;
    Ok(match encoded.codec {
      CodecKind::Raw => (CodecKind::Raw, Cow::Borrowed(raw)),
      kind => (kind, Cow::Owned(encoded.payload.to_vec())),
    })
  })
  .map_err(codec_err)?;
  ensure_payload_codec(actual)?;
  Ok((actual, payload))
}

/// Decodes a compressed or raw payload while enforcing `raw_len <= max_raw_len` and exact length.
///
/// Returns `Cow::Borrowed(payload)` zero-copy when `codec` is [`CodecKind::Raw`].
pub fn decode_payload(
  codec: CodecKind,
  payload: &[u8],
  raw_len: usize,
  max_raw_len: usize,
) -> FormatResult<Cow<'_, [u8]>> {
  ensure_payload_codec(codec)?;
  if raw_len > max_raw_len {
    return Err(FormatErr::PayloadTooLarge {
      len: raw_len,
      limit: max_raw_len,
    });
  }
  if codec == CodecKind::Raw {
    if payload.len() != raw_len {
      return Err(FormatErr::InvalidBlock(Box::from(
        "raw payload length mismatch",
      )));
    }
    return Ok(Cow::Borrowed(payload));
  }
  let out = with_local_tier_codec(|inner| {
    let target_max = max_raw_len.max(1);
    let prev_max = inner.max_frame_raw_bytes();
    let prev_win = inner.max_window_log();
    let changed = target_max != prev_max || DEFAULT_MAX_WINDOW_LOG != prev_win;
    if changed {
      inner.set_limits(target_max, DEFAULT_MAX_WINDOW_LOG)?;
    }
    let mut out = Vec::new();
    let res = inner.decode_to_vec(codec, payload, raw_len, &mut out, None);
    if changed {
      let _ = inner.set_limits(prev_max, prev_win);
    }
    res?;
    Ok(out)
  })
  .map_err(codec_err)?;
  Ok(Cow::Owned(out))
}

pub(crate) fn checked_u32(len: usize) -> FormatResult<u32> {
  u32::try_from(len).map_err(|_| FormatErr::InvalidBlock(Box::from(EXCEEDS_U32)))
}
