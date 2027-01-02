//! `AnyFrame v1` envelope helpers backed by [`LocalTierCodec`](crate::LocalTierCodec).

use anyframe::{
  ANYFRAME_HDR_LEN, AnyFrameHdr, ChecksumAlg, CompAlg, EncAlg, Error as FrameError, FrameSpec,
  INCOMPAT_CANONICAL_STRICT, INCOMPAT_COMPRESSED, decode_frame, encode_frame,
};
use crc32c_simd::Crc32cHasher;

use crate::{
  backend::select_codec_or_bypass,
  error::CodecError,
  frame::with_local_tier_codec,
  policy::{CodecKind, CodecPolicy, TierProfile},
};

const SUPPORTED_INCOMPAT: u16 = INCOMPAT_COMPRESSED | INCOMPAT_CANONICAL_STRICT;

#[inline]
const fn codec_to_comp_alg(codec: CodecKind) -> Result<CompAlg, CodecError> {
  match codec {
    CodecKind::Raw => Ok(CompAlg::Raw),
    CodecKind::Lz4Fast => Ok(CompAlg::Lz4),
    CodecKind::MzstdFrame => Ok(CompAlg::Zstd),
    CodecKind::MzstdSolidSubBlock => Err(CodecError::DictRequired(0)),
  }
}

#[inline]
const fn comp_alg_to_codec(alg: CompAlg) -> Result<CodecKind, CodecError> {
  match alg {
    CompAlg::Raw => Ok(CodecKind::Raw),
    CompAlg::Lz4 => Ok(CodecKind::Lz4Fast),
    CompAlg::Zstd => Ok(CodecKind::MzstdFrame),
    CompAlg::Fsst => Err(CodecError::UnknownCodecTag(alg.tag())),
  }
}

fn pack_raw_anyframe(
  magic: [u8; 4],
  format_ver: u16,
  payload: &[u8],
) -> Result<Vec<u8>, CodecError> {
  let spec = FrameSpec::raw(magic, format_ver);
  Ok(encode_frame(spec, payload)?)
}

/// Encodes `payload` under `policy` into a self-describing 24-byte-header `AnyFrame v1` envelope.
///
/// Compressed frames store `raw_len_le(4 B) || compressed_bytes` as the `AnyFrame` payload and
/// automatically fall back to `CompAlg::Raw` when compression fails to meet `policy` savings.
pub fn pack_anyframe<P: CodecPolicy>(
  magic: [u8; 4],
  format_ver: u16,
  tier: TierProfile,
  payload: &[u8],
  policy: &P,
) -> Result<Vec<u8>, CodecError> {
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
    Err(_high_entropy) => return pack_raw_anyframe(magic, format_ver, payload),
  };

  with_local_tier_codec(|codec| {
    let encoded = codec.encode_selected_ref(payload, tier, target, policy, None)?;
    let net_stored = encoded.payload.len().saturating_add(4);
    if encoded.codec == CodecKind::Raw || !policy.accepts_compressed(payload.len(), net_stored) {
      return pack_raw_anyframe(magic, format_ver, payload);
    }
    let comp_alg = codec_to_comp_alg(encoded.codec)?;
    let raw_len_bytes = raw_len.to_le_bytes();
    let frame_payload_len =
      u32::try_from(net_stored).map_err(|_| CodecError::Frame(FrameError::LengthOverflow))?;

    let mut hasher = Crc32cHasher::new();
    hasher.update(&raw_len_bytes);
    hasher.update(encoded.payload);
    let payload_crc = hasher.finalize();

    let spec = FrameSpec {
      magic,
      format_ver,
      checksum_alg: ChecksumAlg::Crc32c,
      comp_alg,
      enc_alg: EncAlg::None,
      ext_hdr_words: 0,
      compat_flags: 0,
      incompat_flags: INCOMPAT_COMPRESSED,
    };
    let hdr = AnyFrameHdr::from_spec(spec, frame_payload_len, payload_crc)?;
    let hdr_bytes = hdr.encode();

    let total_len = ANYFRAME_HDR_LEN
      .checked_add(net_stored)
      .ok_or(CodecError::OutputTooSmall)?;
    let mut out = Vec::with_capacity(total_len);
    out.extend_from_slice(&hdr_bytes);
    out.extend_from_slice(&raw_len_bytes);
    out.extend_from_slice(encoded.payload);
    Ok(out)
  })
}

/// Verifies an `AnyFrame v1` envelope in O(1) header order and decodes `(format_ver, payload)`.
pub fn unpack_anyframe(
  magic: [u8; 4],
  raw: &[u8],
  max_raw_bytes: usize,
) -> Result<(u16, Vec<u8>), CodecError> {
  let max_wire_payload = max_raw_bytes.saturating_add(4);
  let frame = match decode_frame(raw, Some(magic), SUPPORTED_INCOMPAT, max_wire_payload) {
    Ok(frame) => frame,
    Err(FrameError::PayloadTooLarge { len, .. }) => {
      return Err(CodecError::RawLenExceeded {
        raw_len: len as usize,
        max_raw_bytes,
      });
    }
    Err(err) => return Err(CodecError::Frame(err)),
  };

  let comp = frame.hdr.comp_alg()?;
  let kind = comp_alg_to_codec(comp)?;
  if kind == CodecKind::Raw {
    if frame.payload.len() > max_raw_bytes {
      return Err(CodecError::RawLenExceeded {
        raw_len: frame.payload.len(),
        max_raw_bytes,
      });
    }
    return Ok((frame.hdr.format_ver, frame.payload.to_vec()));
  }

  let (len_bytes, comp_body) = frame
    .payload
    .split_at_checked(4)
    .ok_or(CodecError::CorruptInput)?;
  let len_arr: [u8; 4] = len_bytes.try_into().map_err(|_| CodecError::CorruptInput)?;
  let raw_len = u32::from_le_bytes(len_arr) as usize;
  if raw_len > max_raw_bytes {
    return Err(CodecError::RawLenExceeded {
      raw_len,
      max_raw_bytes,
    });
  }

  let mut out = Vec::new();
  with_local_tier_codec(|codec| {
    let prev_max = codec.max_frame_raw_bytes();
    let prev_win = codec.max_window_log();
    let changed = max_raw_bytes > 0 && max_raw_bytes != prev_max;
    if changed {
      codec.set_limits(max_raw_bytes, prev_win)?;
    }
    let res = codec.decode_to_vec(kind, comp_body, raw_len, &mut out, None);
    if changed
      && let Err(restore_err) = codec.set_limits(prev_max, prev_win)
      && res.is_ok()
    {
      return Err(restore_err);
    }
    res
  })?;
  Ok((frame.hdr.format_ver, out))
}

/// Verifies an `AnyFrame v1` envelope matching `expected_ver` and decodes its payload.
pub fn unpack_anyframe_exact(
  magic: [u8; 4],
  expected_ver: u16,
  raw: &[u8],
  max_raw_bytes: usize,
) -> Result<Vec<u8>, CodecError> {
  let (ver, out) = unpack_anyframe(magic, raw, max_raw_bytes)?;
  if ver != expected_ver {
    return Err(CodecError::CorruptInput);
  }
  Ok(out)
}
