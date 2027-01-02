//! Explicit chunk payload encoding with a 10 percent text compression threshold.

use crc32c_simd::crc32c;
use tier_codec::{
  CODEC_TAG_MASK, CodecKind, CodecPolicy, DefaultCodecPolicy, MIN_COMPRESS_INPUT_BYTES,
  TierProfile, unpack_crc_frame, with_local_tier_codec,
};

use crate::manifest::{ChunkEncoding, ChunkKind, DeployErr, DeployResult, is_text_chunk};

const MAX_CHUNK_RAW_BYTES: usize = 64 * 1024 * 1024;
const MAX_CHUNK_RAW_BYTES_U64: u64 = 64 * 1024 * 1024;
const CHUNK_SAVING_BPS: u16 = 1_000;
// Empty-magic compressed frame overhead: tag(1B) || raw_len_le(4B) || crc_le(4B).
const CHUNK_FRAME_OVERHEAD: usize = 1 + 4 + 4;

// Single compile-time policy: the whole 10 percent saving gate lives inside tier_codec.
const CHUNK_CODEC_POLICY: DefaultCodecPolicy = DefaultCodecPolicy {
  max_frame_raw_bytes: MAX_CHUNK_RAW_BYTES,
  min_saving_bps: CHUNK_SAVING_BPS,
  ..DefaultCodecPolicy::new()
};

/// Encodes one chunk payload, storing text verbatim unless compression saves at least 10 percent.
pub fn encode_chunk(
  data: &[u8],
  kind: impl Into<ChunkKind>,
) -> DeployResult<(Vec<u8>, ChunkEncoding)> {
  if data.len() > MAX_CHUNK_RAW_BYTES {
    return Err(DeployErr::Codec(
      format!(
        "chunk raw length {} exceeds {MAX_CHUNK_RAW_BYTES}",
        data.len()
      )
      .into(),
    ));
  }
  if !is_text_chunk(kind) || data.len() < MIN_COMPRESS_INPUT_BYTES {
    return Ok((data.to_vec(), ChunkEncoding::Identity));
  }
  let raw_len = u32::try_from(data.len()).map_err(|_| {
    DeployErr::Codec(
      format!(
        "chunk raw length {} exceeds {MAX_CHUNK_RAW_BYTES}",
        data.len()
      )
      .into(),
    )
  })?;
  let frame = with_local_tier_codec(|codec| {
    let encoded =
      codec.encode_ref_with_policy(data, TierProfile::Hot, false, &CHUNK_CODEC_POLICY, None)?;
    let Some(total_len) = encoded.payload.len().checked_add(CHUNK_FRAME_OVERHEAD) else {
      return Ok(None);
    };
    if encoded.codec == CodecKind::Raw
      || !CHUNK_CODEC_POLICY.accepts_compressed(data.len(), total_len)
    {
      return Ok(None);
    }
    let mut out = Vec::with_capacity(total_len);
    out.push(encoded.codec.tag() & CODEC_TAG_MASK);
    out.extend_from_slice(&raw_len.to_le_bytes());
    out.extend_from_slice(encoded.payload);
    let sum = crc32c(&out);
    out.extend_from_slice(&sum.to_le_bytes());
    Ok(Some(out))
  })
  .map_err(|err| DeployErr::Codec(format!("lz4 encode failed: {err}").into()))?;
  match frame {
    Some(frame) => Ok((frame, ChunkEncoding::Lz4)),
    None => Ok((data.to_vec(), ChunkEncoding::Identity)),
  }
}

/// Decodes one stored chunk payload while enforcing `expected_len <= MAX_CHUNK_RAW_BYTES` before allocating.
pub fn decode_chunk(
  raw: &[u8],
  encoding: ChunkEncoding,
  expected_len: u64,
) -> DeployResult<Vec<u8>> {
  if expected_len > MAX_CHUNK_RAW_BYTES_U64 {
    return Err(DeployErr::ChunkMismatch(
      format!("chunk declared size {expected_len} exceeds {MAX_CHUNK_RAW_BYTES}").into(),
    ));
  }
  let expected_usize = usize::try_from(expected_len)
    .map_err(|_| DeployErr::ChunkMismatch(Box::from("chunk size overflows usize")))?;
  match encoding {
    ChunkEncoding::Identity => {
      if raw.len() != expected_usize {
        return Err(DeployErr::ChunkMismatch(
          format!(
            "identity chunk size mismatch: got {}, expected {expected_len}",
            raw.len()
          )
          .into(),
        ));
      }
      Ok(raw.to_vec())
    }
    ChunkEncoding::Lz4 => {
      if let Some(len_bytes) = raw.get(1..5)
        && let Ok(arr) = <[u8; 4]>::try_from(len_bytes)
      {
        let frame_raw_len = u64::from(u32::from_le_bytes(arr));
        if frame_raw_len != expected_len {
          return Err(DeployErr::ChunkMismatch(
            format!("lz4 header size {frame_raw_len} mismatches expected {expected_len}").into(),
          ));
        }
      }
      let out = unpack_crc_frame(&[], raw, expected_usize, crc32c)
        .map_err(|err| DeployErr::Codec(format!("lz4 decode failed: {err}").into()))?;
      if out.len() != expected_usize {
        return Err(DeployErr::ChunkMismatch(
          format!(
            "decoded lz4 chunk size mismatch: got {}, expected {expected_len}",
            out.len()
          )
          .into(),
        ));
      }
      Ok(out)
    }
  }
}
