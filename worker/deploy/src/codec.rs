//! Explicit chunk payload encoding with a 10 percent text compression threshold.

use crc32c_simd::crc32c;
use tier_codec::{
  CODEC_TAG_MASK, CodecKind, DefaultCodecPolicy, MIN_COMPRESS_INPUT_BYTES, TierProfile,
  pack_crc_frame, unpack_crc_frame,
};

use crate::manifest::{ChunkEncoding, ChunkKind, DeployErr, DeployResult, is_text_chunk};

const MAX_CHUNK_RAW_BYTES: usize = u32::MAX as usize;
const CHUNK_SAVING_BPS: u16 = 1_000;

/// Encodes one chunk payload, storing text verbatim unless compression saves at least 10 percent.
pub fn encode_chunk(
  data: &[u8],
  kind: impl Into<ChunkKind>,
) -> DeployResult<(Vec<u8>, ChunkEncoding)> {
  if !is_text_chunk(kind) || data.len() < MIN_COMPRESS_INPUT_BYTES {
    return Ok((data.to_vec(), ChunkEncoding::Identity));
  }
  let policy = DefaultCodecPolicy {
    max_frame_raw_bytes: MAX_CHUNK_RAW_BYTES,
    min_saving_bps: CHUNK_SAVING_BPS,
    ..DefaultCodecPolicy::new()
  };
  let frame = pack_crc_frame(&[], TierProfile::Hot, data, &policy, crc32c)
    .map_err(|err| DeployErr::Codec(format!("lz4 encode failed: {err}").into()))?;
  if (frame[0] & CODEC_TAG_MASK) == CodecKind::Raw.tag() {
    Ok((data.to_vec(), ChunkEncoding::Identity))
  } else {
    Ok((frame, ChunkEncoding::Lz4))
  }
}

/// Decodes one stored chunk payload according to its explicit single-byte encoding marker.
pub fn decode_chunk(raw: &[u8], encoding: ChunkEncoding) -> DeployResult<Vec<u8>> {
  match encoding {
    ChunkEncoding::Identity => Ok(raw.to_vec()),
    ChunkEncoding::Lz4 => unpack_crc_frame(&[], raw, MAX_CHUNK_RAW_BYTES, crc32c)
      .map_err(|err| DeployErr::Codec(format!("lz4 decode failed: {err}").into())),
  }
}
