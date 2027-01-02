//! Explicit chunk payload encoding with a 10 percent text compression threshold over `AnyFrame v1`.

use tier_codec::{
  CodecError, DefaultCodecPolicy, MIN_COMPRESS_INPUT_BYTES, TierProfile, pack_anyframe,
  unpack_anyframe_exact,
};

use crate::manifest::{ChunkEncoding, ChunkKind, DeployErr, DeployResult, is_text_chunk};

const MAX_CHUNK_RAW_BYTES: usize = 64 * 1024 * 1024;
const MAX_CHUNK_RAW_BYTES_U64: u64 = 64 * 1024 * 1024;
const CHUNK_SAVING_BPS: u16 = 1_000;
const CHUNK_FRAME_MAGIC: [u8; 4] = *b"AWCK";
const CHUNK_FRAME_VER: u16 = 1;
// Byte 6 in `AnyFrameHdr` packs `(checksum_alg << 4) | comp_alg` (`0` = `CompAlg::Raw`).
const ANYFRAME_COMP_BYTE_IDX: usize = 6;
const ANYFRAME_COMP_ALG_MASK: u8 = 0x0F;

// Single compile-time policy: the whole 10 percent saving gate lives inside tier_codec.
const CHUNK_CODEC_POLICY: DefaultCodecPolicy = DefaultCodecPolicy {
  max_frame_raw_bytes: MAX_CHUNK_RAW_BYTES,
  min_saving_bps: CHUNK_SAVING_BPS,
  ..DefaultCodecPolicy::new()
};

/// Encodes one chunk payload into an `AnyFrame v1` envelope, storing text verbatim unless
/// compression saves at least 10 percent.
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
  let frame = pack_anyframe(
    CHUNK_FRAME_MAGIC,
    CHUNK_FRAME_VER,
    TierProfile::Hot,
    data,
    &CHUNK_CODEC_POLICY,
  )
  .map_err(|err| DeployErr::Codec(format!("lz4 encode failed: {err}").into()))?;
  let is_raw = frame
    .get(ANYFRAME_COMP_BYTE_IDX)
    .is_none_or(|b| (b & ANYFRAME_COMP_ALG_MASK) == 0);
  if is_raw {
    Ok((data.to_vec(), ChunkEncoding::Identity))
  } else {
    Ok((frame, ChunkEncoding::Lz4))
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
      let out = unpack_anyframe_exact(CHUNK_FRAME_MAGIC, CHUNK_FRAME_VER, raw, expected_usize)
        .map_err(|err| match err {
          CodecError::RawLenExceeded { raw_len, .. } => DeployErr::ChunkMismatch(
            format!("lz4 header size {raw_len} mismatches expected {expected_len}").into(),
          ),
          other => DeployErr::Codec(format!("lz4 decode failed: {other}").into()),
        })?;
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
