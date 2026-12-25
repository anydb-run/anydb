//! Explicit chunk payload encoding with a 10 percent text compression threshold.

use anydb_spi_worker::WorkerChunkKind;
use crc32c_simd::crc32c;
use tier_codec::{TierProfile, pack_crc_frame, unpack_crc_frame};

use crate::manifest::{DeployErr, DeployResult, ENCODING_IDENTITY, ENCODING_LZ4, is_text_chunk};

const MAX_CHUNK_RAW_BYTES: usize = u32::MAX as usize;

/// Encodes one chunk payload, storing text verbatim unless compression saves at least 10 percent.
pub fn encode_chunk(data: &[u8], kind: WorkerChunkKind) -> DeployResult<(Vec<u8>, String)> {
  if !is_text_chunk(kind) || data.is_empty() {
    return Ok((data.to_vec(), String::from(ENCODING_IDENTITY)));
  }
  let frame = pack_crc_frame(&[], TierProfile::Hot, data, MAX_CHUNK_RAW_BYTES, crc32c)
    .map_err(|err| DeployErr::Codec(format!("lz4 encode failed: {err}").into()))?;
  let saving_enough = frame.len().saturating_mul(100) <= data.len().saturating_mul(90);
  if saving_enough {
    Ok((frame, String::from(ENCODING_LZ4)))
  } else {
    Ok((data.to_vec(), String::from(ENCODING_IDENTITY)))
  }
}

/// Decodes one stored chunk payload according to its explicit encoding marker.
pub fn decode_chunk(raw: &[u8], encoding: &str) -> DeployResult<Vec<u8>> {
  match encoding {
    "" | ENCODING_IDENTITY => Ok(raw.to_vec()),
    ENCODING_LZ4 => unpack_crc_frame(&[], raw, MAX_CHUNK_RAW_BYTES, crc32c)
      .map_err(|err| DeployErr::Codec(format!("lz4 decode failed: {err}").into())),
    other => Err(DeployErr::ChunkMismatch(
      format!("unsupported chunk encoding `{other}`").into(),
    )),
  }
}
