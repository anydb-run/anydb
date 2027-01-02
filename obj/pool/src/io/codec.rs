//! Chunk codec bridging, shard encoding, decompression, and stored CRC/length validation.

use anydb_spi_obj::{CodecKind, MAX_SMALL_OBJ_BYTE, ObjErr, ObjStore, PutCond};
use crc32c_simd::crc32c;
use tier_codec::DefaultCodecPolicy;

use crate::{
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  types::{ChunkMeta, PoolCodec},
};

anydb_spi_obj::define_tier_codec_map!(tier_codec::CodecKind, tier_codec::TierProfile);

pub(crate) fn shard_len_within_small_limit(codec: &PoolCodec, len: usize) -> bool {
  let profile = codec.profile();
  if profile.parity_cnt == 0 {
    len <= MAX_SMALL_OBJ_BYTE
  } else {
    profile.shard_len(len as u64) <= MAX_SMALL_OBJ_BYTE as u64
  }
}

pub(crate) fn unary_pack_chunk_limit(codec: &PoolCodec) -> usize {
  let profile = codec.profile();
  if profile.parity_cnt == 0 {
    return MAX_SMALL_OBJ_BYTE;
  }
  let stripe = (profile.stripe_byte as usize).max(1);
  let data_cnt = usize::from(profile.data_cnt).max(1);
  let stripe_shard = (stripe / data_cnt).max(1);
  let mut limit = (MAX_SMALL_OBJ_BYTE / stripe_shard).saturating_mul(stripe);
  while limit > stripe && profile.shard_len(limit as u64) > MAX_SMALL_OBJ_BYTE as u64 {
    limit -= stripe;
  }
  limit.max(stripe)
}

/// Chunk codec tag, entropy hint, stored length, stored CRC32C, and encoded shard buffers.
pub(super) type EncodedShardPlan = (CodecKind, bool, u32, u32, Vec<Vec<u8>>);

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  pub(super) fn encode_chunk_to_shards(
    &self,
    raw: &[u8],
    cond: &PutCond,
    pool_codec: &PoolCodec,
    precomputed_crc32c: Option<u32>,
  ) -> PoolResult<EncodedShardPlan> {
    if cond.codec == CodecKind::Raw {
      let stored_crc = precomputed_crc32c.unwrap_or_else(|| crc32c(raw));
      let shard_li = pool_codec.encode(raw)?;
      return Ok((
        CodecKind::Raw,
        cond.high_entropy_hint,
        raw.len() as u32,
        stored_crc,
        shard_li,
      ));
    }
    let tier = tier_profile_for_codec(cond.codec);
    let policy = DefaultCodecPolicy::new();
    let encoded = self.with_codec(|codec_ref| {
      let frame = codec_ref
        .encode_ref_with_policy(raw, tier, cond.high_entropy_hint, &policy, None)
        .map_err(|e| PoolErr::Obj(ObjErr::Backend(Box::from(e.to_string()))))?;
      let chunk_codec = from_tier_codec(frame.codec);
      let stored_crc = match precomputed_crc32c {
        Some(v) if chunk_codec == CodecKind::Raw => v,
        _ => crc32c(frame.payload),
      };
      let shard_li = pool_codec.encode(frame.payload)?;
      Ok((
        chunk_codec,
        frame.high_entropy_hint,
        frame.payload.len() as u32,
        stored_crc,
        shard_li,
      ))
    })?;
    Ok(encoded)
  }

  pub(crate) fn decode_chunk_owned(
    &self,
    chunk: ChunkMeta,
    stored: Vec<u8>,
  ) -> PoolResult<Vec<u8>> {
    verify_chunk_crc_and_raw_len(chunk, &stored, true)?;
    if chunk.codec == CodecKind::Raw {
      return Ok(stored);
    }
    self.with_codec(|codec_ref| {
      let mut out = Vec::new();
      codec_ref
        .decode_to_vec(
          to_tier_codec(chunk.codec),
          &stored,
          chunk.raw_len as usize,
          &mut out,
          None,
        )
        .map_err(|_| {
          PoolErr::Obj(ObjErr::Corrupt {
            expected: chunk.stored_crc32c,
            actual: 0,
          })
        })?;
      Ok(out)
    })
  }
}

pub(crate) fn verify_chunk_crc_and_raw_len(
  chunk: ChunkMeta,
  stored: &[u8],
  verify_stored_crc: bool,
) -> PoolResult<()> {
  if verify_stored_crc {
    let actual_crc = crc32c(stored);
    if actual_crc != chunk.stored_crc32c {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: chunk.stored_crc32c,
        actual: actual_crc,
      }));
    }
  }
  if chunk.codec == CodecKind::Raw && stored.len() != chunk.raw_len as usize {
    return Err(PoolErr::Obj(ObjErr::Corrupt {
      expected: chunk.raw_len,
      actual: stored.len() as u32,
    }));
  }
  Ok(())
}
