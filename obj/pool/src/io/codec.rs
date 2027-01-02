//! Chunk codec bridging, shard encoding, decompression, and stored CRC/length validation.

use anydb_spi_obj::{CodecKind, MAX_SMALL_OBJ_BYTE, ObjErr, ObjStore, PutCond};
use crc32c_simd::crc32c;
use tier_codec::DefaultCodecPolicy;

use super::pipeline::{LocalShardPool, ShardSlab};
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
/// Contiguous shard-slab variant of [`EncodedShardPlan`] avoiding per-shard allocations on bypass.
pub(super) type EncodedSlabPlan = (CodecKind, bool, u32, u32, ShardSlab);

impl PoolCodec {
  pub(crate) fn encode_slab(&self, data: &[u8], pool: &LocalShardPool) -> PoolResult<ShardSlab> {
    match self {
      Self::Direct { .. } => {
        let mut buf = pool.acquire(data.len());
        buf.extend_from_slice(data);
        Ok(ShardSlab::from_contiguous(buf, 1, data.len()))
      }
      Self::Ec(codec) => Ok(ShardSlab::from_split(codec.encode(data)?)),
    }
  }
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  pub(super) fn encode_chunk_to_slab(
    &self,
    raw: &[u8],
    cond: &PutCond,
    pool_codec: &PoolCodec,
    precomputed_crc32c: Option<u32>,
  ) -> PoolResult<EncodedSlabPlan> {
    let pool = &self.state.borrow().shard_pool;
    if cond.codec == CodecKind::Raw {
      let stored_crc = precomputed_crc32c.unwrap_or_else(|| crc32c(raw));
      let slab = pool_codec.encode_slab(raw, pool)?;
      return Ok((
        CodecKind::Raw,
        cond.high_entropy_hint,
        raw.len() as u32,
        stored_crc,
        slab,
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
      let slab = pool_codec.encode_slab(frame.payload, pool)?;
      Ok((
        chunk_codec,
        frame.high_entropy_hint,
        frame.payload.len() as u32,
        stored_crc,
        slab,
      ))
    })?;
    Ok(encoded)
  }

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
