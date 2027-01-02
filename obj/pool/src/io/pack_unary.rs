//! Bounded-buffer unary pack chunking and pre-encoded shard dispatch for non-streaming stores.

use core::hash::Hasher;
use std::rc::Rc;

use anydb_spi_obj::{
  Checksum, ChecksumAlg, ChecksumHasher, CodecKind, DEFAULT_CHUNK_BYTE, ObjErr, ObjKey, ObjMeta,
  ObjStore, PutCond,
};
use crc32c_simd::Crc32cHasher;
use ihash::IHasher;

use super::{
  CasCommitInput, ChunkWriteReq, LocalShardPool, PreparedCasWrite, ShardSlab,
  codec::unary_pack_chunk_limit,
};
use crate::{
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  gc::UnpublishedExtentGuard,
  types::{ChunkMeta, PoolCodec, chunk_limit_for_profile},
};

pub(crate) struct PreencodedPackCommit {
  pub(crate) orig_len: u64,
  pub(crate) needle_bytes: u64,
  pub(crate) checksum: Checksum,
  pub(crate) stored_crc32c: u32,
  pub(crate) content_digest: [u8; 16],
  pub(crate) shard_slab: ShardSlab,
}

/// Encodes packed volume bytes stripe-by-stripe directly into a single contiguous
/// [`ShardSlab`] backed by [`LocalShardPool`] when `shard_len <= MAX_SMALL_OBJ_BYTE`.
pub(crate) struct ShardSliceEncoder {
  codec: PoolCodec,
  batch_cap: usize,
  total_len: usize,
  total_slots: usize,
  shard_cap: usize,
  shard_written: usize,
  batch_buf: Vec<u8>,
  slab_buf: Vec<u8>,
  checksum_hasher: ChecksumHasher,
  crc32c_hasher: Crc32cHasher,
  digest_hasher: IHasher,
}

impl ShardSliceEncoder {
  pub(crate) fn new(
    codec: &PoolCodec,
    total_len: usize,
    alg: ChecksumAlg,
    pool: &LocalShardPool,
  ) -> PoolResult<Self> {
    let profile = codec.profile();
    let total_slots = profile.total_cnt();
    let shard_cap = if profile.parity_cnt == 0 {
      total_len
    } else {
      usize::try_from(profile.shard_len(total_len as u64)).map_err(|_| {
        PoolErr::Obj(ObjErr::PayloadTooLarge {
          limit: usize::MAX,
          actual: total_len,
        })
      })?
    };
    let slab_total = total_slots.checked_mul(shard_cap).ok_or({
      PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: usize::MAX,
        actual: total_len,
      })
    })?;
    let stripe_len = profile.stripe_byte.max(1) as usize;
    let batch_cap = (DEFAULT_CHUNK_BYTE / stripe_len).max(1) * stripe_len;
    let mut slab_buf = pool.acquire(slab_total);
    slab_buf.resize(slab_total, 0);
    Ok(Self {
      codec: codec.clone(),
      batch_cap,
      total_len,
      total_slots,
      shard_cap,
      shard_written: 0,
      batch_buf: Vec::with_capacity(batch_cap.min(total_len.max(1))),
      slab_buf,
      checksum_hasher: ChecksumHasher::new(alg),
      crc32c_hasher: Crc32cHasher::new(),
      digest_hasher: IHasher::new(),
    })
  }

  fn flush_batch(&mut self) -> PoolResult<()> {
    let encoded = self.codec.encode(&self.batch_buf)?;
    self.batch_buf.clear();
    let batch_shard_len = encoded.first().map_or(0, Vec::len);
    let next_written = self
      .shard_written
      .checked_add(batch_shard_len)
      .ok_or_else(|| PoolErr::Obj(ObjErr::Backend("pack shard length overflow".into())))?;
    if encoded.len() != self.total_slots || next_written > self.shard_cap {
      return Err(PoolErr::Obj(ObjErr::Backend(
        "pack encoded batch exceeded planned contiguous shard slab".into(),
      )));
    }
    for (slot, src) in encoded.iter().enumerate() {
      if src.len() != batch_shard_len {
        return Err(PoolErr::Obj(ObjErr::Backend(
          "pack encoded shard length mismatch".into(),
        )));
      }
      let dst_start = slot * self.shard_cap + self.shard_written;
      self.slab_buf[dst_start..dst_start + batch_shard_len].copy_from_slice(src);
    }
    self.shard_written = next_written;
    Ok(())
  }

  pub(crate) fn push(&mut self, mut bytes: &[u8]) -> PoolResult<()> {
    if bytes.is_empty() {
      return Ok(());
    }
    self.checksum_hasher.update(bytes);
    self.crc32c_hasher.update(bytes);
    self.digest_hasher.write(bytes);
    while !bytes.is_empty() {
      let room = self.batch_cap - self.batch_buf.len();
      let take = bytes.len().min(room);
      self.batch_buf.extend_from_slice(&bytes[..take]);
      bytes = &bytes[take..];
      if self.batch_buf.len() == self.batch_cap {
        self.flush_batch()?;
      }
    }
    Ok(())
  }

  pub(crate) fn finish(mut self) -> PoolResult<(Checksum, u32, [u8; 16], ShardSlab)> {
    if !self.batch_buf.is_empty() || self.total_len == 0 {
      self.flush_batch()?;
    }
    let content_digest = self.digest_hasher.finish_u128().to_le_bytes();
    let slab = ShardSlab::from_contiguous(self.slab_buf, self.total_slots, self.shard_cap);
    Ok((
      self.checksum_hasher.finalize(),
      self.crc32c_hasher.finalize(),
      content_digest,
      slab,
    ))
  }
}

/// Bounded-buffer unary chunk writer for `ObjStore`-only backends without `ObjStreamStore`.
pub(crate) struct UnaryPackChunkWriter<'a, B> {
  key: &'a ObjKey,
  prep: PreparedCasWrite<B>,
  cond: PutCond,
  chunk_limit: usize,
  chunk_buf: Vec<u8>,
  chunk_metas: Vec<ChunkMeta>,
  orig_len: u64,
  checksum_hasher: ChecksumHasher,
  digest_hasher: IHasher,
  any_partial_write: bool,
  any_abandoned_inflight: bool,
  attempted: u32,
  gc_guard: Option<UnpublishedExtentGuard>,
}

impl<'a, B: ObjStore + Clone + 'static> UnaryPackChunkWriter<'a, B> {
  pub(crate) fn new(
    key: &'a ObjKey,
    prep: PreparedCasWrite<B>,
    cond: PutCond,
    alg: ChecksumAlg,
  ) -> Self {
    let profile = prep.target.codec.profile();
    let chunk_limit = unary_pack_chunk_limit(&prep.target.codec)
      .min(chunk_limit_for_profile(profile, cond.stream_class));
    Self {
      key,
      prep,
      cond,
      chunk_limit,
      chunk_buf: Vec::with_capacity(chunk_limit),
      chunk_metas: Vec::new(),
      orig_len: 0,
      checksum_hasher: ChecksumHasher::new(alg),
      digest_hasher: IHasher::new(),
      any_partial_write: false,
      any_abandoned_inflight: false,
      attempted: 0,
      gc_guard: None,
    }
  }

  async fn flush_chunk<M: ObjStore + Clone + 'static>(
    &mut self,
    cluster: &PoolCluster<B, M>,
  ) -> PoolResult<()> {
    self.attempted = self
      .attempted
      .checked_add(1)
      .ok_or_else(|| PoolErr::Obj(ObjErr::InvalidArg("chunk count overflow".into())))?;
    let tail_cancel = Rc::clone(&self.prep.tail_cancel);
    let guard = self.gc_guard.get_or_insert_with(|| {
      let mut g = cluster.new_unpublished_guard(
        self.key,
        self.prep.target.pool_id,
        self.prep.target.set_id,
        self.prep.new_ver,
      );
      g.attach_tail_cancel(tail_cancel);
      g
    });
    guard.record_chunk(self.attempted);
    let res = cluster
      .write_chunk_shards(
        self.key,
        &self.prep,
        ChunkWriteReq {
          chunk_idx: self.chunk_metas.len(),
          raw_chunk: &self.chunk_buf,
          cond: &self.cond,
          precomputed_crc32c: None,
        },
      )
      .await;
    self.chunk_buf.clear();
    match res {
      Ok(out) => {
        self.any_partial_write |= !out.all_written;
        self.any_abandoned_inflight |= out.abandoned_inflight;
        self.chunk_metas.push(out.meta);
        Ok(())
      }
      Err((err, abandoned)) => {
        self.any_abandoned_inflight |= abandoned || self.attempted > 1;
        Err(err)
      }
    }
  }

  pub(crate) async fn write_all<M: ObjStore + Clone + 'static>(
    &mut self,
    cluster: &PoolCluster<B, M>,
    mut data: &[u8],
  ) -> PoolResult<()> {
    while !data.is_empty() {
      let room = self.chunk_limit - self.chunk_buf.len();
      let take = data.len().min(room);
      self.chunk_buf.extend_from_slice(&data[..take]);
      self.checksum_hasher.update(&data[..take]);
      self.digest_hasher.write(&data[..take]);
      self.orig_len = self.orig_len.saturating_add(take as u64);
      data = &data[take..];
      if self.chunk_buf.len() == self.chunk_limit {
        self.flush_chunk(cluster).await?;
      }
    }
    Ok(())
  }

  pub(crate) async fn abort_with_gc<M: ObjStore + Clone + 'static>(
    mut self,
    cluster: &PoolCluster<B, M>,
    err: PoolErr,
  ) -> PoolErr {
    if self.attempted > 0 {
      let mut guard = self.gc_guard.take().unwrap_or_else(|| {
        let mut g = cluster.new_unpublished_guard(
          self.key,
          self.prep.target.pool_id,
          self.prep.target.set_id,
          self.prep.new_ver,
        );
        g.attach_tail_cancel(Rc::clone(&self.prep.tail_cancel));
        g
      });
      guard.record_chunk(self.attempted);
      return cluster
        .settle_unpublished_guard(&mut guard, self.any_abandoned_inflight, err)
        .await;
    }
    err
  }

  pub(crate) async fn finish_and_commit<M: ObjStore + Clone + 'static>(
    mut self,
    cluster: &PoolCluster<B, M>,
    needle_bytes: u64,
  ) -> PoolResult<ObjMeta> {
    if (!self.chunk_buf.is_empty() || self.orig_len == 0)
      && let Err(err) = self.flush_chunk(cluster).await
    {
      return Err(self.abort_with_gc(cluster, err).await);
    }
    let checksum = self.checksum_hasher.finalize();
    let content_digest = self.digest_hasher.finish_u128().to_le_bytes();
    let obj_high_entropy = self.cond.high_entropy_hint;
    let etag = u64::from_le_bytes([
      content_digest[0],
      content_digest[1],
      content_digest[2],
      content_digest[3],
      content_digest[4],
      content_digest[5],
      content_digest[6],
      content_digest[7],
    ]) ^ self.prep.new_ver;
    let tail_cancel = Rc::clone(&self.prep.tail_cancel);
    let gc_guard = self
      .gc_guard
      .take()
      .unwrap_or_else(|| cluster.new_noop_gc_guard(self.key));
    let meta = cluster
      .commit_cas_entry(
        self.key,
        CasCommitInput {
          cond: self.cond,
          base: self.prep.base,
          slot: self.prep.slot,
          target: self.prep.target,
          orig_len: self.orig_len,
          etag,
          content_digest,
          checksum,
          epoch: self.prep.epoch,
          new_ver: self.prep.new_ver,
          obj_codec: CodecKind::Raw,
          obj_high_entropy,
          chunks: self.chunk_metas,
          pack_needle_bytes: Some(needle_bytes),
          inline_data: None,
          abandoned_inflight: self.any_abandoned_inflight,
        },
        gc_guard,
      )
      .await?;
    if self.any_partial_write || tail_cancel.has_failed() {
      cluster.enqueue_repair_durable_or_mem(self.key).await;
    }
    Ok(meta)
  }
}

impl<B: ObjStore + Clone + 'static, M: ObjStore + Clone + 'static> PoolCluster<B, M> {
  pub(crate) async fn write_preencoded_pack_shards(
    &self,
    key: &ObjKey,
    mut cond: PutCond,
    prep: PreparedCasWrite<B>,
    pack: PreencodedPackCommit,
  ) -> PoolResult<ObjMeta> {
    cond.codec = CodecKind::Raw;
    let raw_len = u32::try_from(pack.orig_len).map_err(|_| {
      PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: u32::MAX as usize,
        actual: pack.orig_len as usize,
      })
    })?;
    let shard_cond = PutCond::if_absent()
      .with_codec(CodecKind::Raw)
      .with_high_entropy_hint(cond.high_entropy_hint)
      .with_stream_class(cond.stream_class);
    let mut gc_guard =
      self.new_unpublished_guard(key, prep.target.pool_id, prep.target.set_id, prep.new_ver);
    gc_guard.attach_tail_cancel(Rc::clone(&prep.tail_cancel));
    gc_guard.record_chunk(1);
    let slab = pack.shard_slab;
    let (all_written, _margin, abandoned_inflight) = match self
      .dispatch_shard_slab(key, &prep, 0, slab, shard_cond)
      .await
    {
      Ok(res) => res,
      Err((err, abandoned)) => {
        return Err(
          self
            .settle_unpublished_guard(&mut gc_guard, abandoned, err)
            .await,
        );
      }
    };
    let obj_high_entropy = cond.high_entropy_hint;
    let etag = u64::from_le_bytes([
      pack.content_digest[0],
      pack.content_digest[1],
      pack.content_digest[2],
      pack.content_digest[3],
      pack.content_digest[4],
      pack.content_digest[5],
      pack.content_digest[6],
      pack.content_digest[7],
    ]) ^ prep.new_ver;
    let tail_cancel = Rc::clone(&prep.tail_cancel);
    let meta = self
      .commit_cas_entry(
        key,
        CasCommitInput {
          cond,
          base: prep.base,
          slot: prep.slot,
          target: prep.target,
          orig_len: pack.orig_len,
          etag,
          content_digest: pack.content_digest,
          checksum: pack.checksum,
          epoch: prep.epoch,
          new_ver: prep.new_ver,
          obj_codec: CodecKind::Raw,
          obj_high_entropy,
          chunks: vec![ChunkMeta {
            raw_len,
            stored_len: raw_len,
            stored_crc32c: pack.stored_crc32c,
            codec: CodecKind::Raw,
            high_entropy_hint: obj_high_entropy,
            tier_id: 0,
            dict_id: 0,
          }],
          pack_needle_bytes: Some(pack.needle_bytes),
          inline_data: None,
          abandoned_inflight,
        },
        gc_guard,
      )
      .await?;
    if !all_written || tail_cancel.has_failed() {
      self.enqueue_repair_durable_or_mem(key).await;
    }
    Ok(meta)
  }
}
