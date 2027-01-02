//! Bounded-buffer unary pack chunking and pre-encoded shard dispatch for non-streaming stores.

use std::rc::Rc;

use anydb_spi_obj::{
  Checksum, ChecksumAlg, ChecksumHasher, CodecKind, DEFAULT_CHUNK_BYTE, ObjErr, ObjKey, ObjMeta,
  ObjStore, PutCond,
};
use crc32c_simd::Crc32cHasher;

use super::{
  CasCommitInput, ChunkWriteReq, PreparedCasWrite, codec::unary_pack_chunk_limit,
  write::ShardDispatchBatch,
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
  pub(crate) shard_li: Vec<Vec<u8>>,
}

/// Encodes packed volume bytes stripe-by-stripe directly into `K + M` shard buffers when
/// `shard_len <= MAX_SMALL_OBJ_BYTE`, avoiding an intermediate full-volume `Vec<u8>`.
pub(crate) struct ShardSliceEncoder {
  codec: PoolCodec,
  batch_cap: usize,
  total_len: usize,
  batch_buf: Vec<u8>,
  shard_vecs: Vec<Vec<u8>>,
  checksum_hasher: ChecksumHasher,
  crc32c_hasher: Crc32cHasher,
}

impl ShardSliceEncoder {
  pub(crate) fn new(codec: &PoolCodec, total_len: usize, alg: ChecksumAlg) -> Self {
    let profile = codec.profile();
    let total_slots = profile.total_cnt();
    let shard_cap = if profile.parity_cnt == 0 {
      total_len
    } else {
      profile.shard_len(total_len as u64) as usize
    };
    let stripe_len = profile.stripe_byte.max(1) as usize;
    let batch_cap = (DEFAULT_CHUNK_BYTE / stripe_len).max(1) * stripe_len;
    let shard_vecs = (0..total_slots)
      .map(|_| Vec::with_capacity(shard_cap))
      .collect();
    Self {
      codec: codec.clone(),
      batch_cap,
      total_len,
      batch_buf: Vec::with_capacity(batch_cap.min(total_len.max(1))),
      shard_vecs,
      checksum_hasher: ChecksumHasher::new(alg),
      crc32c_hasher: Crc32cHasher::new(),
    }
  }

  pub(crate) fn push(&mut self, mut bytes: &[u8]) -> PoolResult<()> {
    if bytes.is_empty() {
      return Ok(());
    }
    self.checksum_hasher.update(bytes);
    self.crc32c_hasher.update(bytes);
    while !bytes.is_empty() {
      let room = self.batch_cap - self.batch_buf.len();
      let take = bytes.len().min(room);
      self.batch_buf.extend_from_slice(&bytes[..take]);
      bytes = &bytes[take..];
      if self.batch_buf.len() == self.batch_cap {
        let encoded = self.codec.encode(&self.batch_buf)?;
        self.batch_buf.clear();
        for (dst, src) in self.shard_vecs.iter_mut().zip(encoded) {
          dst.extend_from_slice(&src);
        }
      }
    }
    Ok(())
  }

  pub(crate) fn finish(self) -> PoolResult<(Checksum, u32, Vec<Vec<u8>>)> {
    let mut shard_vecs = self.shard_vecs;
    if !self.batch_buf.is_empty() || self.total_len == 0 {
      let encoded = self.codec.encode(&self.batch_buf)?;
      for (dst, src) in shard_vecs.iter_mut().zip(encoded) {
        dst.extend_from_slice(&src);
      }
    }
    Ok((
      self.checksum_hasher.finalize(),
      self.crc32c_hasher.finalize(),
      shard_vecs,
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
      .write_chunk_shards_margin_pool(
        self.key,
        &self.prep,
        ChunkWriteReq {
          chunk_idx: self.chunk_metas.len(),
          raw_chunk: &self.chunk_buf,
          cond: &self.cond,
          precomputed_crc32c: None,
        },
        PoolCluster::<B, M>::put_shard,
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
    let obj_high_entropy = self.cond.high_entropy_hint;
    let etag = u64::from(checksum.value).rotate_left(32) ^ self.orig_len ^ self.prep.new_ver;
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
    let (all_written, _margin, abandoned_inflight) = match self
      .dispatch_shard_bufs(
        key,
        &prep,
        ShardDispatchBatch {
          chunk_idx: 0,
          shard_li: pack.shard_li,
          shard_cond,
        },
        Self::put_shard,
      )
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
    let etag = u64::from(pack.checksum.value).rotate_left(32) ^ pack.orig_len ^ prep.new_ver;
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
