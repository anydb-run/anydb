//! Streaming cross-pool rebalance staging primitive reusing `PoolCluster` CAS relocation.

use core::{future::Future, hash::Hasher};
use std::rc::Rc;

use anydb_spi_obj::{
  ChecksumAlg, ChecksumHasher, CodecKind, ObjErr, ObjMeta, ObjResult, ObjStore, PutMatch,
  StreamPutInit,
};
use anydb_spi_type::{Epoch, PoolId};
use ihash::IHasher;

use super::StagedPoolObj;
use crate::{
  cluster::PoolCluster,
  commit::CatalogBase,
  error::{PoolErr, PoolResult},
  io::{ChunkWriteReq, loc_to_meta},
  types::{ChunkMeta, MAX_INLINE_ITEM_BYTES, ObjLocator, chunk_limit_for_profile},
};

impl<B: ObjStore + Clone + 'static, M: ObjStore + Clone + 'static> PoolCluster<B, M> {
  /// Streams a migrated copy of `init.key` onto an active pool other than `exclude_pool_id`
  /// without updating the live catalog entry; finalize with [`Self::commit_relocate_cas`] or
  /// abort with [`Self::discard_staged_relocate`].
  pub async fn stage_relocate_put_stream<F, Fut>(
    &self,
    init: StreamPutInit,
    exclude_pool_id: PoolId,
    preferred_pool_id: Option<PoolId>,
    mut next_chunk: F,
  ) -> PoolResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    init.validate()?;
    let target = match self.select_relocate_target(exclude_pool_id, preferred_pool_id) {
      Ok(target) => target,
      Err(err @ (PoolErr::UnknownPool(_) | PoolErr::NoWritablePool)) => {
        if self.sync_persisted_topo_if_configured().await?.is_some() {
          self.select_relocate_target(exclude_pool_id, preferred_pool_id)?
        } else {
          return Err(err);
        }
      }
      Err(err) => return Err(err),
    };
    let existing = self.load_latest_entry_with_meta_ver(&init.key).await?;
    let existing_epoch = existing.as_ref().map_or(Epoch(0), |(e, _)| e.loc.epoch);
    let slot = self
      .state
      .borrow()
      .key_locks
      .slot(Rc::<str>::from(init.key.as_str()));
    let prep = self
      .build_prepared_write(
        existing_epoch,
        CatalogBase::new(existing, PutMatch::Overwrite)?,
        slot,
        target,
      )
      .await?;

    let chunk_limit = chunk_limit_for_profile(prep.target.codec.profile(), init.cond.stream_class);
    let write_pin = self.pin_extent(
      &init.key,
      prep.target.pool_id,
      prep.target.set_id,
      prep.new_ver,
    );
    let mut gc_guard = self.new_unpublished_guard(
      &init.key,
      prep.target.pool_id,
      prep.target.set_id,
      prep.new_ver,
    );
    gc_guard.attach_tail_cancel(Rc::clone(&prep.tail_cancel));

    let mut chunk_metas: Vec<ChunkMeta> = Vec::new();
    let mut any_compressed_codec = None;
    let mut all_high_entropy = true;
    let mut any_partial_write = false;
    let mut any_abandoned_inflight = false;
    let mut attempted = 0_u32;

    let staged = async {
      let mut write = async |raw_chunk: &[u8], precomputed_crc32c| -> PoolResult<()> {
        // Count failed chunk writes too: a subset of drives may already have accepted shards.
        attempted = attempted
          .checked_add(1)
          .ok_or_else(|| PoolErr::Obj(ObjErr::InvalidArg("chunk count overflow".into())))?;
        gc_guard.record_chunk(attempted);
        let out = match self
          .write_chunk_shards(
            &init.key,
            &prep,
            ChunkWriteReq {
              chunk_idx: chunk_metas.len(),
              raw_chunk,
              cond: &init.cond,
              precomputed_crc32c,
            },
          )
          .await
        {
          Ok(out) => out,
          Err((err, abandoned)) => {
            any_abandoned_inflight |= abandoned;
            return Err(err);
          }
        };
        any_partial_write |= !out.all_written;
        any_abandoned_inflight |= out.abandoned_inflight;
        all_high_entropy &= out.meta.high_entropy_hint;
        if out.meta.codec != CodecKind::Raw && any_compressed_codec.is_none() {
          any_compressed_codec = Some(out.meta.codec);
        }
        chunk_metas.push(out.meta);
        Ok(())
      };

      let mut work_buf = Vec::with_capacity(init.chunk_byte.min(chunk_limit));
      let mut wrote_full_chunk = false;
      let mut hasher = ChecksumHasher::new(init.checksum_alg);
      let mut digest_hasher = IHasher::new();
      let mut orig_len = 0_u64;
      while let Some(piece) = next_chunk().await.map_err(PoolErr::Obj)? {
        if piece.len() > init.chunk_byte {
          return Err(PoolErr::Obj(ObjErr::InvalidArg(
            format!(
              "chunk length {} exceeds chunk_byte {}",
              piece.len(),
              init.chunk_byte
            )
            .into(),
          )));
        }
        hasher.update(&piece);
        digest_hasher.write(&piece);
        orig_len += piece.len() as u64;

        let mut rest = piece.as_slice();
        while !rest.is_empty() {
          let take = rest.len().min(chunk_limit - work_buf.len());
          work_buf.extend_from_slice(&rest[..take]);
          rest = &rest[take..];
          if work_buf.len() == chunk_limit {
            write(&work_buf, None).await?;
            wrote_full_chunk = true;
            work_buf.clear();
          }
        }
      }

      let digest = hasher.finalize();
      let inline_data = if !wrote_full_chunk && work_buf.len() <= MAX_INLINE_ITEM_BYTES {
        gc_guard.disarm();
        Some(work_buf)
      } else {
        if !work_buf.is_empty() {
          let crc = (orig_len == work_buf.len() as u64 && digest.alg == ChecksumAlg::Crc32c)
            .then_some(digest.value);
          write(&work_buf, crc).await?;
        }
        None
      };
      Ok((
        digest,
        digest_hasher.finish_u128().to_le_bytes(),
        orig_len,
        inline_data,
      ))
    }
    .await;

    let (digest, content_digest, orig_len, inline_data) = match staged {
      Ok(result) => {
        drop(write_pin);
        result
      }
      Err(err) => {
        drop(write_pin);
        if attempted > 0 {
          if attempted > 1 || matches!(err, PoolErr::Obj(ObjErr::Cancelled)) {
            any_abandoned_inflight = true;
          }
          return Err(
            self
              .settle_unpublished_guard(&mut gc_guard, any_abandoned_inflight, err)
              .await,
          );
        }
        return Err(err);
      }
    };

    let obj_codec = if inline_data.is_some() {
      CodecKind::Raw
    } else {
      any_compressed_codec.unwrap_or(CodecKind::Raw)
    };
    let obj_high_entropy = if inline_data.is_some() {
      init.cond.high_entropy_hint
    } else {
      init.cond.high_entropy_hint || all_high_entropy
    };
    let etag = u64::from_le_bytes([
      content_digest[0],
      content_digest[1],
      content_digest[2],
      content_digest[3],
      content_digest[4],
      content_digest[5],
      content_digest[6],
      content_digest[7],
    ]) ^ prep.new_ver;
    let loc = ObjLocator {
      pool_id: prep.target.pool_id,
      set_id: prep.target.set_id,
      profile: prep.target.codec.profile(),
      orig_len,
      etag,
      content_digest,
      checksum: digest,
      epoch: prep.epoch,
      version: prep.new_ver,
      codec: obj_codec,
      high_entropy_hint: obj_high_entropy,
      stream_class: init.cond.stream_class,
    };
    let meta = loc_to_meta(init.key.clone(), loc);
    let staged_obj = StagedPoolObj {
      meta: meta.clone(),
      loc,
      chunks: chunk_metas,
      inline_data,
      abandoned_inflight: any_abandoned_inflight,
      needs_repair: any_partial_write,
      must_obsolete: false,
      gc_guard,
      tail_cancel: Rc::clone(&prep.tail_cancel),
    };
    self.state.borrow_mut().staged_relocates.insert(
      (init.key.as_str().into(), staged_obj.loc.version),
      staged_obj,
    );
    Ok(meta)
  }
}
