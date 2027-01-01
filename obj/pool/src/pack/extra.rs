//! Bounded-memory streaming packed-volume compaction methods split from the pack core.

use anydb_spi_obj::{CodecKind, DeleteCond, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond};
use blob_pack::{PackIndexRef, PackTrailer, encode_needle_header};
use hio_exec::join_wave;
use ihash::{HashSet, HashSetExt};

use super::{CompactMeta, PACK_ZERO_PAD, PackedSealMeta, PoolPackIndex, corrupt_err, pack_err};
use crate::{
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  hedged::CONCURRENT_BATCH_MAX,
  io::{COMPACT_UNARY_INLINE_CAP, ReadTarget, UnaryPackChunkWriter},
};

const COMPACT_WAVE_BYTE_BUDGET: usize = 2 * 1024 * 1024;

fn next_compact_wave<'a>(
  idx: &PackIndexRef<'_>,
  live_blob_ids: &'a [u64],
  pos: usize,
) -> &'a [u64] {
  let mut end = pos;
  let mut wave_bytes = 0_usize;
  while end < live_blob_ids.len() && (end - pos) < CONCURRENT_BATCH_MAX {
    let est = idx
      .locate(live_blob_ids[end])
      .map_or(0, |span| span.raw_len as usize);
    if end > pos + 1 && wave_bytes.saturating_add(est) > COMPACT_WAVE_BYTE_BUDGET {
      break;
    }
    wave_bytes = wave_bytes.saturating_add(est);
    end += 1;
  }
  &live_blob_ids[pos..end]
}

impl<B: ObjStore + Clone + 'static, M: ObjStore + Clone + 'static> PoolCluster<B, M> {
  async fn validate_compact_source(
    &self,
    old_pack_key: &ObjKey,
    new_pack_key: &ObjKey,
    live_blob_ids: &[u64],
  ) -> PoolResult<(ReadTarget<B>, PackTrailer, Vec<u8>, u64)> {
    if old_pack_key == new_pack_key {
      return Err(PoolErr::Obj(ObjErr::InvalidArg(
        "compaction requires distinct old and new pack keys".into(),
      )));
    }
    let mut live_set = HashSet::with_capacity(live_blob_ids.len());
    for &id in live_blob_ids {
      if !live_set.insert(id) {
        return Err(PoolErr::Obj(ObjErr::InvalidArg(
          "duplicate blob id in compaction live set".into(),
        )));
      }
    }
    let (target, trailer, idx_bytes) = self.fetch_pack_trailer_and_index(old_pack_key).await?;
    let idx = PackIndexRef::from_parts(trailer, &idx_bytes).map_err(|_| corrupt_err())?;
    let mut old_needle_bytes = 0_u64;
    for phys_idx in 0..idx.len() {
      let span = idx.span_at_phys(phys_idx).ok_or_else(corrupt_err)?;
      old_needle_bytes = old_needle_bytes.saturating_add(u64::from(span.raw_len));
    }
    Ok((target, trailer, idx_bytes, old_needle_bytes))
  }

  /// Compacts a packed volume via bounded streaming EC stripe encoding (`B: ObjStreamStore`).
  pub(super) async fn compact_packed_volume_stream(
    &self,
    old_pack_key: &ObjKey,
    new_pack_key: &ObjKey,
    new_pack_id: u64,
    live_blob_ids: &[u64],
    cond: PutCond,
  ) -> PoolResult<Option<PackedSealMeta>>
  where
    B: ObjStreamStore,
  {
    let (target, trailer, idx_bytes, old_needle_bytes) = self
      .validate_compact_source(old_pack_key, new_pack_key, live_blob_ids)
      .await?;
    let expected_ver = target.loc.version;
    if live_blob_ids.is_empty() {
      return self
        .finish_compact_volume(
          old_pack_key,
          new_pack_key,
          cond,
          CompactMeta {
            expected_ver,
            old_needle_bytes,
            migrated_bytes: 0,
          },
          None,
        )
        .await;
    }

    let (meta, (live_bytes, needles)) = self
      .run_packed_stream_commit(
        new_pack_key,
        cond.clone(),
        COMPACT_UNARY_INLINE_CAP,
        |mut sink| async move {
          let idx = PackIndexRef::from_parts(trailer, &idx_bytes).map_err(|_| corrupt_err())?;
          let _old_pin = self.pin_read_target(old_pack_key, &target);
          let mut pack_idx = PoolPackIndex::with_capacity(new_pack_id, live_blob_ids.len())?;
          let mut pos = 0_usize;
          while pos < live_blob_ids.len() {
            let wave_ids = next_compact_wave(&idx, live_blob_ids, pos);
            pos += wave_ids.len();
            let wave_results = join_wave(
              wave_ids
                .iter()
                .map(|&id| self.read_needle_with_parsed_index(old_pack_key, &target, id, &idx)),
              CONCURRENT_BATCH_MAX,
            )
            .await;
            for (&id, res) in wave_ids.iter().zip(wave_results) {
              let payload = res?;
              let pad_len = pack_idx.record_needle_len(id, payload.len())?;
              let (hdr, _) = encode_needle_header(id, &payload).map_err(pack_err)?;
              sink.write_all(&hdr).await?;
              sink.write_all(&payload).await?;
              drop(payload);
              if pad_len > 0 {
                sink.write_all(&PACK_ZERO_PAD[..pad_len]).await?;
              }
            }
          }
          let (footer, live_bytes, needles) = pack_idx.finish_footer()?;
          sink.write_all(&footer).await?;
          Ok((sink, live_bytes, (live_bytes, needles)))
        },
      )
      .await?;

    let out_sealed = Some(PackedSealMeta {
      meta,
      pack_id: new_pack_id,
      live_bytes,
      needles,
    });
    self
      .finish_compact_volume(
        old_pack_key,
        new_pack_key,
        cond,
        CompactMeta {
          expected_ver,
          old_needle_bytes,
          migrated_bytes: live_bytes,
        },
        out_sealed,
      )
      .await
  }

  /// Compacts a packed volume using bounded unary `ObjStore::put` chunks so
  /// `ObjStore::compact_packed_volume` works without `B: ObjStreamStore`.
  pub(crate) async fn compact_packed_volume_with_refs_obj(
    &self,
    old_pack_key: &ObjKey,
    new_pack_key: &ObjKey,
    new_pack_id: u64,
    live_blob_ids: &[u64],
    cond: PutCond,
  ) -> PoolResult<Option<PackedSealMeta>> {
    let (target, trailer, idx_bytes, old_needle_bytes) = self
      .validate_compact_source(old_pack_key, new_pack_key, live_blob_ids)
      .await?;
    let expected_ver = target.loc.version;
    if live_blob_ids.is_empty() {
      return self
        .finish_compact_volume(
          old_pack_key,
          new_pack_key,
          cond,
          CompactMeta {
            expected_ver,
            old_needle_bytes,
            migrated_bytes: 0,
          },
          None,
        )
        .await;
    }

    let mut write_cond = cond.clone();
    write_cond.codec = CodecKind::Raw;
    let prep = self
      .prepare_cas_write(new_pack_key, &write_cond, None)
      .await?;
    let alg = self.state.borrow().cfg.checksum_alg;
    let mut writer = UnaryPackChunkWriter::new(new_pack_key, prep, write_cond, alg);
    let mut pack_idx = PoolPackIndex::with_capacity(new_pack_id, live_blob_ids.len())?;

    let stream_res: PoolResult<(u64, Vec<_>)> = async {
      let idx = PackIndexRef::from_parts(trailer, &idx_bytes).map_err(|_| corrupt_err())?;
      let _old_pin = self.pin_read_target(old_pack_key, &target);
      let mut pos = 0_usize;
      while pos < live_blob_ids.len() {
        let wave_ids = next_compact_wave(&idx, live_blob_ids, pos);
        pos += wave_ids.len();
        let wave_results = join_wave(
          wave_ids
            .iter()
            .map(|&id| self.read_needle_with_parsed_index(old_pack_key, &target, id, &idx)),
          CONCURRENT_BATCH_MAX,
        )
        .await;
        for (&id, res) in wave_ids.iter().zip(wave_results) {
          let payload = res?;
          let pad_len = pack_idx.record_needle_len(id, payload.len())?;
          let (hdr, _) = encode_needle_header(id, &payload).map_err(pack_err)?;
          writer.write_all(self, &hdr).await?;
          writer.write_all(self, &payload).await?;
          drop(payload);
          if pad_len > 0 {
            writer.write_all(self, &PACK_ZERO_PAD[..pad_len]).await?;
          }
        }
      }
      let (footer, live_bytes, needles) = pack_idx.finish_footer()?;
      writer.write_all(self, &footer).await?;
      Ok((live_bytes, needles))
    }
    .await;

    let (live_bytes, needles) = match stream_res {
      Ok(res) => res,
      Err(err) => return Err(writer.abort_with_gc(self, err).await),
    };
    let meta = writer.finish_and_commit(self, live_bytes).await?;

    let out_sealed = Some(PackedSealMeta {
      meta,
      pack_id: new_pack_id,
      live_bytes,
      needles,
    });
    self
      .finish_compact_volume(
        old_pack_key,
        new_pack_key,
        cond,
        CompactMeta {
          expected_ver,
          old_needle_bytes,
          migrated_bytes: live_bytes,
        },
        out_sealed,
      )
      .await
  }

  pub(super) async fn finish_compact_volume(
    &self,
    old_pack_key: &ObjKey,
    new_pack_key: &ObjKey,
    cond: PutCond,
    meta: CompactMeta,
    out_sealed: Option<PackedSealMeta>,
  ) -> PoolResult<Option<PackedSealMeta>> {
    let source_cond = DeleteCond {
      fence: cond.fence.clone(),
      ..DeleteCond::if_version(meta.expected_ver)
    };

    let dead = meta.old_needle_bytes.saturating_sub(meta.migrated_bytes);
    let conflict = match self
      .delete_ec_with_cond_reclaiming(old_pack_key, source_cond, dead)
      .await
    {
      Ok(true) => return Ok(out_sealed),
      Ok(false) => PoolErr::VersionConflict {
        expected: meta.expected_ver,
        actual: 0,
      },
      Err(err @ PoolErr::VersionConflict { .. }) => err,
      Err(err) => return Err(err),
    };

    if let Some(sealed) = out_sealed {
      let cleanup = DeleteCond {
        fence: cond.fence,
        ..DeleteCond::if_version(sealed.meta.version)
      };
      // Preserve the source conflict even if the output was replaced or cleanup failed.
      let _ = self.delete_ec_with_cond(new_pack_key, cleanup).await;
    }
    Err(conflict)
  }
}
