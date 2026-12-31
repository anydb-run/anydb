//! Bounded-memory stripe/chunk streaming (`ObjStreamStore`) for `PoolCluster` (`O06`).

use core::{future::Future, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_spi_obj::{
  ChecksumAlg, ChecksumHasher, CodecKind, DirectBypassReason, DirectTransferProbe, ObjErr, ObjKey,
  ObjMeta, ObjResult, ObjStore, ObjStreamStore, PinnedSource, PutCond, RangeSpec, StreamGetReq,
  StreamPutInit, UnsupportedPinned,
};
use hio_exec::now_instant;

use crate::{
  catalog::make_chunk_shard_key,
  cluster::PoolCluster,
  error::PoolErr,
  io::{CasCommitInput, ChunkWriteReq, ReadTarget},
  types::{ChunkMeta, DEFAULT_HOT_CHUNK_BYTE, PoolCodec, chunk_limit_for_profile},
};

const MAX_RANGE_WINDOW_BYTES: usize = DEFAULT_HOT_CHUNK_BYTE;

fn read_revalidate_interval(gc_grace: Duration) -> Option<Duration> {
  if gc_grace.is_zero() {
    None
  } else {
    Some((gc_grace / 2).max(Duration::from_millis(1)))
  }
}

async fn revalidate_read_extent<B: ObjStore + Clone, M: ObjStore + Clone>(
  cluster: &PoolCluster<B, M>,
  key: &ObjKey,
  target: &ReadTarget<B>,
  interval: Option<Duration>,
  last_verified_at: &mut Instant,
) -> ObjResult<()> {
  let Some(interval) = interval else {
    return Ok(());
  };
  let now = now_instant();
  if now.saturating_duration_since(*last_verified_at) < interval {
    return Ok(());
  }
  let live = cluster
    .is_extent_live(
      key,
      target.loc.pool_id,
      target.loc.set_id,
      target.loc.version,
    )
    .await
    .map_err(ObjErr::from)?;
  if !live {
    return Err(ObjErr::NotFound);
  }
  *last_verified_at = now;
  Ok(())
}

impl<B: anydb_spi_obj::ObjStore + Clone, M: anydb_spi_obj::ObjStore + Clone> ObjStreamStore
  for PoolCluster<B, M>
{
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    init.validate()?;
    let prep = self
      .prepare_cas_write(&init.key, &init.cond, None)
      .await
      .map_err(ObjErr::from)?;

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

    let mut chunk_metas: Vec<ChunkMeta> = Vec::new();
    let mut any_compressed_codec = None;
    let mut all_high_entropy = true;
    let mut any_partial_write = false;
    let mut any_abandoned_inflight = false;
    let mut attempted = 0_u32;

    // Only the staging phase owns unpublished shards. A catalog error may follow a successful CAS.
    let staged = async {
      let mut write = async |raw_chunk: &[u8], precomputed_crc32c| -> ObjResult<()> {
        // Include a failed write: a subset of drives may already have accepted the chunk.
        attempted = attempted
          .checked_add(1)
          .ok_or_else(|| ObjErr::InvalidArg("chunk count overflow".into()))?;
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
            return Err(ObjErr::from(err));
          }
        };
        any_abandoned_inflight |= out.abandoned_inflight;
        any_partial_write |= !out.all_written;
        all_high_entropy &= out.meta.high_entropy_hint;
        if out.meta.codec != CodecKind::Raw && any_compressed_codec.is_none() {
          any_compressed_codec = Some(out.meta.codec);
        }
        chunk_metas.push(out.meta);
        Ok(())
      };

      let mut work_buf = Vec::with_capacity(init.chunk_byte.min(chunk_limit));
      let mut hasher = ChecksumHasher::new(init.checksum_alg);
      let mut orig_len = 0_u64;
      while let Some(piece) = next_chunk().await? {
        if piece.len() > init.chunk_byte {
          return Err(ObjErr::InvalidArg(
            format!(
              "chunk length {} exceeds chunk_byte {}",
              piece.len(),
              init.chunk_byte
            )
            .into(),
          ));
        }
        hasher.update(&piece);
        orig_len += piece.len() as u64;

        let mut rest = piece.as_slice();
        while !rest.is_empty() {
          let take = rest.len().min(chunk_limit - work_buf.len());
          work_buf.extend_from_slice(&rest[..take]);
          rest = &rest[take..];
          if work_buf.len() == chunk_limit {
            write(&work_buf, None).await?;
            work_buf.clear();
          }
        }
      }

      let digest = hasher.finalize();
      if !work_buf.is_empty() || orig_len == 0 {
        let crc = (orig_len == work_buf.len() as u64 && digest.alg == ChecksumAlg::Crc32c)
          .then_some(digest.value);
        write(&work_buf, crc).await?;
      }
      Ok((digest, orig_len))
    }
    .await;
    let (digest, orig_len) = match staged {
      Ok(result) => {
        drop(write_pin);
        result
      }
      Err(err) => {
        drop(write_pin);
        if attempted > 0 {
          if attempted > 1 || matches!(err, ObjErr::Cancelled) {
            any_abandoned_inflight = true;
          }
          return Err(ObjErr::from(
            self
              .settle_unpublished_guard(&mut gc_guard, any_abandoned_inflight, PoolErr::Obj(err))
              .await,
          ));
        }
        return Err(err);
      }
    };

    let obj_codec = any_compressed_codec.unwrap_or(CodecKind::Raw);
    let obj_high_entropy = init.cond.high_entropy_hint || all_high_entropy;
    let etag = u64::from(digest.value).rotate_left(32) ^ orig_len ^ prep.new_ver;
    let cond = PutCond {
      fence: init.cond.fence,
      match_cond: init.cond.match_cond,
      codec: obj_codec,
      high_entropy_hint: obj_high_entropy,
      stream_class: init.cond.stream_class,
    };
    let meta = self
      .commit_cas_entry(
        &init.key,
        CasCommitInput {
          cond,
          base: prep.base,
          slot: prep.slot,
          target: prep.target,
          orig_len,
          etag,
          checksum: digest,
          epoch: prep.epoch,
          new_ver: prep.new_ver,
          obj_codec,
          obj_high_entropy,
          chunks: chunk_metas,
          pack_needle_bytes: None,
          inline_data: None,
          abandoned_inflight: any_abandoned_inflight,
        },
        gc_guard,
      )
      .await
      .map_err(ObjErr::from)?;
    if any_partial_write {
      self.enqueue_repair_durable_or_mem(&init.key).await;
    }
    Ok(meta)
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    req.validate()?;
    let mut target = self
      .resolve_for_read(&req.key)
      .await
      .map_err(ObjErr::from)?;
    let _read_pin = self.pin_read_target(&req.key, &target);
    let revalidate_every = read_revalidate_interval(self.state.borrow().cfg.gc_grace);
    let mut last_verified_at = now_instant();
    let (req_start, req_end) = match req.range {
      Some(range) => range.resolve(target.loc.orig_len)?,
      None => (0, target.loc.orig_len),
    };

    if req_start == req_end {
      if req.range.is_none() {
        target.loc.checksum.verify(&[])?;
      }
      return Ok(0);
    }

    if let Some(mut inline) = target.inline_data.take() {
      if req.range.is_none() {
        target.loc.checksum.verify(&inline)?;
      }
      if req_start == 0 && req_end <= req.chunk_byte as u64 {
        inline.truncate(req_end as usize);
        on_chunk(inline).await?;
        return Ok(req_end);
      }
      let mut total = 0_u64;
      for slice in inline[req_start as usize..req_end as usize].chunks(req.chunk_byte) {
        total = total.saturating_add(slice.len() as u64);
        on_chunk(slice.to_vec()).await?;
      }
      return Ok(total);
    }

    // Stream raw range reads in bounded stripe windows across single or multi-chunk Raw objects.
    let all_hits_raw = req.range.is_some() && {
      let mut cursor = 0_u64;
      let mut raw_only = true;
      for &chunk in &target.chunks {
        let chunk_end = cursor + u64::from(chunk.raw_len);
        if chunk_end > req_start && cursor < req_end && chunk.codec != CodecKind::Raw {
          raw_only = false;
          break;
        }
        cursor = chunk_end;
        if cursor >= req_end {
          break;
        }
      }
      raw_only
    };
    if all_hits_raw {
      let stripe_unit = u64::from(target.codec.profile().stripe_byte.max(1));
      let win_size = (req.chunk_byte as u64)
        .max(stripe_unit)
        .min(MAX_RANGE_WINDOW_BYTES as u64);
      let mut pos = req_start;
      let mut total = 0_u64;
      while pos < req_end {
        revalidate_read_extent(
          self,
          &req.key,
          &target,
          revalidate_every,
          &mut last_verified_at,
        )
        .await?;
        let len = (req_end - pos).min(win_size) as u32;
        let window = self
          .range_read_pinned(&req.key, &target, RangeSpec { off: pos, len })
          .await
          .map_err(ObjErr::from)?;
        if window.len() <= req.chunk_byte {
          total = total.saturating_add(window.len() as u64);
          on_chunk(window).await?;
        } else {
          for slice in window.chunks(req.chunk_byte) {
            total = total.saturating_add(slice.len() as u64);
            on_chunk(slice.to_vec()).await?;
          }
        }
        pos = pos.saturating_add(u64::from(len));
      }
      return Ok(total);
    }

    let total_raw: u64 = target.chunks.iter().map(|c| u64::from(c.raw_len)).sum();
    if total_raw != target.loc.orig_len {
      return Err(ObjErr::Corrupt {
        expected: target.loc.orig_len as u32,
        actual: total_raw as u32,
      });
    }

    let is_full = req.range.is_none();
    let mut hasher = is_full.then(|| ChecksumHasher::new(target.loc.checksum.alg));
    let mut cursor = 0_u64;
    let mut total_sent = 0_u64;

    for (chunk_idx, &chunk) in target.chunks.iter().enumerate() {
      let chunk_end = cursor + u64::from(chunk.raw_len);
      if chunk_end <= req_start {
        cursor = chunk_end;
        continue;
      }
      if cursor >= req_end {
        break;
      }
      revalidate_read_extent(
        self,
        &req.key,
        &target,
        revalidate_every,
        &mut last_verified_at,
      )
      .await?;

      let mut plain = self
        .read_chunk_verified(&req.key, &target, chunk_idx, chunk)
        .await
        .map_err(ObjErr::from)?;
      if plain.len() != chunk.raw_len as usize {
        return Err(ObjErr::Corrupt {
          expected: chunk.raw_len,
          actual: plain.len() as u32,
        });
      }
      if let Some(h) = hasher.as_mut() {
        h.update(&plain);
      }

      let slice_start = req_start.saturating_sub(cursor) as usize;
      let slice_end = (req_end.min(chunk_end) - cursor) as usize;
      if slice_start == 0 && slice_end <= req.chunk_byte {
        let out_len = slice_end as u64;
        plain.truncate(slice_end);
        total_sent = total_sent.saturating_add(out_len);
        on_chunk(plain).await?;
      } else {
        for out_slice in plain[slice_start..slice_end].chunks(req.chunk_byte) {
          total_sent = total_sent.saturating_add(out_slice.len() as u64);
          on_chunk(out_slice.to_vec()).await?;
        }
      }
      cursor = chunk_end;
    }

    if let Some(h) = hasher {
      let actual = h.finalize();
      if actual != target.loc.checksum {
        return Err(ObjErr::Corrupt {
          expected: target.loc.checksum.value,
          actual: actual.value,
        });
      }
    }

    Ok(total_sent)
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe> {
    match self.prepare_direct_target(key, range).await? {
      Ok(_target) => Ok(DirectTransferProbe::StreamTransform {
        reason: DirectBypassReason::Unsupported,
        len: match range {
          Some(r) => u64::from(r.len),
          None => _target.loc.orig_len,
        },
        checksum: _target.loc.checksum,
      }),
      Err(bypass) => Ok(bypass),
    }
  }
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  async fn prepare_direct_target<P: PinnedSource>(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<Result<ReadTarget<B>, DirectTransferProbe<P>>> {
    let target = self.resolve_for_read(key).await.map_err(ObjErr::from)?;
    let (req_start, req_end) = match range {
      Some(r) => r.resolve(target.loc.orig_len)?,
      None => (0, target.loc.orig_len),
    };
    let len = req_end.saturating_sub(req_start);
    if len == 0 {
      return Ok(Err(DirectTransferProbe::StreamTransform {
        reason: DirectBypassReason::EmptyRange,
        len: 0,
        checksum: target.loc.checksum,
      }));
    }
    if target.inline_data.is_some()
      || target.chunks.len() != 1
      || !matches!(target.codec, PoolCodec::Direct { .. })
    {
      return Ok(Err(DirectTransferProbe::StreamTransform {
        reason: DirectBypassReason::NotSingleRawDrive,
        len,
        checksum: target.loc.checksum,
      }));
    }
    let chunk = target.chunks[0];
    if target.loc.codec != CodecKind::Raw || chunk.codec != CodecKind::Raw {
      return Ok(Err(DirectTransferProbe::StreamTransform {
        reason: DirectBypassReason::CompressedCodec(chunk.codec),
        len,
        checksum: target.loc.checksum,
      }));
    }
    Ok(Ok(target))
  }
}

impl<B: ObjStore + ObjStreamStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Probes direct pinned-handle transfer for single-drive `1+0 Raw` objects when the backing
  /// drive store implements [`ObjStreamStore`].
  pub async fn probe_direct_transfer_drive(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe<B::PinnedFile>> {
    let target = match self.prepare_direct_target(key, range).await? {
      Ok(target) => target,
      Err(bypass) => return Ok(bypass),
    };
    let read_pin = self.pin_read_target(key, &target);
    let Some((_, Some(drive))) = target
      .drive_li
      .first()
      .filter(|(_, d)| d.is_some())
      .or_else(|| target.fallback_li.first().filter(|(_, d)| d.is_some()))
    else {
      return Err(ObjErr::Backend("single drive unavailable".into()));
    };
    let shard_key = make_chunk_shard_key(
      target.loc.pool_id,
      target.loc.set_id,
      target.loc.version,
      0,
      key,
      0,
    )
    .map_err(ObjErr::from)?;
    match drive.probe_direct_transfer(&shard_key, range).await? {
      DirectTransferProbe::Direct {
        file,
        file_offset,
        len,
        checksum,
        bitrot,
      } => Ok(DirectTransferProbe::Direct {
        file: file.attach_guard(Rc::new(read_pin)),
        file_offset,
        len,
        checksum,
        bitrot,
      }),
      other => Ok(other),
    }
  }
}
