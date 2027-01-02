//! Bounded-memory stripe/chunk streaming (`ObjStreamStore`) for `PoolCluster` (`O06`).

mod prefetch;

use core::{future::Future, hash::Hasher, mem, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_spi_obj::{
  ChecksumAlg, ChecksumHasher, CodecKind, DirectBypassReason, DirectTransferProbe,
  GuardedPinnedSource, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore, PinnedSource,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use hio_exec::now_instant;
use ihash::IHasher;
use prefetch::{PrefetchRing, deliver_buf_with_ring};

use crate::{
  catalog::make_chunk_shard_key,
  cluster::PoolCluster,
  error::PoolErr,
  gc::ExtentPinGuard,
  io::{
    CasCommitInput, ChunkSlot, ChunkWriteOut, ChunkWriteOwnedReq, ReadTarget,
    WRITE_PIPELINE_WINDOW, drain_chunk_window, pull_while_driving,
  },
  types::{ChunkMeta, DEFAULT_HOT_CHUNK_BYTE, PoolCodec, chunk_limit_for_profile},
};

const MAX_RANGE_WINDOW_BYTES: usize = DEFAULT_HOT_CHUNK_BYTE;

struct StreamReadCtx<'a, B> {
  key: &'a ObjKey,
  target: &'a ReadTarget<B>,
  req_start: u64,
  req_end: u64,
  chunk_byte: usize,
  revalidate_every: Option<Duration>,
  last_verified_at: Instant,
}

fn verify_plain_chunk_len(plain: &[u8], expected: u32) -> ObjResult<()> {
  if plain.len() != expected as usize {
    return Err(ObjErr::Corrupt {
      expected,
      actual: plain.len() as u32,
    });
  }
  Ok(())
}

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

impl<B: ObjStore + Clone + 'static, M: ObjStore + Clone + 'static> ObjStreamStore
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
    gc_guard.attach_tail_cancel(Rc::clone(&prep.tail_cancel));

    let mut chunk_outs: Vec<Option<ChunkWriteOut>> = Vec::new();
    let mut in_flight: Vec<ChunkSlot<_>> = Vec::with_capacity(WRITE_PIPELINE_WINDOW);
    let shard_pool = self.state.borrow().shard_pool.clone();
    let mut any_compressed_codec = None;
    let mut all_high_entropy = true;
    let mut any_partial_write = false;
    let mut any_abandoned_inflight = false;
    let mut attempted = 0_u32;

    // Only the staging phase owns unpublished shards. A catalog error may follow a successful CAS.
    let staged = async {
      let mut work_buf = shard_pool.acquire(init.chunk_byte.min(chunk_limit));
      let mut hasher = ChecksumHasher::new(init.checksum_alg);
      let mut digest_hasher = IHasher::new();
      let mut orig_len = 0_u64;
      loop {
        let piece_opt = if in_flight.is_empty() {
          next_chunk().await?
        } else {
          match pull_while_driving(&mut next_chunk, &mut in_flight, &mut chunk_outs).await {
            Ok(piece) => piece,
            Err((err, abandoned)) => {
              any_abandoned_inflight |= abandoned;
              return Err(err);
            }
          }
        };
        let Some(piece) = piece_opt else {
          break;
        };
        if piece.len() > init.chunk_byte {
          shard_pool.release(work_buf);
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
        digest_hasher.write(&piece);
        orig_len += piece.len() as u64;

        let mut rest = piece.as_slice();
        while !rest.is_empty() {
          let take = rest.len().min(chunk_limit - work_buf.len());
          work_buf.extend_from_slice(&rest[..take]);
          rest = &rest[take..];
          if work_buf.len() == chunk_limit {
            if in_flight.len() >= WRITE_PIPELINE_WINDOW
              && let Err((err, abandoned)) =
                drain_chunk_window(&mut in_flight, &mut chunk_outs, WRITE_PIPELINE_WINDOW - 1).await
            {
              any_abandoned_inflight |= abandoned;
              return Err(ObjErr::from(err));
            }
            let chunk_idx = chunk_outs.len();
            attempted = attempted
              .checked_add(1)
              .ok_or_else(|| ObjErr::InvalidArg("chunk count overflow".into()))?;
            gc_guard.record_chunk(attempted);
            let owned = mem::replace(&mut work_buf, shard_pool.acquire(chunk_limit));
            chunk_outs.push(None);
            let req = ChunkWriteOwnedReq {
              chunk_idx,
              raw_chunk: owned,
              cond: &init.cond,
              precomputed_crc32c: None,
            };
            in_flight.push((
              chunk_idx,
              Box::pin(self.write_owned_chunk_shards(&init.key, &prep, req)),
            ));
          }
        }
      }

      let digest = hasher.finalize();
      if !work_buf.is_empty() || orig_len == 0 {
        if in_flight.len() >= WRITE_PIPELINE_WINDOW
          && let Err((err, abandoned)) =
            drain_chunk_window(&mut in_flight, &mut chunk_outs, WRITE_PIPELINE_WINDOW - 1).await
        {
          any_abandoned_inflight |= abandoned;
          return Err(ObjErr::from(err));
        }
        let crc = (orig_len == work_buf.len() as u64 && digest.alg == ChecksumAlg::Crc32c)
          .then_some(digest.value);
        let chunk_idx = chunk_outs.len();
        attempted = attempted
          .checked_add(1)
          .ok_or_else(|| ObjErr::InvalidArg("chunk count overflow".into()))?;
        gc_guard.record_chunk(attempted);
        chunk_outs.push(None);
        let req = ChunkWriteOwnedReq {
          chunk_idx,
          raw_chunk: work_buf,
          cond: &init.cond,
          precomputed_crc32c: crc,
        };
        in_flight.push((
          chunk_idx,
          Box::pin(self.write_owned_chunk_shards(&init.key, &prep, req)),
        ));
      } else {
        shard_pool.release(work_buf);
      }
      if let Err((err, abandoned)) = drain_chunk_window(&mut in_flight, &mut chunk_outs, 0).await {
        any_abandoned_inflight |= abandoned;
        return Err(ObjErr::from(err));
      }
      Ok((digest, digest_hasher.finish_u128().to_le_bytes(), orig_len))
    }
    .await;
    drop(in_flight);
    let mut chunk_metas = Vec::with_capacity(chunk_outs.len());
    for out in chunk_outs.into_iter().flatten() {
      any_abandoned_inflight |= out.abandoned_inflight;
      any_partial_write |= !out.all_written;
      all_high_entropy &= out.meta.high_entropy_hint;
      if out.meta.codec != CodecKind::Raw && any_compressed_codec.is_none() {
        any_compressed_codec = Some(out.meta.codec);
      }
      chunk_metas.push(out.meta);
    }
    let (digest, content_digest, orig_len) = match staged {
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
    let cond = PutCond {
      fence: init.cond.fence,
      match_cond: init.cond.match_cond,
      codec: obj_codec,
      high_entropy_hint: obj_high_entropy,
      stream_class: init.cond.stream_class,
    };
    let tail_cancel = Rc::clone(&prep.tail_cancel);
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
          content_digest,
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
    if any_partial_write || tail_cancel.has_failed() {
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
    let last_verified_at = now_instant();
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
    let ctx = StreamReadCtx {
      key: &req.key,
      target: &target,
      req_start,
      req_end,
      chunk_byte: req.chunk_byte,
      revalidate_every,
      last_verified_at,
    };

    if all_hits_raw {
      return self.stream_raw_range(ctx, on_chunk).await;
    }

    let total_raw: u64 = target.chunks.iter().map(|c| u64::from(c.raw_len)).sum();
    if total_raw != target.loc.orig_len {
      return Err(ObjErr::Corrupt {
        expected: target.loc.orig_len as u32,
        actual: total_raw as u32,
      });
    }

    self
      .stream_ec_chunks(ctx, req.range.is_none(), on_chunk)
      .await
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

fn build_raw_range_windows(
  chunks: &[ChunkMeta],
  req_start: u64,
  req_end: u64,
  win_size: u64,
) -> Vec<RangeSpec> {
  let mut windows = Vec::new();
  let mut pos = req_start;
  let mut chunk_off = 0_u64;
  let mut chunk_idx = 0_usize;
  while pos < req_end {
    while chunk_idx < chunks.len()
      && chunk_off.saturating_add(u64::from(chunks[chunk_idx].raw_len)) <= pos
    {
      chunk_off = chunk_off.saturating_add(u64::from(chunks[chunk_idx].raw_len));
      chunk_idx += 1;
    }
    let max_end = pos.saturating_add(win_size).min(req_end);
    let end = if let Some(chunk) = chunks.get(chunk_idx) {
      let chunk_end = chunk_off.saturating_add(u64::from(chunk.raw_len));
      if chunk_end > pos {
        max_end.min(chunk_end)
      } else {
        max_end
      }
    } else {
      max_end
    };
    windows.push(RangeSpec {
      off: pos,
      len: (end - pos) as u32,
    });
    pos = end;
  }
  windows
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  async fn stream_raw_range<F, Fut>(
    &self,
    mut ctx: StreamReadCtx<'_, B>,
    mut on_chunk: F,
  ) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    let stripe_unit = u64::from(ctx.target.codec.profile().stripe_byte.max(1));
    let win_size = (ctx.chunk_byte as u64)
      .max(stripe_unit)
      .min(MAX_RANGE_WINDOW_BYTES as u64);
    let windows = build_raw_range_windows(&ctx.target.chunks, ctx.req_start, ctx.req_end, win_size);
    let total_windows = windows.len();
    let mut total = 0_u64;

    let (key, target) = (ctx.key, ctx.target);
    let mut make_win = |w_idx: usize| self.range_read_pinned(key, target, windows[w_idx]);
    // Fetch and deliver window 0 first so early client abort avoids speculative reads.
    let mut ring = PrefetchRing::new(1, total_windows);
    for w_idx in 0..total_windows {
      revalidate_read_extent(
        self,
        key,
        target,
        ctx.revalidate_every,
        &mut ctx.last_verified_at,
      )
      .await?;
      let window = if w_idx == 0 {
        make_win(0).await.map_err(ObjErr::from)?
      } else {
        ring
          .next_item(&mut make_win)
          .await
          .ok_or_else(|| ObjErr::Backend("missing prefetched range window".into()))?
          .map_err(ObjErr::from)?
      };
      let wlen = window.len();
      total = total.saturating_add(
        deliver_buf_with_ring(&mut ring, window, 0..wlen, ctx.chunk_byte, &mut on_chunk).await?,
      );
    }
    Ok(total)
  }

  async fn stream_ec_chunks<F, Fut>(
    &self,
    mut ctx: StreamReadCtx<'_, B>,
    is_full: bool,
    mut on_chunk: F,
  ) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    let mut first_idx = None;
    let mut first_cursor = 0_u64;
    let mut end_idx = ctx.target.chunks.len();
    let mut scan = 0_u64;
    for (idx, &chunk) in ctx.target.chunks.iter().enumerate() {
      let chunk_end = scan + u64::from(chunk.raw_len);
      if chunk_end > ctx.req_start && scan < ctx.req_end && first_idx.is_none() {
        first_idx = Some(idx);
        first_cursor = scan;
      }
      if scan >= ctx.req_end {
        end_idx = idx;
        break;
      }
      scan = chunk_end;
    }
    let Some(first) = first_idx else {
      return Ok(0);
    };

    let mut hasher = is_full.then(|| ChecksumHasher::new(ctx.target.loc.checksum.alg));
    let mut cursor = first_cursor;
    let mut total_sent = 0_u64;
    let (key, target) = (ctx.key, ctx.target);
    let mut make_chunk =
      |idx: usize| self.read_chunk_verified(key, target, idx, target.chunks[idx]);
    // Fetch and deliver the first intersecting chunk before launching bounded prefetch.
    let mut ring = PrefetchRing::new(first + 1, end_idx);

    for chunk_idx in first..end_idx {
      revalidate_read_extent(
        self,
        key,
        target,
        ctx.revalidate_every,
        &mut ctx.last_verified_at,
      )
      .await?;
      let chunk = target.chunks[chunk_idx];
      let plain = if chunk_idx == first {
        make_chunk(first).await.map_err(ObjErr::from)?
      } else {
        ring
          .next_item(&mut make_chunk)
          .await
          .ok_or_else(|| ObjErr::Backend("missing prefetched chunk".into()))?
          .map_err(ObjErr::from)?
      };
      verify_plain_chunk_len(&plain, chunk.raw_len)?;
      if let Some(h) = hasher.as_mut() {
        h.update(&plain);
      }
      let chunk_end = cursor + u64::from(chunk.raw_len);
      let slice_start = ctx.req_start.saturating_sub(cursor) as usize;
      let slice_end = (ctx.req_end.min(chunk_end) - cursor) as usize;
      total_sent = total_sent.saturating_add(
        deliver_buf_with_ring(
          &mut ring,
          plain,
          slice_start..slice_end,
          ctx.chunk_byte,
          &mut on_chunk,
        )
        .await?,
      );
      cursor = chunk_end;
    }

    if let Some(h) = hasher {
      let actual = h.finalize();
      if actual != ctx.target.loc.checksum {
        return Err(ObjErr::Corrupt {
          expected: ctx.target.loc.checksum.value,
          actual: actual.value,
        });
      }
    }
    Ok(total_sent)
  }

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
  ) -> ObjResult<DirectTransferProbe<GuardedPinnedSource<B::PinnedFile, ExtentPinGuard>>> {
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
        file: GuardedPinnedSource::new(file, read_pin),
        file_offset,
        len,
        checksum,
        bitrot,
      }),
      DirectTransferProbe::StreamTransform {
        reason,
        len,
        checksum,
      } => Ok(DirectTransferProbe::StreamTransform {
        reason,
        len,
        checksum,
      }),
    }
  }
}
