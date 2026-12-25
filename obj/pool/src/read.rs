//! Hedged chunked EC reads, post-compression CRC32C verification, decompression, and range reads.

use core::ops::Range;
use std::time::Duration;

use anydb_obj_ec::map_range;
use anydb_spi_obj::{ChecksumAlg, CodecKind, ObjData, ObjErr, ObjKey, ObjStore, RangeSpec};
use crc32c_simd::crc32c;

use crate::{
  catalog::make_chunk_shard_key,
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  hedged::{
    CONCURRENT_BATCH_MAX, ClockMark, HedgeCandidate, HedgeOpts, join_boxed_concurrent,
    read_quorum_hedged, read_with_timeout,
  },
  io::{ReadTarget, loc_to_meta, to_tier_codec},
  types::{ChunkMeta, ObjLocator, PoolCodec},
};

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Atomically reads payload and metadata for `key` from one committed generation.
  pub async fn get_ec_data(&self, key: &ObjKey) -> PoolResult<ObjData> {
    let (loc, data) = self.get_ec_versioned(key).await?;
    Ok(ObjData {
      meta: loc_to_meta(key.clone(), loc),
      data,
    })
  }

  /// Reads an entire object pinned to its committed version, reconstructing missing shards.
  pub async fn get_ec(&self, key: &ObjKey) -> PoolResult<Vec<u8>> {
    let (_, data) = self.get_ec_versioned(key).await?;
    Ok(data)
  }

  pub(crate) async fn read_chunk_reconstructed(
    &self,
    key: &ObjKey,
    target: &ReadTarget<B>,
    chunk_idx: usize,
    chunk: ChunkMeta,
  ) -> PoolResult<Vec<u8>> {
    let total_slots = target.drive_li.len();
    let quorum = usize::from(target.codec.profile().data_cnt);
    let (read_timeout, hedge_delay, slow_threshold) = self.read_timings();

    let mut candidates = Vec::with_capacity(total_slots);
    for (shard_idx, (ep, drive_opt)) in target.drive_li.iter().enumerate() {
      if let Some(drive) = drive_opt.as_ref() {
        candidates.push(HedgeCandidate {
          shard_idx,
          endpoint: ep.as_ref(),
          ctx: drive,
        });
      }
    }

    let loc = target.loc;
    let mut shard_li = read_quorum_hedged(
      HedgeOpts {
        quorum,
        total_slots,
        read_timeout,
        hedge_delay,
        slow_threshold,
      },
      &candidates,
      |drive, shard_idx| async move {
        let shard_key = make_chunk_shard_key(
          loc.pool_id,
          loc.set_id,
          loc.version,
          chunk_idx,
          key,
          shard_idx,
        )?;
        drive.get(&shard_key).await.map(|obj| obj.data)
      },
      |ep, elapsed| self.record_drive_ok(ep, elapsed),
      |ep| self.record_drive_slow(ep),
      |ep| self.record_drive_err(ep),
    )
    .await;
    match target
      .codec
      .reconstruct_data(&mut shard_li, chunk.stored_len as usize)
    {
      Ok(data) => Ok(data),
      Err(PoolErr::Ec(anydb_obj_ec::EcErr::TooManyMissing { .. })) => {
        let mut fb_candidates = Vec::new();
        for (shard_idx, (ep, drive_opt)) in target.fallback_li.iter().enumerate() {
          if shard_li[shard_idx].is_none()
            && let Some(drive) = drive_opt.as_ref()
          {
            fb_candidates.push(HedgeCandidate {
              shard_idx,
              endpoint: ep.as_ref(),
              ctx: drive,
            });
          }
        }
        if !fb_candidates.is_empty() {
          let have_cnt = shard_li.iter().filter(|s| s.is_some()).count();
          let missing_needed = quorum.saturating_sub(have_cnt).max(1);
          let mut fb_shards = read_quorum_hedged(
            HedgeOpts {
              quorum: missing_needed,
              total_slots,
              read_timeout,
              hedge_delay,
              slow_threshold,
            },
            &fb_candidates,
            |drive, shard_idx| async move {
              let shard_key = make_chunk_shard_key(
                loc.pool_id,
                loc.set_id,
                loc.version,
                chunk_idx,
                key,
                shard_idx,
              )?;
              drive.get(&shard_key).await.map(|obj| obj.data)
            },
            |ep, elapsed| self.record_drive_ok(ep, elapsed),
            |ep| self.record_drive_slow(ep),
            |ep| self.record_drive_err(ep),
          )
          .await;
          for (dst, src) in shard_li.iter_mut().zip(fb_shards.iter_mut()) {
            if dst.is_none() {
              *dst = src.take();
            }
          }
        }
        target
          .codec
          .reconstruct_data(&mut shard_li, chunk.stored_len as usize)
      }
      Err(err) => Err(err),
    }
  }

  pub(crate) async fn read_chunk_verified(
    &self,
    key: &ObjKey,
    target: &ReadTarget<B>,
    chunk_idx: usize,
    chunk: ChunkMeta,
  ) -> PoolResult<Vec<u8>> {
    let stored = Box::pin(self.read_chunk_reconstructed(key, target, chunk_idx, chunk)).await?;
    self.decode_chunk_owned(chunk, stored)
  }

  /// Reads an entire object returning both its pinned [`ObjLocator`] and verified payload.
  pub async fn get_ec_versioned(&self, key: &ObjKey) -> PoolResult<(ObjLocator, Vec<u8>)> {
    let target = self.resolve_for_read(key).await?;
    if let Some(inline) = target.inline_data {
      target.loc.checksum.verify(&inline)?;
      return Ok((target.loc, inline));
    }
    if target.chunks.len() == 1 {
      let chunk = target.chunks[0];
      let out = self.read_chunk_verified(key, &target, 0, chunk).await?;
      if chunk.codec == CodecKind::Raw && target.loc.checksum.alg == ChecksumAlg::Crc32c {
        if chunk.stored_crc32c != target.loc.checksum.value {
          return Err(PoolErr::Obj(ObjErr::Corrupt {
            expected: target.loc.checksum.value,
            actual: chunk.stored_crc32c,
          }));
        }
        if out.len() as u64 != target.loc.orig_len {
          return Err(PoolErr::Obj(ObjErr::Corrupt {
            expected: target.loc.orig_len as u32,
            actual: out.len() as u32,
          }));
        }
      } else {
        target.loc.checksum.verify(&out)?;
      }
      return Ok((target.loc, out));
    }

    let total_raw: u64 = target.chunks.iter().map(|c| u64::from(c.raw_len)).sum();
    if total_raw != target.loc.orig_len {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: target.loc.orig_len as u32,
        actual: total_raw as u32,
      }));
    }
    let mut out = vec![0_u8; target.loc.orig_len as usize];
    let mut base_idx = 0_usize;
    let mut cursor = 0_usize;
    let full_crc32c = target.loc.checksum.alg == ChecksumAlg::Crc32c;
    for wave in target.chunks.chunks(CONCURRENT_BATCH_MAX) {
      let wave_results = join_boxed_concurrent(
        wave
          .iter()
          .enumerate()
          .map(|(off, &chunk)| self.read_chunk_reconstructed(key, &target, base_idx + off, chunk)),
      )
      .await;
      for (&chunk, res) in wave.iter().zip(wave_results) {
        let stored = res?;
        let raw_len = chunk.raw_len as usize;
        // Skip redundant per-chunk CRC32C on Raw chunks because full-object CRC32C verifies `out`.
        let verify_stored_crc = !(chunk.codec == CodecKind::Raw && full_crc32c);
        self.decode_chunk_slice_into(
          chunk,
          &stored,
          0..raw_len,
          &mut out[cursor..cursor + raw_len],
          verify_stored_crc,
        )?;
        cursor += raw_len;
      }
      base_idx += wave.len();
    }
    target.loc.checksum.verify(&out)?;
    Ok((target.loc, out))
  }

  /// Reads an exact byte slice `[off, off + len)` pinned to the committed version.
  ///
  /// For `Raw` chunks, maps hit chunk slices directly via `ec::map_range` sub-shard reads.
  /// For compressed chunks, fetches and decompresses only hit logical chunks.
  pub async fn range_read_ec(&self, key: &ObjKey, range: RangeSpec) -> PoolResult<Vec<u8>> {
    let target = self.resolve_for_read(key).await?;
    self.range_read_pinned(key, &target, range).await
  }

  /// Reads an exact byte slice `[off, off + len)` using an already-resolved [`ReadTarget`],
  /// guaranteeing snapshot isolation across streamed range windows without re-querying metadata.
  pub(crate) async fn range_read_pinned(
    &self,
    key: &ObjKey,
    target: &ReadTarget<B>,
    range: RangeSpec,
  ) -> PoolResult<Vec<u8>> {
    let (req_start, req_end) = range.resolve(target.loc.orig_len)?;
    if let Some(inline) = target.inline_data.as_deref() {
      target.loc.checksum.verify(inline)?;
      return Ok(inline[req_start as usize..req_end as usize].to_vec());
    }

    struct HitChunk {
      chunk_idx: usize,
      chunk: ChunkMeta,
      slice_start: usize,
      slice_end: usize,
      out_off: usize,
    }

    let mut hits = Vec::new();
    let mut cursor = 0_u64;
    let mut out_cursor = 0_usize;

    for (chunk_idx, &chunk) in target.chunks.iter().enumerate() {
      let chunk_end = cursor + u64::from(chunk.raw_len);
      if chunk_end > req_start && cursor < req_end {
        let slice_start = req_start.saturating_sub(cursor) as usize;
        let slice_end = (req_end.min(chunk_end) - cursor) as usize;
        let slice_len = slice_end - slice_start;
        hits.push(HitChunk {
          chunk_idx,
          chunk,
          slice_start,
          slice_end,
          out_off: out_cursor,
        });
        out_cursor += slice_len;
      }
      cursor = chunk_end;
      if cursor >= req_end {
        break;
      }
    }

    if hits.len() == 1
      && hits[0].chunk.codec != CodecKind::Raw
      && hits[0].slice_start == 0
      && hits[0].slice_end == hits[0].chunk.raw_len as usize
    {
      return self
        .read_chunk_verified(key, target, hits[0].chunk_idx, hits[0].chunk)
        .await;
    }

    let mut out = vec![0_u8; range.len as usize];
    let raw_hits: Vec<&HitChunk> = hits
      .iter()
      .filter(|h| h.chunk.codec == CodecKind::Raw)
      .collect();
    for wave in raw_hits.chunks(CONCURRENT_BATCH_MAX) {
      let wave_results = join_boxed_concurrent(wave.iter().map(|hit| {
        let slice_len = hit.slice_end - hit.slice_start;
        self.range_read_raw_chunk(
          key,
          target,
          hit.chunk_idx,
          u64::from(hit.chunk.raw_len),
          RangeSpec {
            off: hit.slice_start as u64,
            len: slice_len as u32,
          },
        )
      }))
      .await;
      for (hit, res) in wave.iter().zip(wave_results) {
        let part = res?;
        let slice_len = hit.slice_end - hit.slice_start;
        out[hit.out_off..hit.out_off + slice_len].copy_from_slice(&part);
      }
    }

    let comp_hits: Vec<&HitChunk> = hits
      .iter()
      .filter(|h| h.chunk.codec != CodecKind::Raw)
      .collect();
    for wave in comp_hits.chunks(CONCURRENT_BATCH_MAX) {
      let wave_results = join_boxed_concurrent(
        wave
          .iter()
          .map(|hit| self.read_chunk_reconstructed(key, target, hit.chunk_idx, hit.chunk)),
      )
      .await;
      for (hit, res) in wave.iter().zip(wave_results) {
        let stored = res?;
        let slice_len = hit.slice_end - hit.slice_start;
        self.decode_chunk_slice_into(
          hit.chunk,
          &stored,
          hit.slice_start..hit.slice_end,
          &mut out[hit.out_off..hit.out_off + slice_len],
          true,
        )?;
      }
    }
    Ok(out)
  }

  pub(crate) async fn range_read_raw_chunk(
    &self,
    key: &ObjKey,
    target: &ReadTarget<B>,
    chunk_idx: usize,
    chunk_raw_len: u64,
    range: RangeSpec,
  ) -> PoolResult<Vec<u8>> {
    let loc = target.loc;
    let (read_timeout, hedge_delay, slow_threshold) = self.read_timings();

    if let PoolCodec::Direct { .. } = target.codec {
      let direct_drive = target
        .drive_li
        .first()
        .filter(|(_, d)| d.is_some())
        .or_else(|| target.fallback_li.first().filter(|(_, d)| d.is_some()));
      let Some((ep, Some(drive))) = direct_drive else {
        return Err(PoolErr::Obj(ObjErr::Backend(
          "single drive unavailable".into(),
        )));
      };
      let shard_key =
        make_chunk_shard_key(loc.pool_id, loc.set_id, loc.version, chunk_idx, key, 0)?;
      let started = ClockMark::now();
      return match read_with_timeout(read_timeout, drive.range_read(&shard_key, range)).await {
        Ok(buf) => {
          self.record_drive_ok(ep, started.elapsed(ClockMark::now()));
          Ok(buf)
        }
        Err(err) => {
          self.record_drive_err(ep);
          Err(err.into())
        }
      };
    }

    let profile = target.codec.profile();
    let plan_li = map_range(&profile, chunk_raw_len, range)?;
    let unit = profile.shard_stripe_byte();
    let quorum = usize::from(profile.data_cnt);
    let avail_drives = target.drive_li.iter().filter(|(_, d)| d.is_some()).count();
    let slice_timeout = if avail_drives > quorum && !hedge_delay.is_zero() {
      hedge_delay.min(read_timeout)
    } else {
      read_timeout
    };
    let mut out = vec![0_u8; range.len as usize];

    for plan in plan_li {
      let mut slice_candidates = Vec::with_capacity(plan.slice_li.len());
      let mut slice_complete = true;
      for slice in &plan.slice_li {
        let Some((ep, Some(drive))) = target.drive_li.get(slice.shard_idx) else {
          slice_complete = false;
          break;
        };
        let req = RangeSpec {
          off: slice.shard_off,
          len: slice.len as u32,
        };
        slice_candidates.push(HedgeCandidate {
          shard_idx: slice.shard_idx,
          endpoint: ep.as_ref(),
          ctx: (drive, req, slice.len),
        });
      }

      let mut failed_shards = vec![false; target.drive_li.len()];
      if slice_complete {
        let slice_res = read_quorum_hedged(
          HedgeOpts {
            quorum: plan.slice_li.len(),
            total_slots: target.drive_li.len(),
            read_timeout: slice_timeout,
            hedge_delay: Duration::ZERO,
            slow_threshold,
          },
          &slice_candidates,
          |(drive, req, expected_len), shard_idx| async move {
            let shard_key = make_chunk_shard_key(
              loc.pool_id,
              loc.set_id,
              loc.version,
              chunk_idx,
              key,
              shard_idx,
            )?;
            let chunk = drive.range_read(&shard_key, req).await?;
            if chunk.len() != expected_len {
              return Err(ObjErr::Backend("short shard slice read".into()));
            }
            Ok(chunk)
          },
          |ep, elapsed| self.record_drive_ok(ep, elapsed),
          |ep| self.record_drive_slow(ep),
          |ep| self.record_drive_err(ep),
        )
        .await;
        for slice in &plan.slice_li {
          if let Some(chunk) = &slice_res[slice.shard_idx] {
            out[slice.out_off..slice.out_off + slice.len].copy_from_slice(chunk);
          } else {
            failed_shards[slice.shard_idx] = true;
            slice_complete = false;
          }
        }
      }

      if !slice_complete {
        let total_stripes = chunk_raw_len.div_ceil(u64::from(profile.stripe_byte));
        let is_tail = plan.stripe_idx + 1 == total_stripes;
        let stripe_shard_len = if is_tail {
          profile.tail_shard_stripe_byte(chunk_raw_len)
        } else {
          unit
        };
        let stripe_req = RangeSpec {
          off: plan.stripe_idx * (unit as u64),
          len: stripe_shard_len as u32,
        };
        let mut stripe_candidates = Vec::with_capacity(target.drive_li.len());
        for prioritize_failed in [false, true] {
          for (shard_idx, (ep, drive_opt)) in target.drive_li.iter().enumerate() {
            if failed_shards[shard_idx] != prioritize_failed {
              continue;
            }
            let Some(drive) = drive_opt.as_ref() else {
              continue;
            };
            stripe_candidates.push(HedgeCandidate {
              shard_idx,
              endpoint: ep.as_ref(),
              ctx: drive,
            });
          }
        }
        let mut stripe_shards = read_quorum_hedged(
          HedgeOpts {
            quorum,
            total_slots: target.drive_li.len(),
            read_timeout,
            hedge_delay,
            slow_threshold,
          },
          &stripe_candidates,
          |drive, shard_idx| async move {
            let shard_key = make_chunk_shard_key(
              loc.pool_id,
              loc.set_id,
              loc.version,
              chunk_idx,
              key,
              shard_idx,
            )?;
            let chunk = drive.range_read(&shard_key, stripe_req).await?;
            if chunk.len() != stripe_shard_len {
              return Err(ObjErr::Backend("short stripe read".into()));
            }
            Ok(chunk)
          },
          |ep, elapsed| self.record_drive_ok(ep, elapsed),
          |ep| self.record_drive_slow(ep),
          |ep| self.record_drive_err(ep),
        )
        .await;
        let have_cnt = stripe_shards.iter().filter(|s| s.is_some()).count();
        if have_cnt < quorum {
          let mut fb_candidates = Vec::new();
          for (shard_idx, (ep, drive_opt)) in target.fallback_li.iter().enumerate() {
            if stripe_shards[shard_idx].is_none()
              && let Some(drive) = drive_opt.as_ref()
            {
              fb_candidates.push(HedgeCandidate {
                shard_idx,
                endpoint: ep.as_ref(),
                ctx: drive,
              });
            }
          }
          if !fb_candidates.is_empty() {
            let mut fb_shards = read_quorum_hedged(
              HedgeOpts {
                quorum: quorum - have_cnt,
                total_slots: target.drive_li.len(),
                read_timeout,
                hedge_delay,
                slow_threshold,
              },
              &fb_candidates,
              |drive, shard_idx| async move {
                let shard_key = make_chunk_shard_key(
                  loc.pool_id,
                  loc.set_id,
                  loc.version,
                  chunk_idx,
                  key,
                  shard_idx,
                )?;
                let chunk = drive.range_read(&shard_key, stripe_req).await?;
                if chunk.len() != stripe_shard_len {
                  return Err(ObjErr::Backend("short stripe read".into()));
                }
                Ok(chunk)
              },
              |ep, elapsed| self.record_drive_ok(ep, elapsed),
              |ep| self.record_drive_slow(ep),
              |ep| self.record_drive_err(ep),
            )
            .await;
            for (dst, src) in stripe_shards.iter_mut().zip(fb_shards.iter_mut()) {
              if dst.is_none() {
                *dst = src.take();
              }
            }
          }
        }
        let stripe_len = (profile.stripe_byte as usize).min(
          chunk_raw_len.saturating_sub(plan.stripe_idx * u64::from(profile.stripe_byte)) as usize,
        );
        let rebuilt = target
          .codec
          .reconstruct_data(&mut stripe_shards, stripe_len)?;
        for slice in &plan.slice_li {
          let inner_off = (slice.shard_off - plan.stripe_idx * (unit as u64)) as usize;
          let src_start = slice.shard_idx * stripe_shard_len + inner_off;
          out[slice.out_off..slice.out_off + slice.len]
            .copy_from_slice(&rebuilt[src_start..src_start + slice.len]);
        }
      }
    }

    Ok(out)
  }

  pub(crate) fn decode_chunk_owned(
    &self,
    chunk: ChunkMeta,
    stored: Vec<u8>,
  ) -> PoolResult<Vec<u8>> {
    let actual_crc = crc32c(&stored);
    if actual_crc != chunk.stored_crc32c {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: chunk.stored_crc32c,
        actual: actual_crc,
      }));
    }
    if chunk.codec == CodecKind::Raw {
      if stored.len() != chunk.raw_len as usize {
        return Err(PoolErr::Obj(ObjErr::Corrupt {
          expected: chunk.raw_len,
          actual: stored.len() as u32,
        }));
      }
      return Ok(stored);
    }
    self.with_codec(|codec_ref| {
      codec_ref
        .decode(to_tier_codec(chunk.codec), &stored, chunk.raw_len as usize)
        .map_err(|_| {
          PoolErr::Obj(ObjErr::Corrupt {
            expected: chunk.stored_crc32c,
            actual: 0,
          })
        })
    })
  }

  pub(crate) fn decode_chunk_slice_into(
    &self,
    chunk: ChunkMeta,
    stored: &[u8],
    slice: Range<usize>,
    dst: &mut [u8],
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
    if chunk.codec == CodecKind::Raw {
      if stored.len() != chunk.raw_len as usize {
        return Err(PoolErr::Obj(ObjErr::Corrupt {
          expected: chunk.raw_len,
          actual: stored.len() as u32,
        }));
      }
      dst.copy_from_slice(&stored[slice]);
      return Ok(());
    }
    self.with_codec(|codec_ref| {
      if slice.start == 0 && slice.end == chunk.raw_len as usize {
        codec_ref
          .decode_into(
            to_tier_codec(chunk.codec),
            stored,
            chunk.raw_len as usize,
            dst,
            None,
          )
          .map_err(|_| {
            PoolErr::Obj(ObjErr::Corrupt {
              expected: chunk.stored_crc32c,
              actual: 0,
            })
          })?;
      } else {
        let raw = codec_ref
          .decode_ref(to_tier_codec(chunk.codec), stored, chunk.raw_len as usize)
          .map_err(|_| {
            PoolErr::Obj(ObjErr::Corrupt {
              expected: chunk.stored_crc32c,
              actual: 0,
            })
          })?;
        dst.copy_from_slice(&raw[slice]);
      }
      Ok(())
    })
  }
}
