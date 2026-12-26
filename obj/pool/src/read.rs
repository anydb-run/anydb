//! Hedged chunked EC reads, post-compression CRC32C verification, decompression, and range reads.

use core::{cell::RefCell, ops::Range};
use std::time::Duration;

use anydb_obj_ec::{EcErr, map_range};
use anydb_spi_obj::{ChecksumAlg, CodecKind, ObjData, ObjErr, ObjKey, ObjStore, RangeSpec};
use crc32c_simd::crc32c;

use crate::{
  catalog::make_chunk_shard_key,
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  hedged::{
    CONCURRENT_BATCH_MAX, ClockMark, HedgeCandidate, HedgeOpts, find_valid_k_subset,
    join_boxed_concurrent, merge_shard_slots, read_quorum_hedged, read_with_timeout,
  },
  io::{ReadTarget, loc_to_meta, to_tier_codec, verify_chunk_crc_and_raw_len},
  types::{ChunkMeta, ObjLocator, PoolCodec},
};

const MAX_SUBSET_TRIALS: usize = 256;

#[derive(Clone, Copy)]
struct ShardReadReq<'a> {
  key: &'a ObjKey,
  loc: ObjLocator,
  chunk_idx: usize,
  range: Option<RangeSpec>,
  expected_len: usize,
}

fn try_reconstruct_verified_subset(
  codec: &PoolCodec,
  shard_li: &[Option<Vec<u8>>],
  work_li: &mut [Option<Vec<u8>>],
  subset: &[usize],
  stored_len: usize,
  expected: u32,
) -> PoolResult<Vec<u8>> {
  work_li.iter_mut().for_each(|s| *s = None);
  for &idx in subset {
    work_li[idx] = shard_li[idx].clone();
  }
  let data = codec.reconstruct_data(work_li, stored_len)?;
  let actual = crc32c(&data);
  if actual != expected {
    return Err(PoolErr::Obj(ObjErr::Corrupt { expected, actual }));
  }
  Ok(data)
}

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

  async fn fetch_shard_candidates(
    &self,
    req: ShardReadReq<'_>,
    opts: HedgeOpts,
    candidates: &[HedgeCandidate<'_, &B>],
    tried: Option<&RefCell<Vec<bool>>>,
  ) -> Vec<Option<Vec<u8>>> {
    read_quorum_hedged(
      opts,
      candidates,
      |drive, shard_idx| {
        if let Some(flags) = tried {
          flags.borrow_mut()[shard_idx] = true;
        }
        async move {
          let shard_key = make_chunk_shard_key(
            req.loc.pool_id,
            req.loc.set_id,
            req.loc.version,
            req.chunk_idx,
            req.key,
            shard_idx,
          )?;
          let data = match req.range {
            Some(spec) => drive.range_read(&shard_key, spec).await?,
            None => drive.get(&shard_key).await?.data,
          };
          if data.len() != req.expected_len {
            return Err(ObjErr::Corrupt {
              expected: req.expected_len as u32,
              actual: data.len() as u32,
            });
          }
          Ok(data)
        }
      },
      |ep, elapsed| self.record_drive_ok(ep, elapsed),
      |ep| self.record_drive_slow(ep),
      |ep| self.record_drive_err(ep),
    )
    .await
  }

  async fn fill_remaining_and_fallback(
    &self,
    req: ShardReadReq<'_>,
    target: &ReadTarget<B>,
    shard_li: &mut [Option<Vec<u8>>],
    skip_primary: &[bool],
  ) {
    let (read_timeout, _, slow_threshold) = self.read_timings();
    for (drives, skip) in [
      (&target.drive_li, Some(skip_primary)),
      (&target.fallback_li, None),
    ] {
      let extra: Vec<_> = drives
        .iter()
        .enumerate()
        .filter_map(|(shard_idx, (ep, drive_opt))| {
          let skipped = skip.is_some_and(|flags| flags[shard_idx]);
          if shard_li[shard_idx].is_some() || skipped {
            return None;
          }
          drive_opt.as_ref().map(|ctx| HedgeCandidate {
            shard_idx,
            endpoint: ep.as_ref(),
            ctx,
          })
        })
        .collect();
      if extra.is_empty() {
        continue;
      }
      let opts = HedgeOpts {
        quorum: extra.len(),
        total_slots: shard_li.len(),
        read_timeout,
        hedge_delay: Duration::ZERO,
        slow_threshold,
      };
      let mut fetched = self.fetch_shard_candidates(req, opts, &extra, None).await;
      merge_shard_slots(shard_li, &mut fetched);
    }
  }

  fn flag_corrupt_excluded_drives(
    &self,
    target: &ReadTarget<B>,
    shard_li: &[Option<Vec<u8>>],
    present: &[usize],
    chosen: &[usize],
    chunk: ChunkMeta,
  ) -> bool {
    if chosen.is_empty() || present.len() <= chosen.len() {
      return false;
    }
    let mut found_corrupt = false;
    let mut chosen_mask = vec![false; shard_li.len()];
    for &idx in chosen {
      chosen_mask[idx] = true;
    }
    let mut probe = chosen.to_vec();
    let mut work = vec![None; shard_li.len()];
    for &bad_idx in present {
      if chosen_mask[bad_idx] {
        continue;
      }
      probe[0] = bad_idx;
      if try_reconstruct_verified_subset(
        &target.codec,
        shard_li,
        &mut work,
        &probe,
        chunk.stored_len as usize,
        chunk.stored_crc32c,
      )
      .is_err()
      {
        found_corrupt = true;
        if let Some(ep) = target
          .drive_li
          .get(bad_idx)
          .and_then(|(ep, d)| d.as_ref().map(|_| ep.as_ref()))
          .or_else(|| {
            target
              .fallback_li
              .get(bad_idx)
              .and_then(|(ep, d)| d.as_ref().map(|_| ep.as_ref()))
          })
        {
          self.record_drive_corrupt(ep);
        }
      }
    }
    found_corrupt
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
    let expected_len = match &target.codec {
      PoolCodec::Direct { .. } => chunk.stored_len as usize,
      PoolCodec::Ec(ec) => ec.profile().shard_len(u64::from(chunk.stored_len)) as usize,
    };
    let (read_timeout, hedge_delay, slow_threshold) = self.read_timings();

    let mut candidates = Vec::with_capacity(total_slots);
    for (shard_idx, (ep, drive_opt)) in target.drive_li.iter().enumerate() {
      if let Some(ctx) = drive_opt.as_ref() {
        candidates.push(HedgeCandidate {
          shard_idx,
          endpoint: ep.as_ref(),
          ctx,
        });
      }
    }

    let req = ShardReadReq {
      key,
      loc: target.loc,
      chunk_idx,
      range: None,
      expected_len,
    };
    let tried_primary = RefCell::new(vec![false; total_slots]);
    let opts = HedgeOpts {
      quorum,
      total_slots,
      read_timeout,
      hedge_delay,
      slow_threshold,
    };
    let mut shard_li = self
      .fetch_shard_candidates(req, opts, &candidates, Some(&tried_primary))
      .await;

    let raw_present: Vec<bool> = shard_li.iter().map(Option::is_some).collect();
    if raw_present.iter().filter(|b| **b).count() >= quorum
      && let Ok(stored) = target
        .codec
        .reconstruct_data(&mut shard_li, chunk.stored_len as usize)
      && crc32c(&stored) == chunk.stored_crc32c
    {
      if raw_present.iter().any(|&ok| !ok) {
        self.enqueue_repair_key(key);
      }
      return Ok(stored);
    }
    for (slot, had) in shard_li.iter_mut().zip(&raw_present) {
      if !*had {
        *slot = None;
      }
    }

    let skip_primary = tried_primary.into_inner();
    self
      .fill_remaining_and_fallback(req, target, &mut shard_li, &skip_primary)
      .await;

    let present: Vec<usize> = shard_li
      .iter()
      .enumerate()
      .filter_map(|(idx, slot)| slot.as_ref().map(|_| idx))
      .collect();
    let init_err = PoolErr::Ec(EcErr::TooManyMissing {
      missing: total_slots.saturating_sub(present.len()),
      max_parity: total_slots.saturating_sub(quorum),
    });
    if present.len() < quorum {
      return Err(init_err);
    }
    let mut work = vec![None; total_slots];
    let (data, chosen) =
      find_valid_k_subset(&present, quorum, MAX_SUBSET_TRIALS, init_err, |sub| {
        try_reconstruct_verified_subset(
          &target.codec,
          &shard_li,
          &mut work,
          sub,
          chunk.stored_len as usize,
          chunk.stored_crc32c,
        )
      })?;
    let found_corrupt =
      self.flag_corrupt_excluded_drives(target, &shard_li, &present, &chosen, chunk);
    if found_corrupt || present.len() < total_slots {
      self.enqueue_repair_key(key);
    }
    Ok(data)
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
          hit.chunk,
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
    chunk: ChunkMeta,
    range: RangeSpec,
  ) -> PoolResult<Vec<u8>> {
    let chunk_raw_len = u64::from(chunk.raw_len);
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
    let mut chunk_failed = vec![false; target.drive_li.len()];

    for plan in plan_li {
      let mut slice_candidates = Vec::with_capacity(plan.slice_li.len());
      let mut slice_complete = true;
      for slice in &plan.slice_li {
        if chunk_failed.get(slice.shard_idx).copied().unwrap_or(false) {
          slice_complete = false;
          break;
        }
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
              return Err(ObjErr::Corrupt {
                expected: expected_len as u32,
                actual: chunk.len() as u32,
              });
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
            chunk_failed[slice.shard_idx] = true;
            slice_complete = false;
          }
        }
      }

      if !slice_complete {
        self.enqueue_repair_key(key);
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
        let mut healthy_avail = 0_usize;
        for (shard_idx, (ep, drive_opt)) in target.drive_li.iter().enumerate() {
          if chunk_failed[shard_idx] {
            continue;
          }
          let Some(drive) = drive_opt.as_ref() else {
            continue;
          };
          healthy_avail += 1;
          stripe_candidates.push(HedgeCandidate {
            shard_idx,
            endpoint: ep.as_ref(),
            ctx: drive,
          });
        }
        if healthy_avail < quorum {
          for (shard_idx, (ep, drive_opt)) in target.drive_li.iter().enumerate() {
            if !chunk_failed[shard_idx] {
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
        let want_quorum = if healthy_avail > quorum {
          quorum + 1
        } else {
          quorum
        };
        let req = ShardReadReq {
          key,
          loc,
          chunk_idx,
          range: Some(stripe_req),
          expected_len: stripe_shard_len,
        };
        let tried_stripe = RefCell::new(vec![false; target.drive_li.len()]);
        let mut stripe_shards = self
          .fetch_shard_candidates(
            req,
            HedgeOpts {
              quorum: want_quorum.min(stripe_candidates.len()),
              total_slots: target.drive_li.len(),
              read_timeout,
              hedge_delay,
              slow_threshold,
            },
            &stripe_candidates,
            Some(&tried_stripe),
          )
          .await;
        let skip_stripe = tried_stripe.into_inner();
        for idx in 0..chunk_failed.len() {
          if skip_stripe[idx] && stripe_shards[idx].is_none() {
            chunk_failed[idx] = true;
          }
        }
        let mut have_cnt = stripe_shards.iter().filter(|s| s.is_some()).count();
        if have_cnt < want_quorum {
          self
            .fill_remaining_and_fallback(req, target, &mut stripe_shards, &skip_stripe)
            .await;
          have_cnt = stripe_shards.iter().filter(|s| s.is_some()).count();
        }
        let stripe_len = (profile.stripe_byte as usize).min(
          chunk_raw_len.saturating_sub(plan.stripe_idx * u64::from(profile.stripe_byte)) as usize,
        );
        let had_stripe: Vec<bool> = stripe_shards.iter().map(Option::is_some).collect();
        let rebuilt = target
          .codec
          .reconstruct_data(&mut stripe_shards, stripe_len);
        let verified = rebuilt.ok().filter(|buf| {
          have_cnt <= quorum
            || target.codec.encode(buf).is_ok_and(|canonical| {
              had_stripe.iter().enumerate().all(|(idx, &had)| {
                !had
                  || stripe_shards[idx].as_deref().is_some_and(|got| {
                    canonical
                      .get(idx)
                      .is_some_and(|want| got == want.as_slice())
                  })
              })
            })
        });
        let Some(rebuilt) = verified else {
          let full = Box::pin(self.read_chunk_reconstructed(key, target, chunk_idx, chunk)).await?;
          let r_off = range.off as usize;
          return Ok(full[r_off..r_off + range.len as usize].to_vec());
        };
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

  pub(crate) fn decode_chunk_slice_into(
    &self,
    chunk: ChunkMeta,
    stored: &[u8],
    slice: Range<usize>,
    dst: &mut [u8],
    verify_stored_crc: bool,
  ) -> PoolResult<()> {
    verify_chunk_crc_and_raw_len(chunk, stored, verify_stored_crc)?;
    if chunk.codec == CodecKind::Raw {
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
