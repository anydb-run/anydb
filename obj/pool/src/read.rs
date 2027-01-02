//! Hedged chunked EC reads, post-compression CRC32C verification, decompression, and range reads.

mod budget;
mod probe;
mod range;

use core::{cell::RefCell, ops::Range};
use std::time::Duration;

use anydb_spi_obj::{ChecksumAlg, CodecKind, ObjData, ObjErr, ObjKey, ObjStore, RangeSpec};
pub(crate) use budget::{acquire_read_budget, budget_usage, new_read_budget};
use crc32c_simd::crc32c;
use ec_stripe::EcErr;
use hio_exec::join_wave;
use probe::{ExcludeProbeReq, SubsetProbe, VerifiedSubsetReq, find_verified_subset};

use crate::{
  catalog::make_chunk_shard_key,
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  health::{DriveHealth, ShardReadCost, ShardReadRepair},
  hedged::{HedgeCandidate, HedgeOpts, merge_shard_slots, read_quorum_hedged},
  io::{ReadTarget, loc_to_meta, to_tier_codec, verify_chunk_crc_and_raw_len},
  types::{ChunkMeta, ObjLocator, PoolCodec},
};

const MAX_SUBSET_TRIALS: usize = 256;
const MAX_UNARY_SHARD_READ_BYTES: usize = 4 * 1024 * 1024;
const GET_EC_WAVE_CHUNKS: usize = 4;

#[inline]
fn clamp_u32_u64(v: u64) -> u32 {
  let mut out = u32::MAX;
  if let Ok(n) = u32::try_from(v) {
    out = n;
  }
  out
}

#[inline]
fn clamp_u32_usize(v: usize) -> u32 {
  let mut out = u32::MAX;
  if let Ok(n) = u32::try_from(v) {
    out = n;
  }
  out
}

impl<B, M> PoolCluster<B, M> {
  /// Returns `(in_use_bytes, limit_bytes)` for this cluster's read memory budget.
  #[must_use]
  pub fn read_budget_usage(&self) -> (usize, usize) {
    budget_usage(&self.state.borrow().read_budget)
  }
}

async fn read_shard_chunked<B: ObjStore>(
  drive: &B,
  shard_key: &ObjKey,
  expected_len: usize,
) -> Result<Vec<u8>, ObjErr> {
  let mut buf = Vec::with_capacity(expected_len);
  let mut off = 0_u64;
  while buf.len() < expected_len {
    let remaining = expected_len - buf.len();
    let req_len = remaining.min(MAX_UNARY_SHARD_READ_BYTES) as u32;
    let part = drive
      .range_read(shard_key, RangeSpec { off, len: req_len })
      .await?;
    if part.is_empty() || part.len() > req_len as usize {
      return Err(ObjErr::Corrupt {
        expected: expected_len as u32,
        actual: buf.len().saturating_add(part.len()) as u32,
      });
    }
    buf.extend_from_slice(&part);
    off = off.saturating_add(part.len() as u64);
  }
  Ok(buf)
}

#[derive(Clone, Copy)]
pub(super) struct ShardReadReq<'a> {
  key: &'a ObjKey,
  loc: ObjLocator,
  chunk_idx: usize,
  range: Option<RangeSpec>,
  expected_len: usize,
}

#[derive(Default)]
struct ShardFetchProbe<'a> {
  tried: Option<&'a RefCell<Vec<bool>>>,
  repair: Option<&'a ShardReadRepair>,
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

  pub(super) async fn fetch_shard_candidates(
    &self,
    req: ShardReadReq<'_>,
    opts: HedgeOpts,
    candidates: &[HedgeCandidate<'_, &B>],
    tried: Option<&RefCell<Vec<bool>>>,
  ) -> Vec<Option<Vec<u8>>> {
    self
      .fetch_shard_candidates_with_probe(
        req,
        opts,
        candidates,
        ShardFetchProbe {
          tried,
          repair: None,
        },
      )
      .await
  }

  async fn fetch_shard_candidates_with_probe(
    &self,
    req: ShardReadReq<'_>,
    mut opts: HedgeOpts,
    candidates: &[HedgeCandidate<'_, &B>],
    probe: ShardFetchProbe<'_>,
  ) -> Vec<Option<Vec<u8>>> {
    opts.hedge_delay = self.resolve_candidate_hedge_delay(opts, candidates);
    read_quorum_hedged(
      opts,
      candidates,
      |drive, shard_idx| {
        if let Some(flags) = probe.tried {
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
          let res: Result<Vec<u8>, ObjErr> = async {
            let data = match req.range {
              Some(spec) => drive.range_read(&shard_key, spec).await?,
              None if req.expected_len > MAX_UNARY_SHARD_READ_BYTES => {
                read_shard_chunked(drive, &shard_key, req.expected_len).await?
              }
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
          .await;
          if let Err(ref err) = res
            && let Some(rep) = probe.repair
          {
            rep.observe_err(err);
          }
          res
        }
      },
      |ep, elapsed| self.record_drive_ok(ep, elapsed),
      |ep| self.record_drive_slow(ep),
      |ep| self.record_drive_err(ep),
    )
    .await
  }

  pub(super) async fn fill_remaining_and_fallback(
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

  pub(super) async fn read_chunk_reconstructed(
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

    // Prioritize healthy/returning/transient-suspect drives ordered by static read cost
    // ahead of corrupt-suspect and circuit-open fallback drives.
    let mut ordered = Vec::with_capacity(total_slots);
    {
      let st = self.state.borrow();
      for (shard_idx, (ep, drive_opt)) in target.drive_li.iter().enumerate() {
        let Some(ctx) = drive_opt.as_ref() else {
          continue;
        };
        let cand = HedgeCandidate {
          shard_idx,
          endpoint: ep.as_ref(),
          ctx,
        };
        let cost_rank = st
          .read_cost_map
          .get(ep.as_ref())
          .map_or(ShardReadCost::Unknown.rank(), |c| c.rank());
        let tier = match st.health_map.get(ep.as_ref()) {
          Some(tracker) if tracker.health() == DriveHealth::CircuitOpen => 2_u8,
          Some(tracker) if tracker.is_corrupt_suspect() => 1_u8,
          _ => 0_u8,
        };
        ordered.push((tier, cost_rank, cand));
      }
    }
    ordered.sort_by_key(|(tier, rank, cand)| (*tier, *rank, cand.shard_idx));
    let candidates: Vec<_> = ordered.into_iter().map(|(_, _, c)| c).collect();

    let req = ShardReadReq {
      key,
      loc: target.loc,
      chunk_idx,
      range: None,
      expected_len,
    };
    let tried_primary = RefCell::new(vec![false; total_slots]);
    let repair = ShardReadRepair::default();
    let opts = HedgeOpts {
      quorum,
      total_slots,
      read_timeout,
      hedge_delay,
      slow_threshold,
    };
    let mut shard_li = self
      .fetch_shard_candidates_with_probe(
        req,
        opts,
        &candidates,
        ShardFetchProbe {
          tried: Some(&tried_primary),
          repair: Some(&repair),
        },
      )
      .await;

    let raw_present: Vec<bool> = shard_li.iter().map(Option::is_some).collect();
    if raw_present.iter().filter(|b| **b).count() >= quorum
      && let Ok(stored) = target
        .codec
        .reconstruct_data(&mut shard_li, chunk.stored_len as usize)
      && crc32c(&stored) == chunk.stored_crc32c
    {
      let need_repair = repair.needed(true) || candidates.len() < total_slots || {
        let tried = tried_primary.borrow();
        tried
          .iter()
          .zip(&raw_present)
          .any(|(&was_tried, &ok)| was_tried && !ok)
      };
      if need_repair {
        self.enqueue_repair_durable_or_mem(key).await;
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
    let mut probe = SubsetProbe::new(total_slots, quorum);
    let (data, chosen) = find_verified_subset(
      VerifiedSubsetReq {
        codec: &target.codec,
        present: &present,
        quorum,
        init_err,
        stored_len: chunk.stored_len as usize,
        expected: chunk.stored_crc32c,
      },
      &mut shard_li,
      &mut probe,
    )?;
    let found_corrupt = self.flag_corrupt_excluded_drives(
      target,
      &mut shard_li,
      ExcludeProbeReq {
        present: &present,
        chosen: &chosen,
        chunk,
      },
      &mut probe,
    );
    if repair.needed(true) || found_corrupt || present.len() < total_slots {
      self.enqueue_repair_durable_or_mem(key).await;
    }
    Ok(data)
  }

  pub(super) async fn read_chunk_verified(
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
    let _read_pin = self.pin_read_target(key, &target);
    let (read_budget, max_unary_read_bytes) = {
      let st = self.state.borrow();
      (st.read_budget.clone(), st.cfg.max_unary_read_bytes)
    };
    let orig_len = usize::try_from(target.loc.orig_len).map_err(|_| {
      PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: max_unary_read_bytes,
        actual: usize::MAX,
      })
    })?;
    if orig_len > max_unary_read_bytes {
      return Err(PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: max_unary_read_bytes,
        actual: orig_len,
      }));
    }
    if let Some(inline) = target.inline_data {
      target.loc.checksum.verify(&inline)?;
      return Ok((target.loc, inline));
    }
    if target.chunks.len() == 1 {
      let chunk = target.chunks[0];
      let stored_len = usize::try_from(chunk.stored_len).map_err(|_| {
        PoolErr::Obj(ObjErr::PayloadTooLarge {
          limit: max_unary_read_bytes,
          actual: usize::MAX,
        })
      })?;
      let budget_limit = read_budget.limit();
      if orig_len > budget_limit {
        return Err(PoolErr::Obj(ObjErr::PayloadTooLarge {
          limit: budget_limit,
          actual: orig_len,
        }));
      }
      let need = if chunk.codec == CodecKind::Raw {
        orig_len.max(stored_len)
      } else {
        orig_len.saturating_add(stored_len)
      };
      let _budget_permit = acquire_read_budget(&read_budget, need.min(budget_limit)).await?;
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
            expected: clamp_u32_u64(target.loc.orig_len),
            actual: clamp_u32_usize(out.len()),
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
        expected: clamp_u32_u64(target.loc.orig_len),
        actual: clamp_u32_u64(total_raw),
      }));
    }
    let budget_limit = read_budget.limit();
    if orig_len > budget_limit {
      return Err(PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: budget_limit,
        actual: orig_len,
      }));
    }
    let mut wave_chunks = GET_EC_WAVE_CHUNKS.max(1);
    let max_wave_stored = |width: usize| -> usize {
      target
        .chunks
        .chunks(width)
        .map(|w| {
          w.iter()
            .fold(0_usize, |acc, c| acc.saturating_add(c.stored_len as usize))
        })
        .fold(0_usize, usize::max)
    };
    let mut wave_working = max_wave_stored(wave_chunks);
    if orig_len.saturating_add(wave_working) > budget_limit {
      wave_chunks = 1;
      wave_working = max_wave_stored(1);
    }
    let reserve = orig_len.saturating_add(wave_working).min(budget_limit);
    let _budget_permit = acquire_read_budget(&read_budget, reserve).await?;

    let mut out = vec![0_u8; orig_len];
    let mut cursor = 0_usize;
    let full_crc32c = target.loc.checksum.alg == ChecksumAlg::Crc32c;
    // Decode bounded waves immediately into `out` so reconstructed chunk buffers never accumulate to 2x orig_len.
    for (wave_idx, chunk_slice) in target.chunks.chunks(wave_chunks).enumerate() {
      let base_idx = wave_idx * wave_chunks;
      let wave_results = join_wave(
        chunk_slice.iter().enumerate().map(|(offset, &chunk)| {
          self.read_chunk_reconstructed(key, &target, base_idx + offset, chunk)
        }),
        wave_chunks,
      )
      .await;
      for (&chunk, res) in chunk_slice.iter().zip(wave_results) {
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
    }
    target.loc.checksum.verify(&out)?;
    Ok((target.loc, out))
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
          .decode_ref(
            to_tier_codec(chunk.codec),
            stored,
            chunk.raw_len as usize,
            None,
          )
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
