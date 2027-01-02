//! Chunk-mapped `Raw` range reads and compressed-chunk slice extraction for `PoolCluster`.

use core::cell::RefCell;

use anydb_spi_obj::{CodecKind, ObjErr, ObjKey, ObjStore, RangeSpec};
use crc32c_simd::crc32c;
use ec_simd::{ByteRange, map_range};
use hio_exec::join_wave;

use super::{ShardReadReq, acquire_read_budget, clamp_u32_u64, clamp_u32_usize};
use crate::{
  catalog::make_chunk_shard_key,
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  health::{ShardReadCost, ShardReadRepair},
  hedged::{
    CONCURRENT_BATCH_MAX, ClockMark, HedgeCandidate, HedgeOpts, ReadQuorumOpts,
    read_quorum_hedged_opts, read_with_timeout,
  },
  io::{ReadTarget, copy_plan_slices, merge_shard_spans},
  types::{ChunkMeta, PoolCodec},
};

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Reads an exact byte slice `[off, off + len)` pinned to the committed version.
  ///
  /// For `Raw` chunks, maps hit chunk slices directly via `ec_simd::map_range` sub-shard reads.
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
    let _read_pin = self.pin_read_target(key, target);
    let (req_start, req_end) = range.resolve(target.loc.orig_len)?;
    let req_len = usize::try_from(req_end - req_start).map_err(|_| {
      PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: usize::MAX,
        actual: usize::MAX,
      })
    })?;
    if let Some(inline) = target.inline_data.as_deref() {
      target.loc.checksum.verify(inline)?;
      return Ok(inline[req_start as usize..req_end as usize].to_vec());
    }
    let total_raw: u64 = target.chunks.iter().map(|c| u64::from(c.raw_len)).sum();
    if total_raw != target.loc.orig_len {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: clamp_u32_u64(target.loc.orig_len),
        actual: clamp_u32_u64(total_raw),
      }));
    }
    let (read_budget, max_unary_read_bytes) = {
      let st = self.state.borrow();
      (st.read_budget.clone(), st.cfg.max_unary_read_bytes)
    };
    if req_len > max_unary_read_bytes {
      return Err(PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: max_unary_read_bytes,
        actual: req_len,
      }));
    }
    let _budget_permit = acquire_read_budget(&read_budget, req_len).await?;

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
    if out_cursor != req_len {
      return Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: clamp_u32_usize(req_len),
        actual: clamp_u32_usize(out_cursor),
      }));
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

    let mut out = vec![0_u8; req_len];
    let raw_hits: Vec<&HitChunk> = hits
      .iter()
      .filter(|h| h.chunk.codec == CodecKind::Raw)
      .collect();
    let raw_results = join_wave(
      raw_hits.iter().map(|hit| {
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
      }),
      CONCURRENT_BATCH_MAX,
    )
    .await;
    for (hit, res) in raw_hits.iter().zip(raw_results) {
      let part = res?;
      let slice_len = hit.slice_end - hit.slice_start;
      out[hit.out_off..hit.out_off + slice_len].copy_from_slice(&part);
    }

    let comp_hits: Vec<&HitChunk> = hits
      .iter()
      .filter(|h| h.chunk.codec != CodecKind::Raw)
      .collect();
    let comp_results = join_wave(
      comp_hits
        .iter()
        .map(|hit| self.read_chunk_reconstructed(key, target, hit.chunk_idx, hit.chunk)),
      CONCURRENT_BATCH_MAX,
    )
    .await;
    for (hit, res) in comp_hits.iter().zip(comp_results) {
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
    let (r_start, r_end) = range.resolve(chunk_raw_len)?;
    let r_off = usize::try_from(r_start).map_err(|_| PoolErr::Obj(ObjErr::InvalidRange))?;
    let r_end_usize = usize::try_from(r_end).map_err(|_| PoolErr::Obj(ObjErr::InvalidRange))?;
    let r_len = r_end_usize - r_off;
    let full_chunk = r_start == 0 && r_end == chunk_raw_len;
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
          if buf.len() != r_len {
            self.record_drive_err(ep);
            return Err(PoolErr::Obj(ObjErr::Corrupt {
              expected: clamp_u32_usize(r_len),
              actual: clamp_u32_usize(buf.len()),
            }));
          }
          if full_chunk {
            let actual = crc32c(&buf);
            if actual != chunk.stored_crc32c {
              self.record_drive_corrupt(ep);
              return Err(PoolErr::Obj(ObjErr::Corrupt {
                expected: chunk.stored_crc32c,
                actual,
              }));
            }
          }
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
    let byte_range = ByteRange::new(r_start, r_end - r_start);
    let plan_li = map_range(&profile, chunk_raw_len, byte_range)?;
    let unit = profile.shard_stripe_byte();
    let quorum = usize::from(profile.data_cnt);
    let total_slots = target.drive_li.len();
    let avail_drives = target.drive_li.iter().filter(|(_, d)| d.is_some()).count();
    let slice_hedge = self.resolve_range_hedge_delay(&target.drive_li, hedge_delay);
    let slice_timeout = if avail_drives > quorum && !slice_hedge.is_zero() {
      slice_hedge.min(read_timeout)
    } else {
      read_timeout
    };
    let is_hedge_slice =
      avail_drives > quorum && !slice_hedge.is_zero() && slice_timeout < read_timeout;
    let repair = ShardReadRepair::default();
    let repair_ref = &repair;
    let mut out = vec![0_u8; r_len];
    let mut chunk_failed = vec![false; total_slots];
    let spans = merge_shard_spans(&plan_li);
    let mut span_off = vec![0_u64; total_slots];
    let mut span_candidates = Vec::with_capacity(spans.len());
    for span in &spans {
      span_off[span.shard_idx] = span.off;
      let Some((ep, Some(drive))) = target.drive_li.get(span.shard_idx) else {
        chunk_failed[span.shard_idx] = true;
        continue;
      };
      span_candidates.push(HedgeCandidate {
        shard_idx: span.shard_idx,
        endpoint: ep.as_ref(),
        ctx: (
          drive,
          RangeSpec {
            off: span.off,
            len: span.len as u32,
          },
          span.len,
        ),
      });
    }

    // Read each intersected data shard frame once with early `2 * P95` slice deadline.
    let merged = read_quorum_hedged_opts(
      ReadQuorumOpts {
        hedge: HedgeOpts {
          quorum: span_candidates.len(),
          total_slots,
          read_timeout: slice_timeout,
          hedge_delay: if is_hedge_slice {
            slice_hedge
          } else {
            hedge_delay
          },
          slow_threshold,
        },
        is_hedge_slice,
      },
      &span_candidates,
      |(drive, req, expected_len), shard_idx| async move {
        let shard_key = make_chunk_shard_key(
          loc.pool_id,
          loc.set_id,
          loc.version,
          chunk_idx,
          key,
          shard_idx,
        )?;
        let res = match drive.range_read(&shard_key, req).await {
          Ok(chunk) if chunk.len() == expected_len => Ok(chunk),
          Ok(chunk) => Err(ObjErr::Corrupt {
            expected: expected_len as u32,
            actual: chunk.len() as u32,
          }),
          Err(err) => Err(err),
        };
        if let Err(ref err) = res {
          repair_ref.observe_err(err);
        }
        res
      },
      |ep, elapsed| self.record_drive_ok(ep, elapsed),
      |ep| self.record_drive_slow(ep),
      |ep| self.record_drive_err(ep),
    )
    .await;
    for span in &spans {
      if merged[span.shard_idx].is_none() {
        chunk_failed[span.shard_idx] = true;
      }
    }
    let mut repair_enqueued = false;

    for plan in &plan_li {
      if copy_plan_slices(plan, &merged, &span_off, &mut out) {
        continue;
      }
      repair_enqueued = true;
      self.enqueue_repair_durable_or_mem(key).await;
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
      let mut stripe_with_cost = Vec::with_capacity(total_slots);
      let mut healthy_avail = 0_usize;
      {
        let st = self.state.borrow();
        for (shard_idx, (ep, drive_opt)) in target.drive_li.iter().enumerate() {
          if chunk_failed[shard_idx] {
            continue;
          }
          let Some(drive) = drive_opt.as_ref() else {
            continue;
          };
          healthy_avail += 1;
          let rank = st
            .read_cost_map
            .get(ep.as_ref())
            .map_or(ShardReadCost::Unknown.rank(), |c| c.rank());
          stripe_with_cost.push((
            rank,
            HedgeCandidate {
              shard_idx,
              endpoint: ep.as_ref(),
              ctx: drive,
            },
          ));
        }
      }
      stripe_with_cost.sort_by_key(|(rank, cand)| (*rank, cand.shard_idx));
      let mut stripe_candidates: Vec<_> = stripe_with_cost.into_iter().map(|(_, c)| c).collect();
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
        if have_cnt <= quorum {
          return false;
        }
        let pool = self.state.borrow().shard_pool.clone();
        let Ok(slab) = target.codec.encode_slab(buf, &pool) else {
          return false;
        };
        let ok = had_stripe.iter().enumerate().all(|(idx, &had)| {
          !had
            || stripe_shards[idx]
              .as_deref()
              .is_some_and(|got| got == slab.shard(idx))
        });
        slab.recycle_into(&pool);
        ok
      });
      let Some(rebuilt) = verified else {
        let full = Box::pin(self.read_chunk_reconstructed(key, target, chunk_idx, chunk)).await?;
        return Ok(full[r_off..r_end_usize].to_vec());
      };
      for slice in &plan.slice_li {
        let inner_off = (slice.shard_off - plan.stripe_idx * (unit as u64)) as usize;
        let src_start = slice.shard_idx * stripe_shard_len + inner_off;
        out[slice.out_off..slice.out_off + slice.len]
          .copy_from_slice(&rebuilt[src_start..src_start + slice.len]);
      }
    }

    if full_chunk && crc32c(&out) != chunk.stored_crc32c {
      if !repair_enqueued {
        self.enqueue_repair_durable_or_mem(key).await;
      }
      return Box::pin(self.read_chunk_reconstructed(key, target, chunk_idx, chunk)).await;
    }

    if !repair_enqueued && repair.needed(true) {
      self.enqueue_repair_durable_or_mem(key).await;
    }

    Ok(out)
  }
}
