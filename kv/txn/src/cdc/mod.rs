//! Persistent WAL-backed shard CDC reader, deduplication, `resolved_ts` gating, and multi-shard merge.

mod decode;
mod intent;
mod merge;
mod wave;

use core::{cell::RefCell, slice::from_ref};
use std::{collections::BTreeMap, rc::Rc};

use anydb_kv_lsm::LsmEngine;
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcPage, KvErr};
use anydb_spi_obj::ObjStore;
use decode::{
  CachedDecodedSeg, MvccGroupedMap, decode_segment_sorted, push_wal_records_into_grouped_filtered,
  summarize_wal_records,
};
use hio_trait::FsExtDriver;
use hlc_clock::HlcTs;
pub(crate) use intent::compute_shard_resolved_bound_cached;
use intent::{IntentSyncCtx, MAX_WAL_SEG_SUMMARIES, WalSegSummary, sync_shard_intents};
pub use intent::{ShardWalCdcCache, resolved_ts_from_bounds};
pub use merge::merge_shard_cdc_pages;
use merge::{
  CdcPollFilter, SettledCount, drain_ordered_events, merge_decoded_seg_into_grouped,
  try_emit_decoded_seg_direct,
};
use wave::{WaveReadCtx, WaveReadOut, check_seg_continuity, read_missing_wal_wave};

use crate::participant::map_lsm_err;

/// Cached decoded WAL segment summary tuple `(first_seq, last_seq, min_ts, max_ts)`.
pub type SegSummary = (u64, u64, Option<HlcTs>, Option<HlcTs>);

/// Single-shard persistent CDC poll response paired with its `resolved_ts` watermark.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardCdcPage {
  /// Ordered committed events strictly after `after` (or `>= after.commit_ts` if `include_same_ts`).
  pub page: CdcPage,
  /// Authoritative shard resolved timestamp ceiling (`HlcTs::new(u64::MAX, u32::MAX)` when idle).
  pub resolved_ts: HlcTs,
}

/// Structured shard CDC poll error preserving expired-cursor identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CdcPollErr {
  /// Requested cursor precedes the shard's retained WAL window with a truncation gap.
  Expired(CdcCursor),
  /// Underlying storage or parameter error.
  Kv(KvErr),
}

impl From<CdcPollErr> for KvErr {
  fn from(err: CdcPollErr) -> Self {
    match err {
      CdcPollErr::Expired(earliest) => Self::CdcCursorExpired {
        earliest: Box::new(earliest),
      },
      CdcPollErr::Kv(e) => e,
    }
  }
}

#[inline]
fn push_cand(
  single_cand: &mut Option<(HlcTs, u64, usize)>,
  multi_cands: &mut Vec<(HlcTs, u64, usize)>,
  cand: (HlcTs, u64, usize),
) {
  if multi_cands.is_empty() {
    if let Some(first) = *single_cand {
      multi_cands.push(first);
      multi_cands.push(cand);
      *single_cand = None;
    } else {
      *single_cand = Some(cand);
    }
  } else {
    multi_cands.push(cand);
  }
}

/// Polls persistent + pending WAL CDC events from one shard [`LsmEngine`] without a cache.
pub async fn poll_shard_cdc_raw<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  after: CdcCursor,
  limit: usize,
  include_same_ts: bool,
) -> Result<ShardCdcPage, CdcPollErr> {
  let cache = RefCell::new(ShardWalCdcCache::new());
  poll_shard_cdc_cached(engine, &cache, after, limit, include_same_ts).await
}

/// Polls persistent + pending WAL CDC events from one shard [`LsmEngine`] using `cache`.
pub async fn poll_shard_cdc_cached<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  cache: &RefCell<ShardWalCdcCache>,
  after: CdcCursor,
  limit: usize,
  include_same_ts: bool,
) -> Result<ShardCdcPage, CdcPollErr> {
  if limit == 0 {
    let (resolved_ts, _) = compute_shard_resolved_bound_cached(engine, cache).await?;
    return Ok(ShardCdcPage {
      page: CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      },
      resolved_ts,
    });
  }

  let meta = engine
    .list_wal_window_meta()
    .await
    .map_err(|e| CdcPollErr::Kv(map_lsm_err(e)))?;

  let mut has_prefix_gap = meta.has_prefix_gap;
  let mut sealed_has_prefix_gap = false;
  let mut sealed_seg_read_missed = false;
  let first_live = meta.sealed_seg_li.first().map(|&(s, _)| s);
  cache
    .borrow_mut()
    .evict_before(meta.min_retained_seq, first_live);

  let (
    verified_start,
    mut prev_last_seq,
    mut earliest_seg_ts,
    cached_all_ready,
    intents_seeded,
    current_intent_seq,
  ) = {
    let c = cache.borrow();
    let vp = c.verified_prefix_len;
    let ev = c.evicted.len;
    let ev_ok = if ev == 0 {
      true
    } else {
      c.evicted.max_ts.is_none_or(|m| m < after.commit_ts)
        && meta.min_retained_seq == c.evicted.min_retained_seq
        && ev <= meta.sealed_seg_li.len()
        && meta.sealed_seg_li[0].0 == c.evicted.first_seq
        && meta.sealed_seg_li[ev - 1].0 == c.evicted.last_first_seq
    };
    let prefix_ok = ev_ok
      && vp > 0
      && meta.min_retained_seq == c.verified_min_retained
      && ev + vp <= meta.sealed_seg_li.len()
      && vp <= c.seg_li.len()
      && meta.sealed_seg_li[ev].0 == c.verified_first_seq
      && meta.sealed_seg_li[ev + vp - 1].0 == c.verified_last_seq
      && c
        .seg_li
        .front()
        .is_some_and(|s| s.first_seq == c.verified_first_seq)
      && c
        .seg_li
        .get(vp - 1)
        .is_some_and(|s| s.first_seq == c.verified_last_seq);
    if prefix_ok {
      if c.verified_has_prefix_gap || c.evicted.has_prefix_gap {
        sealed_has_prefix_gap = true;
        has_prefix_gap = true;
      }
      let vs = ev + vp;
      let all_ready = vs == meta.sealed_seg_li.len() && c.seg_li.len() == vp;
      (
        vs,
        Some(c.verified_last_wal_seq),
        c.verified_earliest_ts,
        all_ready,
        c.intents_seeded,
        c.intent_seq,
      )
    } else {
      (0, None, None, false, c.intents_seeded, c.intent_seq)
    }
  };
  let need_intent_track =
    intents_seeded && current_intent_seq >= meta.min_retained_seq.saturating_sub(1);

  let mut read_out = WaveReadOut {
    newly_read_summaries: Vec::new(),
    newly_read_segs: BTreeMap::new(),
    has_prefix_gap,
    sealed_seg_read_missed,
  };
  let mut fallback_summaries: Option<Vec<(WalSegSummary, usize)>> = None;
  let mut fallback_seg_slots: Option<Vec<Option<WalSegSummary>>> = None;
  let mut fallback_scan_start = 0_usize;
  let mut skipped_evicted_prefix = false;

  if !cached_all_ready && verified_start > 0 {
    let tail_len = meta.sealed_seg_li.len() - verified_start;
    let mut tail_summaries: Vec<(WalSegSummary, usize)> = Vec::with_capacity(tail_len);
    if tail_len == 1 {
      let (first_seq, ref obj_key) = meta.sealed_seg_li[verified_start];
      let (cached_opt, from_seg_li) = {
        let c = cache.borrow();
        match c.seg_summary_struct(first_seq) {
          Some(s) => (Some(s), true),
          None => (c.staged_summary(first_seq), false),
        }
      };
      let summary_opt = match cached_opt {
        Some(s) => {
          if !from_seg_li {
            read_out.newly_read_summaries.push(s);
          }
          Some(s)
        }
        None => match engine
          .read_wal_segment(first_seq, obj_key)
          .await
          .map_err(|e| CdcPollErr::Kv(map_lsm_err(e)))?
        {
          None => {
            read_out.has_prefix_gap = true;
            read_out.sealed_seg_read_missed = true;
            None
          }
          Some(rec_li) => {
            let s = summarize_wal_records(first_seq, &rec_li, meta.min_retained_seq);
            read_out.newly_read_summaries.push(s);
            if s.max_ts.is_some_and(|m| m >= after.commit_ts)
              || (need_intent_track && s.last_seq > current_intent_seq)
            {
              read_out
                .newly_read_segs
                .insert(first_seq, (s.last_seq, rec_li));
            }
            Some(s)
          }
        },
      };
      if let Some(summary) = summary_opt {
        if check_seg_continuity(engine, prev_last_seq, summary.first_seq)? {
          read_out.has_prefix_gap = true;
          sealed_has_prefix_gap = true;
        }
        prev_last_seq = Some(summary.last_seq);
        if let Some(t) = summary.min_ts {
          earliest_seg_ts = Some(earliest_seg_ts.map_or(t, |prev| prev.min(t)));
        }
        tail_summaries.push((summary, verified_start));
      }
    } else {
      let mut tail_slots: Vec<Option<WalSegSummary>> = vec![None; tail_len];
      let mut in_seg_li: Vec<bool> = vec![false; tail_len];
      let mut missing_indices: Vec<usize> = Vec::new();
      {
        let c = cache.borrow();
        for (rel_idx, &(first_seq, _)) in meta.sealed_seg_li[verified_start..].iter().enumerate() {
          if let Some(s) = c.seg_summary_struct(first_seq) {
            tail_slots[rel_idx] = Some(s);
            in_seg_li[rel_idx] = true;
          } else if let Some(s) = c.staged_summary(first_seq) {
            tail_slots[rel_idx] = Some(s);
          } else {
            missing_indices.push(rel_idx);
          }
        }
      }
      if missing_indices.len() == 1 {
        let rel_idx = missing_indices[0];
        let (first_seq, ref obj_key) = meta.sealed_seg_li[verified_start + rel_idx];
        match engine
          .read_wal_segment(first_seq, obj_key)
          .await
          .map_err(|e| CdcPollErr::Kv(map_lsm_err(e)))?
        {
          None => {
            read_out.has_prefix_gap = true;
            read_out.sealed_seg_read_missed = true;
          }
          Some(rec_li) => {
            let s = summarize_wal_records(first_seq, &rec_li, meta.min_retained_seq);
            tail_slots[rel_idx] = Some(s);
            if s.max_ts.is_some_and(|m| m >= after.commit_ts)
              || (need_intent_track && s.last_seq > current_intent_seq)
            {
              read_out
                .newly_read_segs
                .insert(first_seq, (s.last_seq, rec_li));
            }
          }
        }
      } else if missing_indices.len() > 1 {
        let wave_ctx = WaveReadCtx {
          engine,
          cache,
          meta: &meta,
          after_ts: after.commit_ts,
          need_intent_track,
          current_intent_seq,
        };
        read_missing_wal_wave(
          &wave_ctx,
          verified_start,
          &missing_indices,
          &mut tail_slots,
          &mut read_out,
          false,
        )
        .await?;
      }
      for (rel_idx, slot) in tail_slots.into_iter().enumerate() {
        let Some(summary) = slot else {
          continue;
        };
        if !in_seg_li[rel_idx] {
          read_out.newly_read_summaries.push(summary);
        }
        if check_seg_continuity(engine, prev_last_seq, summary.first_seq)? {
          read_out.has_prefix_gap = true;
          sealed_has_prefix_gap = true;
        }
        prev_last_seq = Some(summary.last_seq);
        if let Some(t) = summary.min_ts {
          earliest_seg_ts = Some(earliest_seg_ts.map_or(t, |prev| prev.min(t)));
        }
        tail_summaries.push((summary, verified_start + rel_idx));
      }
    }
    if read_out.sealed_seg_read_missed {
      let c = cache.borrow();
      let ev = c.evicted.len;
      let vp = verified_start - ev;
      let mut all = Vec::with_capacity(vp + tail_summaries.len());
      for (i, &s) in c.seg_li.iter().take(vp).enumerate() {
        all.push((s, ev + i));
      }
      all.extend(tail_summaries);
      fallback_summaries = Some(all);
    } else if !read_out.newly_read_summaries.is_empty() {
      let c = cache.borrow();
      let evict_cnt = (c.seg_li.len() + read_out.newly_read_summaries.len())
        .saturating_sub(MAX_WAL_SEG_SUMMARIES);
      if evict_cnt > 0 {
        let evicted_from_seg_li = evict_cnt.min(c.seg_li.len());
        let evicted_from_new = evict_cnt.saturating_sub(c.seg_li.len());
        let seg_li_has_cand = evicted_from_seg_li > 0
          && c
            .prefix_max_ts
            .get(evicted_from_seg_li - 1)
            .copied()
            .flatten()
            .is_some_and(|m| m >= after.commit_ts);
        let new_has_cand = read_out
          .newly_read_summaries
          .iter()
          .take(evicted_from_new)
          .any(|s| s.max_ts.is_some_and(|m| m >= after.commit_ts));
        if seg_li_has_cand || new_has_cand {
          let ev = c.evicted.len;
          let mut all = Vec::with_capacity(c.seg_li.len() + tail_summaries.len());
          for (i, &s) in c.seg_li.iter().enumerate() {
            all.push((s, ev + i));
          }
          all.extend(tail_summaries);
          fallback_summaries = Some(all);
        }
      }
    }
  } else if !cached_all_ready && !meta.sealed_seg_li.is_empty() {
    let scan_start = {
      let c = cache.borrow();
      let ev = c.evicted.len;
      let can_skip = ev > 0
        && meta.min_retained_seq == c.evicted.min_retained_seq
        && ev <= meta.sealed_seg_li.len()
        && meta.sealed_seg_li[0].0 == c.evicted.first_seq
        && meta.sealed_seg_li[ev - 1].0 == c.evicted.last_first_seq
        && c.evicted.max_ts.is_none_or(|m| m < after.commit_ts);
      if can_skip {
        skipped_evicted_prefix = true;
        prev_last_seq = Some(c.evicted.last_wal_seq);
        earliest_seg_ts = c.evicted.earliest_ts;
        if c.evicted.has_prefix_gap {
          read_out.has_prefix_gap = true;
          sealed_has_prefix_gap = true;
        }
        ev
      } else {
        0
      }
    };
    fallback_scan_start = scan_start;

    let tail_len = meta.sealed_seg_li.len() - scan_start;
    let mut seg_slots: Vec<Option<WalSegSummary>> = vec![None; tail_len];
    let mut missing_indices: Vec<usize> = Vec::new();
    {
      let c = cache.borrow();
      if !c.seg_li.is_empty() {
        let mut i = 0_usize;
        let mut j = 0_usize;
        while i < tail_len && j < c.seg_li.len() {
          let ms = meta.sealed_seg_li[scan_start + i].0;
          let cs = c.seg_li[j].first_seq;
          if ms == cs {
            seg_slots[i] = Some(c.seg_li[j]);
            i += 1;
            j += 1;
          } else if ms < cs {
            i += 1;
          } else {
            j += 1;
          }
        }
      }
      for (rel_idx, slot) in seg_slots.iter_mut().enumerate() {
        if slot.is_none() {
          let first_seq = meta.sealed_seg_li[scan_start + rel_idx].0;
          if let Some(s) = c.staged_summary(first_seq) {
            *slot = Some(s);
          } else {
            missing_indices.push(rel_idx);
          }
        }
      }
    }

    if !missing_indices.is_empty() {
      let wave_ctx = WaveReadCtx {
        engine,
        cache,
        meta: &meta,
        after_ts: after.commit_ts,
        need_intent_track,
        current_intent_seq,
      };
      read_missing_wal_wave(
        &wave_ctx,
        scan_start,
        &missing_indices,
        &mut seg_slots,
        &mut read_out,
        true,
      )
      .await?;
    }

    for slot in &seg_slots {
      let Some(summary) = *slot else {
        continue;
      };
      if check_seg_continuity(engine, prev_last_seq, summary.first_seq)? {
        read_out.has_prefix_gap = true;
        sealed_has_prefix_gap = true;
      }
      prev_last_seq = Some(summary.last_seq);
      if let Some(t) = summary.min_ts {
        earliest_seg_ts = Some(earliest_seg_ts.map_or(t, |prev| prev.min(t)));
      }
    }
    if read_out.sealed_seg_read_missed {
      let mut all = Vec::with_capacity(seg_slots.len());
      for (rel_idx, slot) in seg_slots.into_iter().enumerate() {
        if let Some(s) = slot {
          all.push((s, scan_start + rel_idx));
        }
      }
      fallback_summaries = Some(all);
    } else {
      fallback_seg_slots = Some(seg_slots);
    }
  }

  has_prefix_gap = read_out.has_prefix_gap;
  sealed_seg_read_missed = read_out.sealed_seg_read_missed;
  let newly_read_summaries = read_out.newly_read_summaries;
  let newly_read_segs = read_out.newly_read_segs;

  let last_wal_seq = meta
    .pending_li
    .last()
    .map(|r| r.seq)
    .or(prev_last_seq)
    .unwrap_or(0);

  sync_shard_intents(
    engine,
    cache,
    &IntentSyncCtx {
      meta: &meta,
      sealed_segs: &meta.sealed_seg_li,
      newly_read_segs: &newly_read_segs,
      last_wal_seq,
      force_reseed: sealed_seg_read_missed,
    },
  )
  .await?;

  let mut cache_matches_sealed = !sealed_seg_read_missed && fallback_summaries.is_none();
  if !cached_all_ready {
    if let Some(seg_slots) = fallback_seg_slots {
      let summaries: Vec<WalSegSummary> = seg_slots.into_iter().flatten().collect();
      let evicted_has_cand = {
        let mut c = cache.borrow_mut();
        if skipped_evicted_prefix {
          c.extend_tail_window(&summaries, meta.min_retained_seq, meta.low_watermark_seq);
        } else {
          c.rebuild_tail_window(&summaries, meta.min_retained_seq, meta.low_watermark_seq);
        }
        c.evicted.max_ts.is_some_and(|m| m >= after.commit_ts)
      };
      if evicted_has_cand {
        cache_matches_sealed = false;
        let mut all = Vec::with_capacity(summaries.len());
        for (rel_idx, s) in summaries.into_iter().enumerate() {
          all.push((s, fallback_scan_start + rel_idx));
        }
        fallback_summaries = Some(all);
      }
    } else if verified_start > 0 && !sealed_seg_read_missed {
      let mut c = cache.borrow_mut();
      for s in newly_read_summaries {
        c.push_verified_tail(s, meta.min_retained_seq, meta.low_watermark_seq);
      }
      if c.evicted.len + c.seg_li.len() == meta.sealed_seg_li.len() && !c.seg_li.is_empty() {
        c.verified_prefix_len = c.seg_li.len();
        c.verified_first_seq = meta.sealed_seg_li[c.evicted.len].0;
        c.verified_last_seq = meta.sealed_seg_li[meta.sealed_seg_li.len() - 1].0;
        c.verified_last_wal_seq = prev_last_seq.unwrap_or(0);
        c.verified_min_retained = meta.min_retained_seq;
        c.verified_has_prefix_gap = sealed_has_prefix_gap || c.evicted.has_prefix_gap;
        c.verified_earliest_ts = earliest_seg_ts;
        c.clear_staged_summaries();
      } else if fallback_summaries.is_none() {
        cache_matches_sealed = false;
        let ev = c.evicted.len;
        let mut all = Vec::with_capacity(meta.sealed_seg_li.len().saturating_sub(ev));
        for (idx, &(first_seq, _)) in meta.sealed_seg_li.iter().enumerate().skip(ev) {
          if let Some(s) = c.seg_summary_struct(first_seq) {
            all.push((s, idx));
          }
        }
        fallback_summaries = Some(all);
      }
    } else {
      let mut c = cache.borrow_mut();
      for s in newly_read_summaries {
        c.insert(s);
      }
      c.verified_prefix_len = 0;
    }
  }

  let min_in_flight = engine
    .min_in_flight_commit_ts()
    .map(|(ms, log)| HlcTs::new(ms, log));
  let mut resolved_ts = resolved_ts_from_bounds(cache.borrow().min_intent_ts(), min_in_flight);
  let mut strict_lt_ts = min_in_flight;

  let mut filter = CdcPollFilter {
    after,
    include_same_ts,
    resolved_ts,
    strict_lt_ts,
    after_ts_seq_base: 0,
  };
  let mut grouped = MvccGroupedMap::new();
  let pending_min = prev_last_seq.map_or(meta.min_retained_seq, |s| s.saturating_add(1));
  let pending_earliest_ts = push_wal_records_into_grouped_filtered(
    &meta.pending_li,
    pending_min,
    &filter,
    has_prefix_gap,
    &mut grouped,
  )?;

  if has_prefix_gap {
    let earliest_ts = match (earliest_seg_ts, pending_earliest_ts) {
      (Some(a), Some(b)) => Some(a.min(b)),
      (a, b) => a.or(b),
    };
    let Some(first_ts) = earliest_ts else {
      return Err(CdcPollErr::Expired(after));
    };
    let first_cur = CdcCursor::new(first_ts, 1);
    let expired = if include_same_ts {
      after == CdcCursor::ZERO || after.commit_ts < first_ts
    } else {
      after < first_cur
    };
    if expired {
      return Err(CdcPollErr::Expired(first_cur));
    }
  }

  // Filter and sort sealed segments by `(min_ts, first_seq)` so pagination only decodes `O(limit)`.
  let mut single_cand: Option<(HlcTs, u64, usize)> = None;
  let mut multi_cands: Vec<(HlcTs, u64, usize)> = Vec::new();
  if let Some(ref segs) = fallback_summaries {
    for &(s, idx) in segs {
      let (Some(min_ts), Some(max_ts)) = (s.min_ts, s.max_ts) else {
        continue;
      };
      if max_ts < after.commit_ts {
        continue;
      }
      if min_ts > resolved_ts || strict_lt_ts.is_some_and(|b| min_ts >= b) {
        continue;
      }
      push_cand(
        &mut single_cand,
        &mut multi_cands,
        (min_ts, s.first_seq, idx),
      );
    }
  } else if cache_matches_sealed && !meta.sealed_seg_li.is_empty() {
    let c = cache.borrow();
    let ev = c.evicted.len;
    let first_cand = c
      .prefix_max_ts
      .partition_point(|&m| m.is_none_or(|ts| ts < after.commit_ts));
    for (rel_idx, s) in c.seg_li.range(first_cand..).enumerate() {
      let idx = ev + first_cand + rel_idx;
      let (Some(min_ts), Some(max_ts)) = (s.min_ts, s.max_ts) else {
        continue;
      };
      if max_ts < after.commit_ts {
        continue;
      }
      if min_ts > resolved_ts || strict_lt_ts.is_some_and(|b| min_ts >= b) {
        continue;
      }
      push_cand(
        &mut single_cand,
        &mut multi_cands,
        (min_ts, s.first_seq, idx),
      );
    }
  }
  if !multi_cands.is_empty() {
    multi_cands.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
  }
  let cands: &[(HlcTs, u64, usize)] = if !multi_cands.is_empty() {
    &multi_cands
  } else if let Some(ref one) = single_cand {
    from_ref(one)
  } else {
    &[]
  };

  let needed_plus_one = limit.saturating_add(1);
  let mut settled = SettledCount::new(needed_plus_one);
  for (cand_pos, &(_, first_seq, idx)) in cands.iter().enumerate() {
    let cached_hit = cache.borrow().get_decoded(first_seq, meta.min_retained_seq);
    let decoded_li = match cached_hit {
      Some(li) => li,
      None => {
        let rec_li = if let Some((_, cached_rec_li)) = newly_read_segs.get(&first_seq) {
          Rc::clone(cached_rec_li)
        } else {
          let (_, ref obj_key) = meta.sealed_seg_li[idx];
          let Some(rec_li) = engine
            .read_wal_segment(first_seq, obj_key)
            .await
            .map_err(|e| CdcPollErr::Kv(map_lsm_err(e)))?
          else {
            return Err(CdcPollErr::Expired(after));
          };
          // Refresh resolved bounds after a cold WAL read `.await` in case an earlier intent landed.
          let (post_resolved, post_in_flight) =
            compute_shard_resolved_bound_cached(engine, cache).await?;
          if post_resolved < resolved_ts {
            resolved_ts = post_resolved;
            filter.resolved_ts = post_resolved;
          }
          if let Some(post_if) = post_in_flight {
            let next_lt = Some(strict_lt_ts.map_or(post_if, |prev| prev.min(post_if)));
            strict_lt_ts = next_lt;
            filter.strict_lt_ts = next_lt;
          }
          rec_li
        };
        let evs = decode_segment_sorted(&rec_li, meta.min_retained_seq)?;
        cache.borrow_mut().insert_decoded(first_seq, evs.clone());
        evs
      }
    };
    let next_seg_min_ts = cands.get(cand_pos + 1).map(|&(ts, ..)| ts);
    if grouped.is_empty()
      && let Some((event_li, has_more)) =
        try_emit_decoded_seg_direct(&decoded_li, &filter, limit, next_seg_min_ts)
    {
      let next_cursor = event_li.last().map_or(after, CdcEvent::cursor);
      return Ok(ShardCdcPage {
        page: CdcPage {
          event_li,
          next_cursor,
          has_more,
        },
        resolved_ts,
      });
    }
    if merge_decoded_seg_into_grouped(
      &decoded_li,
      &mut grouped,
      &mut filter,
      &mut settled,
      next_seg_min_ts,
    ) {
      break;
    }

    if let Some(next_min_ts) = next_seg_min_ts
      && settled.count_before(&grouped, &filter, next_min_ts, Some(next_min_ts)) >= needed_plus_one
    {
      break;
    }
  }

  let (event_li, has_more) = drain_ordered_events(grouped, &filter, limit);
  let next_cursor = event_li.last().map_or(after, CdcEvent::cursor);
  Ok(ShardCdcPage {
    page: CdcPage {
      event_li,
      next_cursor,
      has_more,
    },
    resolved_ts,
  })
}
