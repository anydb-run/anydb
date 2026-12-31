//! Persistent WAL-backed shard CDC reader, deduplication, `resolved_ts` gating, and multi-shard merge.

mod intent;
mod merge;

use core::{cell::RefCell, slice::from_ref};
use std::{collections::BTreeMap, rc::Rc};

use anydb_kv_format::{WAL_OP_PUT, WalRecord};
use anydb_kv_lsm::LsmEngine;
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcOp, CdcPage, KvErr};
use anydb_spi_obj::ObjStore;
use hio_trait::FsExtDriver;
use hlc_clock::HlcTs;
pub(crate) use intent::compute_shard_resolved_bound_cached;
use intent::{
  DecodedWalSegMap, IntentSyncCtx, MAX_WAL_SEG_SUMMARIES, WalSegSummary, sync_shard_intents,
};
pub use intent::{ShardWalCdcCache, resolved_ts_from_bounds};
pub use merge::merge_shard_cdc_pages;
use merge::{
  CdcPollFilter, count_ordered_events_before, drain_ordered_events, merge_decoded_seg_into_grouped,
  try_emit_decoded_seg_direct,
};

use crate::{
  mvcc::{decode_mvcc_key_into, decode_mvcc_ts_only, decode_mvcc_val_with_source},
  participant::map_lsm_err,
};

const NO_VAL_LEN: u32 = u32::MAX;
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

#[derive(Clone, Copy)]
pub(super) struct DecodedEventEntry {
  pub(super) start_ts: HlcTs,
  pub(super) commit_ts: HlcTs,
  key_off: u32,
  key_len: u32,
  val_off: u32,
  val_len: u32,
  pub(super) txn_source: u8,
  pub(super) op: CdcOp,
}

#[derive(Clone)]
pub(super) struct CachedDecodedSeg {
  pub(super) min_seq: u64,
  pub(super) entries: Rc<[DecodedEventEntry]>,
  arena: Rc<[u8]>,
}

impl CachedDecodedSeg {
  #[inline]
  pub(super) fn key_bytes(&self, entry: &DecodedEventEntry) -> &[u8] {
    arena_key(&self.arena, entry)
  }

  #[inline]
  pub(super) fn val_bytes(&self, entry: &DecodedEventEntry) -> Option<&[u8]> {
    if entry.val_len == NO_VAL_LEN {
      return None;
    }
    let start = entry.val_off as usize;
    Some(&self.arena[start..start + entry.val_len as usize])
  }
}

type MvccGroupedMap = BTreeMap<HlcTs, BTreeMap<Vec<u8>, (HlcTs, u8, CdcOp, Option<Vec<u8>>)>>;

fn mvcc_put_ops(rec_li: &[WalRecord], min_seq: u64) -> impl Iterator<Item = (&[u8], &[u8])> {
  let start = if rec_li.first().is_some_and(|r| r.seq < min_seq) {
    rec_li.partition_point(|r| r.seq < min_seq)
  } else {
    0
  };
  rec_li[start..]
    .iter()
    .flat_map(WalRecord::op_li)
    .filter(|op| op.kind == WAL_OP_PUT)
    .map(|op| (op.key.as_slice(), op.val.as_slice()))
}

fn push_wal_records_into_grouped_filtered(
  rec_li: &[WalRecord],
  min_seq: u64,
  filter: &CdcPollFilter,
  need_earliest_ts: bool,
  grouped: &mut MvccGroupedMap,
) -> Result<Option<HlcTs>, CdcPollErr> {
  let mut key_buf = Vec::new();
  let mut earliest_ts: Option<HlcTs> = None;
  for (raw_k, raw_v) in mvcc_put_ops(rec_li, min_seq) {
    let Some(commit_ts) = decode_mvcc_ts_only(raw_k) else {
      continue;
    };
    if need_earliest_ts {
      earliest_ts = Some(earliest_ts.map_or(commit_ts, |prev| prev.min(commit_ts)));
    }
    if commit_ts < filter.after.commit_ts
      || commit_ts > filter.resolved_ts
      || filter.strict_lt_ts.is_some_and(|b| commit_ts >= b)
    {
      continue;
    }
    let Some(decoded_ts) = decode_mvcc_key_into(raw_k, &mut key_buf) else {
      continue;
    };
    let (val_opt, txn_source) = decode_mvcc_val_with_source(raw_v)
      .ok_or_else(|| CdcPollErr::Kv(KvErr::Internal(Box::from("corrupt mvcc val in wal"))))?;
    let (cdc_op, val) = match val_opt {
      Some(v) => (CdcOp::Put, Some(v.to_vec())),
      None => (CdcOp::Delete, None),
    };
    let by_key = grouped.entry(decoded_ts).or_default();
    if let Some(slot) = by_key.get_mut(key_buf.as_slice()) {
      *slot = (decoded_ts, txn_source, cdc_op, val);
    } else {
      by_key.insert(key_buf.clone(), (decoded_ts, txn_source, cdc_op, val));
    }
  }
  Ok(earliest_ts)
}

#[inline]
fn arena_key<'a>(arena: &'a [u8], entry: &DecodedEventEntry) -> &'a [u8] {
  let start = entry.key_off as usize;
  let end = start + entry.key_len as usize;
  &arena[start..end]
}

fn to_u32_len(n: usize) -> Result<u32, CdcPollErr> {
  if n >= NO_VAL_LEN as usize {
    return Err(CdcPollErr::Kv(KvErr::Internal(Box::from(
      "cdc arena offset overflow",
    ))));
  }
  Ok(n as u32)
}

fn decode_segment_sorted(
  rec_li: &[WalRecord],
  min_seq: u64,
) -> Result<CachedDecodedSeg, CdcPollErr> {
  let (est_ops, est_bytes) = mvcc_put_ops(rec_li, min_seq)
    .fold((0_usize, 0_usize), |(cnt, bytes), (k, v)| {
      (cnt + 1, bytes + k.len() + v.len())
    });

  let mut arena = Vec::with_capacity(est_bytes);
  let mut entries: Vec<DecodedEventEntry> = Vec::with_capacity(est_ops);
  let mut key_buf = Vec::with_capacity(128);

  for (raw_k, raw_v) in mvcc_put_ops(rec_li, min_seq) {
    let Some(commit_ts) = decode_mvcc_key_into(raw_k, &mut key_buf) else {
      continue;
    };
    let (val_opt, txn_source) = decode_mvcc_val_with_source(raw_v)
      .ok_or_else(|| CdcPollErr::Kv(KvErr::Internal(Box::from("corrupt mvcc val in wal"))))?;
    let key_off = to_u32_len(arena.len())?;
    let key_len = to_u32_len(key_buf.len())?;
    arena.extend_from_slice(&key_buf);
    let (op, val_off, val_len) = match val_opt {
      Some(v) => {
        let off = to_u32_len(arena.len())?;
        let len = to_u32_len(v.len())?;
        arena.extend_from_slice(v);
        (CdcOp::Put, off, len)
      }
      None => (CdcOp::Delete, 0, NO_VAL_LEN),
    };
    entries.push(DecodedEventEntry {
      start_ts: commit_ts,
      commit_ts,
      key_off,
      key_len,
      val_off,
      val_len,
      txn_source,
      op,
    });
  }

  entries.sort_by(|a, b| {
    a.commit_ts
      .cmp(&b.commit_ts)
      .then_with(|| arena_key(&arena, a).cmp(arena_key(&arena, b)))
  });
  entries.dedup_by(|dup, kept| {
    if dup.commit_ts == kept.commit_ts && arena_key(&arena, dup) == arena_key(&arena, kept) {
      *kept = *dup;
      true
    } else {
      false
    }
  });

  Ok(CachedDecodedSeg {
    min_seq,
    entries: Rc::from(entries),
    arena: Rc::from(arena),
  })
}

fn summarize_wal_records(first_seq: u64, rec_li: &[WalRecord], min_seq: u64) -> WalSegSummary {
  let last_seq = rec_li.last().map_or(first_seq, |r| r.seq);
  let mut min_ts: Option<HlcTs> = None;
  let mut max_ts: Option<HlcTs> = None;
  for (raw_k, _) in mvcc_put_ops(rec_li, min_seq) {
    if let Some(ts) = decode_mvcc_ts_only(raw_k) {
      min_ts = Some(min_ts.map_or(ts, |prev| prev.min(ts)));
      max_ts = Some(max_ts.map_or(ts, |prev| prev.max(ts)));
    }
  }
  WalSegSummary {
    first_seq,
    last_seq,
    min_ts,
    max_ts,
  }
}

fn check_seg_continuity<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  prev_last_seq: Option<u64>,
  first_seq: u64,
) -> Result<bool, CdcPollErr> {
  let Some(prev) = prev_last_seq else {
    return Ok(false);
  };
  let expected = prev.saturating_add(1);
  if first_seq > expected {
    if first_seq <= engine.low_watermark_seq().max(1) {
      return Ok(true);
    }
    return Err(CdcPollErr::Kv(KvErr::Internal(
      format!("wal sequence gap during cdc poll: expected {expected}, actual {first_seq}").into(),
    )));
  }
  Ok(false)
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

  let (verified_start, mut prev_last_seq, mut earliest_seg_ts, cached_all_ready) = {
    let c = cache.borrow();
    let vp = c.verified_prefix_len;
    let prefix_ok = vp > 0
      && meta.min_retained_seq == c.verified_min_retained
      && meta.sealed_seg_li.len() <= MAX_WAL_SEG_SUMMARIES
      && vp <= meta.sealed_seg_li.len()
      && vp <= c.seg_li.len()
      && meta.sealed_seg_li[0].0 == c.verified_first_seq
      && meta.sealed_seg_li[vp - 1].0 == c.verified_last_seq
      && c
        .seg_li
        .front()
        .is_some_and(|s| s.first_seq == c.verified_first_seq)
      && c
        .seg_li
        .get(vp - 1)
        .is_some_and(|s| s.first_seq == c.verified_last_seq);
    if prefix_ok {
      if c.verified_has_prefix_gap {
        sealed_has_prefix_gap = true;
        has_prefix_gap = true;
      }
      let all_ready = vp == meta.sealed_seg_li.len() && c.seg_li.len() == vp;
      (
        vp,
        Some(c.verified_last_wal_seq),
        c.verified_earliest_ts,
        all_ready,
      )
    } else {
      (0, None, None, false)
    }
  };

  let mut newly_read_summaries: Vec<WalSegSummary> = Vec::new();
  let mut newly_read_segs: DecodedWalSegMap = BTreeMap::new();
  let mut fallback_summaries: Option<Vec<(WalSegSummary, usize)>> = None;

  if !cached_all_ready && verified_start > 0 {
    let tail_len = meta.sealed_seg_li.len() - verified_start;
    let mut tail_summaries: Vec<(WalSegSummary, usize)> = Vec::with_capacity(tail_len);
    for (rel_idx, (first_seq, obj_key)) in meta.sealed_seg_li[verified_start..].iter().enumerate() {
      let idx = verified_start + rel_idx;
      let cached_opt = cache.borrow().seg_summary_struct(*first_seq);
      let summary = match cached_opt {
        Some(s) => s,
        None => {
          let Some(rec_li) = engine
            .read_wal_segment(*first_seq, obj_key)
            .await
            .map_err(|e| CdcPollErr::Kv(map_lsm_err(e)))?
          else {
            has_prefix_gap = true;
            sealed_seg_read_missed = true;
            continue;
          };
          let s = summarize_wal_records(*first_seq, &rec_li, meta.min_retained_seq);
          newly_read_summaries.push(s);
          newly_read_segs.insert(*first_seq, (s.last_seq, rec_li));
          s
        }
      };
      if check_seg_continuity(engine, prev_last_seq, summary.first_seq)? {
        has_prefix_gap = true;
        sealed_has_prefix_gap = true;
      }
      prev_last_seq = Some(summary.last_seq);
      if let Some(t) = summary.min_ts {
        earliest_seg_ts = Some(earliest_seg_ts.map_or(t, |prev| prev.min(t)));
      }
      tail_summaries.push((summary, idx));
    }
    if sealed_seg_read_missed {
      let c = cache.borrow();
      let mut all = Vec::with_capacity(verified_start + tail_summaries.len());
      for (i, &s) in c.seg_li.iter().take(verified_start).enumerate() {
        all.push((s, i));
      }
      all.extend(tail_summaries);
      fallback_summaries = Some(all);
    }
  } else if !cached_all_ready && !meta.sealed_seg_li.is_empty() {
    let mut seg_slots: Vec<Option<WalSegSummary>> = vec![None; meta.sealed_seg_li.len()];
    {
      let c = cache.borrow();
      if !c.seg_li.is_empty() {
        let mut i = 0_usize;
        let mut j = 0_usize;
        while i < meta.sealed_seg_li.len() && j < c.seg_li.len() {
          let ms = meta.sealed_seg_li[i].0;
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
    }

    for (idx, slot) in seg_slots.iter_mut().enumerate() {
      let summary = match *slot {
        Some(s) => s,
        None => {
          let (first_seq, ref obj_key) = meta.sealed_seg_li[idx];
          let Some(rec_li) = engine
            .read_wal_segment(first_seq, obj_key)
            .await
            .map_err(|e| CdcPollErr::Kv(map_lsm_err(e)))?
          else {
            has_prefix_gap = true;
            sealed_seg_read_missed = true;
            continue;
          };
          let s = summarize_wal_records(first_seq, &rec_li, meta.min_retained_seq);
          *slot = Some(s);
          newly_read_summaries.push(s);
          newly_read_segs.insert(first_seq, (s.last_seq, rec_li));
          s
        }
      };
      if check_seg_continuity(engine, prev_last_seq, summary.first_seq)? {
        has_prefix_gap = true;
        sealed_has_prefix_gap = true;
      }
      prev_last_seq = Some(summary.last_seq);
      if let Some(t) = summary.min_ts {
        earliest_seg_ts = Some(earliest_seg_ts.map_or(t, |prev| prev.min(t)));
      }
    }
    if sealed_seg_read_missed || meta.sealed_seg_li.len() > MAX_WAL_SEG_SUMMARIES {
      let mut all = Vec::with_capacity(seg_slots.len());
      for (idx, slot) in seg_slots.into_iter().enumerate() {
        if let Some(s) = slot {
          all.push((s, idx));
        }
      }
      fallback_summaries = Some(all);
    }
  }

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

  let mut cache_matches_sealed = !sealed_seg_read_missed
    && fallback_summaries.is_none()
    && meta.sealed_seg_li.len() <= MAX_WAL_SEG_SUMMARIES;
  if !cached_all_ready {
    let mut c = cache.borrow_mut();
    for s in newly_read_summaries {
      c.insert(s);
    }
    if cache_matches_sealed && c.seg_li.len() == meta.sealed_seg_li.len() {
      if !meta.sealed_seg_li.is_empty() {
        c.verified_prefix_len = meta.sealed_seg_li.len();
        c.verified_first_seq = meta.sealed_seg_li[0].0;
        c.verified_last_seq = meta.sealed_seg_li[meta.sealed_seg_li.len() - 1].0;
        c.verified_last_wal_seq = prev_last_seq.unwrap_or(0);
        c.verified_min_retained = meta.min_retained_seq;
        c.verified_has_prefix_gap = sealed_has_prefix_gap;
        c.verified_earliest_ts = earliest_seg_ts;
      }
    } else if cache_matches_sealed {
      cache_matches_sealed = false;
      let mut all = Vec::with_capacity(meta.sealed_seg_li.len());
      for (idx, &(first_seq, _)) in meta.sealed_seg_li.iter().enumerate() {
        if let Some(s) = c.seg_summary_struct(first_seq) {
          all.push((s, idx));
        }
      }
      fallback_summaries = Some(all);
    }
  }

  let min_in_flight = engine
    .min_in_flight_commit_ts()
    .map(|(ms, log)| HlcTs::new(ms, log));
  let resolved_ts = resolved_ts_from_bounds(cache.borrow().min_intent_ts(), min_in_flight);
  let strict_lt_ts = min_in_flight;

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
    let first_cand = c
      .prefix_max_ts
      .partition_point(|&m| m.is_none_or(|ts| ts < after.commit_ts));
    for (rel_idx, s) in c.seg_li.range(first_cand..).enumerate() {
      let idx = first_cand + rel_idx;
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
      needed_plus_one,
      next_seg_min_ts,
    ) {
      break;
    }

    if let Some(next_min_ts) = next_seg_min_ts
      && count_ordered_events_before(&grouped, &filter, needed_plus_one, next_min_ts)
        >= needed_plus_one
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
