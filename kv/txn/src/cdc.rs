//! Persistent WAL-backed shard CDC reader, deduplication, `resolved_ts` gating, and multi-shard merge.

use core::cell::RefCell;
use std::collections::BTreeMap;

use anydb_kv_format::{WAL_OP_PUT, WalRecord};
use anydb_kv_lsm::LsmEngine;
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcOp, CdcPage, KvErr};
use anydb_spi_obj::ObjStore;
use hio_trait::FsExtDriver;
use hlc_clock::HlcTs;

use crate::{
  mvcc::{decode_mvcc_key, decode_mvcc_val_with_source, is_meta_key},
  participant::{map_lsm_err, scan_intents_in_range},
};

const MAX_WAL_SEG_SUMMARIES: usize = 8192;
const MAX_DECODED_SEG_CACHE: usize = 4;
const MAX_DECODED_SEG_EVENTS: usize = 16_384;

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
      CdcPollErr::Expired(c) => Self::Internal(
        format!(
          "cdc cursor expired before retained WAL window: ({}, {}, {})",
          c.commit_ts.physical_ms, c.commit_ts.logical, c.seq
        )
        .into(),
      ),
      CdcPollErr::Kv(e) => e,
    }
  }
}

#[derive(Debug, Clone, Copy)]
struct WalSegSummary {
  first_seq: u64,
  last_seq: u64,
  min_ts: Option<HlcTs>,
  max_ts: Option<HlcTs>,
}

type DecodedWalEvent = (HlcTs, Vec<u8>, u8, CdcOp, Option<Vec<u8>>);

/// Bounded per-shard summary and recent-segment decode cache for `O(limit)` CDC pagination.
#[derive(Default)]
pub struct ShardWalCdcCache {
  min_retained_seq: u64,
  seg_map: BTreeMap<u64, WalSegSummary>,
  decoded_map: BTreeMap<u64, (u64, Vec<DecodedWalEvent>)>,
}

impl ShardWalCdcCache {
  /// Creates an empty bounded WAL segment summary cache.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  fn evict_before(&mut self, min_retained_seq: u64, live_first_seqs: &[u64]) {
    if min_retained_seq > self.min_retained_seq {
      self.seg_map.retain(|_, s| s.first_seq >= min_retained_seq);
      self
        .decoded_map
        .retain(|&seq, (min_s, _)| seq >= min_retained_seq && *min_s >= min_retained_seq);
      self.min_retained_seq = min_retained_seq;
    }
    if let Some(&first_live) = live_first_seqs.first() {
      self.seg_map.retain(|&seq, _| seq >= first_live);
      self.decoded_map.retain(|&seq, _| seq >= first_live);
    } else {
      self.seg_map.clear();
      self.decoded_map.clear();
    }
  }

  fn insert(&mut self, summary: WalSegSummary) {
    if self.seg_map.len() >= MAX_WAL_SEG_SUMMARIES
      && let Some(&oldest) = self.seg_map.keys().next()
    {
      self.seg_map.remove(&oldest);
    }
    self.seg_map.insert(summary.first_seq, summary);
  }

  fn insert_decoded(&mut self, first_seq: u64, min_seq: u64, ev_li: Vec<DecodedWalEvent>) {
    if ev_li.len() > MAX_DECODED_SEG_EVENTS {
      return;
    }
    if self.decoded_map.len() >= MAX_DECODED_SEG_CACHE
      && let Some(&oldest) = self.decoded_map.keys().next()
    {
      self.decoded_map.remove(&oldest);
    }
    self.decoded_map.insert(first_seq, (min_seq, ev_li));
  }
}

type MvccGroupedMap = BTreeMap<HlcTs, BTreeMap<Vec<u8>, (u8, CdcOp, Option<Vec<u8>>)>>;

#[inline]
pub(crate) fn prev_hlc_ts(ts: HlcTs) -> HlcTs {
  if ts.logical > 0 {
    HlcTs::new(ts.physical_ms, ts.logical - 1)
  } else if ts.physical_ms > 0 {
    HlcTs::new(ts.physical_ms - 1, u32::MAX)
  } else {
    HlcTs::ZERO
  }
}

async fn compute_shard_resolved_bound<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
) -> Result<(HlcTs, Option<HlcTs>), CdcPollErr> {
  let intent_li = scan_intents_in_range(engine, b"", b"")
    .await
    .map_err(CdcPollErr::Kv)?;
  let min_intent_ts = intent_li.iter().map(|(_, i)| i.start_ts).min();
  let min_in_flight = engine
    .min_in_flight_commit_ts()
    .map(|(ms, log)| HlcTs::new(ms, log));

  let mut resolved_ts = HlcTs::new(u64::MAX, u32::MAX);
  if let Some(t) = min_intent_ts {
    resolved_ts = resolved_ts.min(t);
  }
  if let Some(t) = min_in_flight {
    resolved_ts = resolved_ts.min(prev_hlc_ts(t));
  }
  Ok((resolved_ts, min_in_flight))
}

fn summarize_wal_records(first_seq: u64, rec_li: &[WalRecord], min_seq: u64) -> WalSegSummary {
  let last_seq = rec_li.last().map_or(first_seq, |r| r.seq);
  let mut min_ts: Option<HlcTs> = None;
  let mut max_ts: Option<HlcTs> = None;
  for rec in rec_li {
    if rec.seq < min_seq {
      continue;
    }
    for op in rec.op_li() {
      if op.kind != WAL_OP_PUT || is_meta_key(&op.key) {
        continue;
      }
      if let Some((_, ts)) = decode_mvcc_key(&op.key) {
        min_ts = Some(min_ts.map_or(ts, |prev| prev.min(ts)));
        max_ts = Some(max_ts.map_or(ts, |prev| prev.max(ts)));
      }
    }
  }
  WalSegSummary {
    first_seq,
    last_seq,
    min_ts,
    max_ts,
  }
}

fn collect_wal_events(
  rec_li: &[WalRecord],
  min_seq: u64,
  grouped: &mut MvccGroupedMap,
) -> Result<(), CdcPollErr> {
  for rec in rec_li {
    if rec.seq < min_seq {
      continue;
    }
    for op in rec.op_li() {
      if op.kind != WAL_OP_PUT || is_meta_key(&op.key) {
        continue;
      }
      let Some((user_key, commit_ts)) = decode_mvcc_key(&op.key) else {
        continue;
      };
      let (val_opt, txn_source) = decode_mvcc_val_with_source(&op.val)
        .ok_or_else(|| CdcPollErr::Kv(KvErr::Internal(Box::from("corrupt mvcc val in wal"))))?;
      let (cdc_op, val) = match val_opt {
        Some(v) => (CdcOp::Put, Some(v.to_vec())),
        None => (CdcOp::Delete, None),
      };
      grouped
        .entry(commit_ts)
        .or_default()
        .insert(user_key, (txn_source, cdc_op, val));
    }
  }
  Ok(())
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
  let (mut resolved_ts, mut strict_lt_ts) = compute_shard_resolved_bound(engine).await?;
  if limit == 0 {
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

  if let Some(t) = engine
    .min_in_flight_commit_ts()
    .map(|(ms, log)| HlcTs::new(ms, log))
  {
    resolved_ts = resolved_ts.min(prev_hlc_ts(t));
    strict_lt_ts = Some(strict_lt_ts.map_or(t, |prev| prev.min(t)));
  }

  let mut has_prefix_gap = meta.has_prefix_gap;
  let live_seqs: Vec<u64> = meta.sealed_seg_li.iter().map(|(s, _)| *s).collect();
  {
    let mut c = cache.borrow_mut();
    c.evict_before(meta.min_retained_seq, &live_seqs);
  }

  // Ensure every live sealed segment has an immutable summary and validate seq continuity.
  let mut seg_summaries: Vec<(WalSegSummary, usize)> = Vec::with_capacity(meta.sealed_seg_li.len());
  let mut prev_last_seq: Option<u64> = None;
  for (idx, (first_seq, obj_key)) in meta.sealed_seg_li.iter().enumerate() {
    let cached_opt = cache.borrow().seg_map.get(first_seq).copied();
    let summary = match cached_opt {
      Some(s) => s,
      None => {
        let Some(rec_li) = engine
          .read_wal_segment(*first_seq, obj_key)
          .await
          .map_err(|e| CdcPollErr::Kv(map_lsm_err(e)))?
        else {
          has_prefix_gap = true;
          continue;
        };
        let s = summarize_wal_records(*first_seq, &rec_li, meta.min_retained_seq);
        cache.borrow_mut().insert(s);
        s
      }
    };
    if let Some(prev) = prev_last_seq {
      let expected = prev.saturating_add(1);
      if summary.first_seq > expected {
        if summary.first_seq <= engine.low_watermark_seq().max(1) {
          has_prefix_gap = true;
        } else {
          return Err(CdcPollErr::Kv(KvErr::Internal(
            format!(
              "wal sequence gap during cdc poll: expected {expected}, actual {}",
              summary.first_seq
            )
            .into(),
          )));
        }
      }
    }
    prev_last_seq = Some(summary.last_seq);
    seg_summaries.push((summary, idx));
  }

  let tail_seq = prev_last_seq.map_or(meta.min_retained_seq, |s| s.saturating_add(1));
  let tail_rec_li = engine
    .read_wal_tail(tail_seq)
    .await
    .map_err(|e| CdcPollErr::Kv(map_lsm_err(e)))?;

  let mut grouped = MvccGroupedMap::new();
  collect_wal_events(&tail_rec_li, meta.min_retained_seq, &mut grouped)?;
  let last_tail_seq = tail_rec_li.last().map(|r| r.seq).or(prev_last_seq);
  let pending_min = last_tail_seq.map_or(meta.min_retained_seq, |s| s.saturating_add(1));
  collect_wal_events(&meta.pending_li, pending_min, &mut grouped)?;

  let mut earliest_ts: Option<HlcTs> = grouped.keys().next().copied();
  for (s, _) in &seg_summaries {
    if let Some(t) = s.min_ts {
      earliest_ts = Some(earliest_ts.map_or(t, |prev| prev.min(t)));
    }
  }

  if has_prefix_gap {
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
      return Err(CdcPollErr::Expired(after));
    }
  }

  // Filter and sort sealed segments by `(min_ts, first_seq)` so pagination only decodes `O(limit)`.
  let mut candidates: Vec<(HlcTs, u64, usize)> = Vec::new();
  for &(s, idx) in &seg_summaries {
    let (Some(min_ts), Some(max_ts)) = (s.min_ts, s.max_ts) else {
      continue;
    };
    if max_ts < after.commit_ts {
      continue;
    }
    if min_ts > resolved_ts || strict_lt_ts.is_some_and(|b| min_ts >= b) {
      continue;
    }
    candidates.push((min_ts, s.first_seq, idx));
  }
  candidates.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

  let needed_plus_one = limit.saturating_add(1);
  for (cand_pos, &(_, first_seq, idx)) in candidates.iter().enumerate() {
    let cached_hit = cache
      .borrow()
      .decoded_map
      .get(&first_seq)
      .filter(|(cached_min, _)| *cached_min == meta.min_retained_seq || meta.min_retained_seq <= first_seq)
      .map(|(_, li)| li.clone());
    let decoded_li = match cached_hit {
      Some(li) => li,
      None => {
        let (_, ref obj_key) = meta.sealed_seg_li[idx];
        let Some(rec_li) = engine
          .read_wal_segment(first_seq, obj_key)
          .await
          .map_err(|e| CdcPollErr::Kv(map_lsm_err(e)))?
        else {
          return Err(CdcPollErr::Expired(after));
        };
        let mut li = Vec::new();
        for rec in &rec_li {
          if rec.seq < meta.min_retained_seq {
            continue;
          }
          for op in rec.op_li() {
            if op.kind != WAL_OP_PUT || is_meta_key(&op.key) {
              continue;
            }
            let Some((user_key, commit_ts)) = decode_mvcc_key(&op.key) else {
              continue;
            };
            let (val_opt, txn_source) = decode_mvcc_val_with_source(&op.val).ok_or_else(|| {
              CdcPollErr::Kv(KvErr::Internal(Box::from("corrupt mvcc val in wal")))
            })?;
            let (cdc_op, val) = match val_opt {
              Some(v) => (CdcOp::Put, Some(v.to_vec())),
              None => (CdcOp::Delete, None),
            };
            li.push((commit_ts, user_key, txn_source, cdc_op, val));
          }
        }
        cache
          .borrow_mut()
          .insert_decoded(first_seq, meta.min_retained_seq, li.clone());
        li
      }
    };
    for (commit_ts, user_key, txn_source, cdc_op, val) in decoded_li {
      if commit_ts < after.commit_ts
        || commit_ts > resolved_ts
        || strict_lt_ts.is_some_and(|b| commit_ts >= b)
      {
        continue;
      }
      grouped
        .entry(commit_ts)
        .or_default()
        .insert(user_key, (txn_source, cdc_op, val));
    }

    if let Some(&(next_min_ts, _, _)) = candidates.get(cand_pos + 1)
      && has_enough_ordered_events(
        &grouped,
        &CdcPollFilter {
          after,
          include_same_ts,
          resolved_ts,
          strict_lt_ts,
        },
        needed_plus_one,
        next_min_ts,
      )
    {
      break;
    }
  }

  let (event_li, has_more) = drain_ordered_events(
    grouped,
    &CdcPollFilter {
      after,
      include_same_ts,
      resolved_ts,
      strict_lt_ts,
    },
    limit,
  );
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

#[derive(Clone, Copy)]
struct CdcPollFilter {
  after: CdcCursor,
  include_same_ts: bool,
  resolved_ts: HlcTs,
  strict_lt_ts: Option<HlcTs>,
}

fn has_enough_ordered_events(
  grouped: &MvccGroupedMap,
  filter: &CdcPollFilter,
  target_cnt: usize,
  next_min_ts: HlcTs,
) -> bool {
  let mut cnt = 0_usize;
  for (&commit_ts, key_map) in grouped {
    if commit_ts > filter.resolved_ts || filter.strict_lt_ts.is_some_and(|b| commit_ts >= b) {
      break;
    }
    if commit_ts >= next_min_ts {
      break;
    }
    if commit_ts < filter.after.commit_ts {
      continue;
    }
    for idx in 0..key_map.len() {
      let seq = u32::try_from(idx.saturating_add(1)).unwrap_or(u32::MAX);
      let include = if filter.include_same_ts {
        commit_ts >= filter.after.commit_ts
      } else {
        CdcCursor::new(commit_ts, seq) > filter.after
      };
      if include {
        cnt += 1;
        if cnt >= target_cnt {
          return true;
        }
      }
    }
  }
  false
}

fn drain_ordered_events(
  grouped: MvccGroupedMap,
  filter: &CdcPollFilter,
  limit: usize,
) -> (Vec<CdcEvent>, bool) {
  let mut event_li = Vec::with_capacity(limit.min(256));
  let mut has_more = false;
  'outer: for (commit_ts, key_map) in grouped {
    if commit_ts > filter.resolved_ts || filter.strict_lt_ts.is_some_and(|b| commit_ts >= b) {
      break;
    }
    if commit_ts < filter.after.commit_ts {
      continue;
    }
    for (idx, (key, (txn_source, op, val))) in key_map.into_iter().enumerate() {
      let seq = u32::try_from(idx.saturating_add(1)).unwrap_or(u32::MAX);
      let include = if filter.include_same_ts {
        commit_ts >= filter.after.commit_ts
      } else {
        CdcCursor::new(commit_ts, seq) > filter.after
      };
      if !include {
        continue;
      }
      if event_li.len() >= limit {
        has_more = true;
        break 'outer;
      }
      event_li.push(CdcEvent {
        commit_ts,
        seq,
        txn_source,
        op,
        key,
        val,
      });
    }
  }
  (event_li, has_more)
}

/// Merges per-shard [`ShardCdcPage`] results into a single `(commit_ts, key)` ordered [`CdcPage`]
/// capped by the minimum `resolved_ts` across all shards.
pub fn merge_shard_cdc_pages(
  shard_pages: Vec<ShardCdcPage>,
  after: CdcCursor,
  limit: usize,
) -> CdcPage {
  merge_shard_cdc_pages_with_ts_cache(shard_pages, after, limit).0
}

pub(crate) type SameTsSlice = (HlcTs, Vec<CdcEvent>);

/// Merges per-shard CDC pages and optionally returns the full finalized slice for `after.commit_ts`
/// when safe to reuse across subsequent `O(limit)` pagination calls.
pub(crate) fn merge_shard_cdc_pages_with_ts_cache(
  shard_pages: Vec<ShardCdcPage>,
  after: CdcCursor,
  limit: usize,
) -> (CdcPage, Option<SameTsSlice>) {
  if limit == 0 || shard_pages.is_empty() {
    return (
      CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      },
      None,
    );
  }
  let min_resolved = shard_pages
    .iter()
    .map(|p| p.resolved_ts)
    .min()
    .unwrap_or_else(|| HlcTs::new(u64::MAX, u32::MAX));

  let mut any_shard_more = false;
  let mut merged = MvccGroupedMap::new();
  for sp in shard_pages {
    if sp.page.has_more
      && sp
        .page
        .event_li
        .last()
        .is_none_or(|ev| ev.commit_ts <= min_resolved)
    {
      any_shard_more = true;
    }
    for ev in sp.page.event_li {
      if ev.commit_ts > min_resolved {
        continue;
      }
      merged
        .entry(ev.commit_ts)
        .or_default()
        .insert(ev.key, (ev.txn_source, ev.op, ev.val));
    }
  }

  let cache_candidate = if after > CdcCursor::ZERO
    && min_resolved > after.commit_ts
    && merged.get(&after.commit_ts).is_some_and(|m| m.len() > limit && m.len() <= 65_536)
  {
    merged.get(&after.commit_ts).map(|key_map| {
      let evs = key_map
        .iter()
        .enumerate()
        .map(|(idx, (key, (src, op, val)))| CdcEvent {
          commit_ts: after.commit_ts,
          seq: u32::try_from(idx + 1).unwrap_or(u32::MAX),
          txn_source: *src,
          op: *op,
          key: key.clone(),
          val: val.clone(),
        })
        .collect();
      (after.commit_ts, evs)
    })
  } else {
    None
  };

  let (event_li, mut has_more) = drain_ordered_events(
    merged,
    &CdcPollFilter {
      after,
      include_same_ts: false,
      resolved_ts: min_resolved,
      strict_lt_ts: None,
    },
    limit,
  );
  if !has_more && any_shard_more && event_li.len() >= limit {
    has_more = true;
  }
  let next_cursor = event_li.last().map_or(after, CdcEvent::cursor);
  (
    CdcPage {
      event_li,
      next_cursor,
      has_more,
    },
    cache_candidate,
  )
}
