//! Persistent WAL-backed shard CDC reader, deduplication, `resolved_ts` gating, and multi-shard merge.

mod merge;

use core::cell::RefCell;
use std::{collections::BTreeMap, rc::Rc};

use anydb_kv_format::{WAL_OP_DELETE, WAL_OP_PUT, WalRecord};
use anydb_kv_lsm::{LsmEngine, WalWindowMeta};
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcOp, CdcPage, KvErr};
use anydb_spi_obj::ObjStore;
use hio_trait::FsExtDriver;
use hlc_clock::HlcTs;
pub use merge::merge_shard_cdc_pages;
pub(crate) use merge::merge_shard_cdc_pages_with_ts_cache;
use merge::{CdcPollFilter, drain_ordered_events, has_enough_ordered_events};

use crate::{
  mvcc::{decode_intent_key, decode_mvcc_key, decode_mvcc_val_with_source, is_meta_key},
  participant::{map_lsm_err, scan_intents_in_range},
  participant_codec::decode_intent_record,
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

#[derive(Clone)]
struct CachedDecodedSeg {
  min_seq: u64,
  events: Rc<[DecodedWalEvent]>,
}

/// Bounded per-shard summary, recent-segment decode cache, and incremental intent tracker for CDC.
#[derive(Default)]
pub struct ShardWalCdcCache {
  min_retained_seq: u64,
  seg_map: BTreeMap<u64, WalSegSummary>,
  decoded_map: BTreeMap<u64, CachedDecodedSeg>,
  oversized_seg: Option<(u64, CachedDecodedSeg)>,
  intents_seeded: bool,
  intent_seq: u64,
  active_intents: BTreeMap<Vec<u8>, HlcTs>,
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
        .retain(|&seq, seg| seq >= min_retained_seq && seg.min_seq >= min_retained_seq);
      if let Some((seq, ref seg)) = self.oversized_seg
        && (seq < min_retained_seq || seg.min_seq < min_retained_seq)
      {
        self.oversized_seg = None;
      }
      self.min_retained_seq = min_retained_seq;
    }
    if let Some(&first_live) = live_first_seqs.first() {
      self.seg_map.retain(|&seq, _| seq >= first_live);
      self.decoded_map.retain(|&seq, _| seq >= first_live);
      if let Some((seq, _)) = self.oversized_seg
        && seq < first_live
      {
        self.oversized_seg = None;
      }
    } else {
      self.seg_map.clear();
      self.decoded_map.clear();
      self.oversized_seg = None;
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

  fn get_decoded(&self, first_seq: u64, min_retained_seq: u64) -> Option<Rc<[DecodedWalEvent]>> {
    if let Some(seg) = self.decoded_map.get(&first_seq)
      && (seg.min_seq == min_retained_seq || min_retained_seq <= first_seq)
    {
      return Some(Rc::clone(&seg.events));
    }
    if let Some((seq, seg)) = &self.oversized_seg
      && *seq == first_seq
      && (seg.min_seq == min_retained_seq || min_retained_seq <= first_seq)
    {
      return Some(Rc::clone(&seg.events));
    }
    None
  }

  fn insert_decoded(&mut self, first_seq: u64, min_seq: u64, events: Rc<[DecodedWalEvent]>) {
    let entry = CachedDecodedSeg { min_seq, events };
    if entry.events.len() > MAX_DECODED_SEG_EVENTS {
      self.oversized_seg = Some((first_seq, entry));
      return;
    }
    if self.decoded_map.len() >= MAX_DECODED_SEG_CACHE
      && let Some(&oldest) = self.decoded_map.keys().next()
    {
      self.decoded_map.remove(&oldest);
    }
    self.decoded_map.insert(first_seq, entry);
  }

  fn apply_intent_records(&mut self, rec_li: &[WalRecord]) -> Result<(), CdcPollErr> {
    for rec in rec_li {
      if rec.seq <= self.intent_seq {
        continue;
      }
      for op in rec.op_li() {
        if let Some(user_key) = decode_intent_key(&op.key) {
          if op.kind == WAL_OP_PUT {
            let intent = decode_intent_record(&op.val).map_err(CdcPollErr::Kv)?;
            self.active_intents.insert(user_key, intent.start_ts);
          } else if op.kind == WAL_OP_DELETE {
            self.active_intents.remove(&user_key);
          }
        }
      }
      self.intent_seq = rec.seq;
    }
    Ok(())
  }

  fn min_intent_ts(&self) -> Option<HlcTs> {
    self.active_intents.values().copied().min()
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

fn resolved_ts_from_bounds(min_intent_ts: Option<HlcTs>, min_in_flight: Option<HlcTs>) -> HlcTs {
  let mut resolved_ts = HlcTs::new(u64::MAX, u32::MAX);
  if let Some(t) = min_intent_ts {
    resolved_ts = resolved_ts.min(t);
  }
  if let Some(t) = min_in_flight {
    resolved_ts = resolved_ts.min(prev_hlc_ts(t));
  }
  resolved_ts
}

fn push_wal_records_into_grouped(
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

fn decode_segment_sorted(
  rec_li: &[WalRecord],
  min_seq: u64,
) -> Result<Rc<[DecodedWalEvent]>, CdcPollErr> {
  let mut grouped = MvccGroupedMap::new();
  push_wal_records_into_grouped(rec_li, min_seq, &mut grouped)?;
  let total: usize = grouped.values().map(BTreeMap::len).sum();
  let mut out = Vec::with_capacity(total);
  for (commit_ts, key_map) in grouped {
    for (user_key, (txn_source, cdc_op, val)) in key_map {
      out.push((commit_ts, user_key, txn_source, cdc_op, val));
    }
  }
  Ok(Rc::from(out))
}

async fn refresh_shard_intents<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  cache: &RefCell<ShardWalCdcCache>,
  meta: &WalWindowMeta,
  tail_rec_li: &[WalRecord],
  last_wal_seq: u64,
) -> Result<(), CdcPollErr> {
  let need_seed = {
    let c = cache.borrow();
    !c.intents_seeded || c.intent_seq < meta.min_retained_seq.saturating_sub(1)
  };
  if need_seed {
    let intent_li = scan_intents_in_range(engine, b"", b"")
      .await
      .map_err(CdcPollErr::Kv)?;
    let mut c = cache.borrow_mut();
    c.active_intents.clear();
    for (k, r) in intent_li {
      c.active_intents.insert(k, r.start_ts);
    }
    c.intent_seq = last_wal_seq;
    c.intents_seeded = true;
    return Ok(());
  }

  let intent_seq = cache.borrow().intent_seq;
  if !meta.sealed_seg_li.is_empty() {
    let mut missing_segs = Vec::new();
    {
      let c = cache.borrow();
      for (first_seq, obj_key) in &meta.sealed_seg_li {
        let maybe_after = c
          .seg_map
          .get(first_seq)
          .is_none_or(|s| s.last_seq > intent_seq);
        if maybe_after {
          missing_segs.push((*first_seq, obj_key.clone()));
        }
      }
    }
    for (first_seq, obj_key) in missing_segs {
      let Some(rec_li) = engine
        .read_wal_segment(first_seq, &obj_key)
        .await
        .map_err(|e| CdcPollErr::Kv(map_lsm_err(e)))?
      else {
        let intent_li = scan_intents_in_range(engine, b"", b"")
          .await
          .map_err(CdcPollErr::Kv)?;
        let mut c = cache.borrow_mut();
        c.active_intents.clear();
        for (k, r) in intent_li {
          c.active_intents.insert(k, r.start_ts);
        }
        c.intent_seq = last_wal_seq;
        c.intents_seeded = true;
        return Ok(());
      };
      cache.borrow_mut().apply_intent_records(&rec_li)?;
    }
  }
  let mut c = cache.borrow_mut();
  c.apply_intent_records(tail_rec_li)?;
  c.apply_intent_records(&meta.pending_li)?;
  Ok(())
}

pub(crate) async fn compute_shard_resolved_bound_cached<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  cache: &RefCell<ShardWalCdcCache>,
) -> Result<(HlcTs, Option<HlcTs>), CdcPollErr> {
  let meta = engine
    .list_wal_window_meta()
    .await
    .map_err(|e| CdcPollErr::Kv(map_lsm_err(e)))?;
  let seeded = cache.borrow().intents_seeded;
  let (tail_li, last_seq) = if seeded {
    let min_tail = cache
      .borrow()
      .intent_seq
      .saturating_add(1)
      .max(meta.min_retained_seq);
    let tail_li = engine
      .read_wal_tail(min_tail)
      .await
      .map_err(|e| CdcPollErr::Kv(map_lsm_err(e)))?;
    let last_seq = meta
      .pending_li
      .last()
      .map(|r| r.seq)
      .or_else(|| tail_li.last().map(|r| r.seq))
      .unwrap_or(cache.borrow().intent_seq);
    (tail_li, last_seq)
  } else {
    let last_seq = meta
      .pending_li
      .last()
      .map(|r| r.seq)
      .unwrap_or(meta.durable_wal_seq);
    (Vec::new(), last_seq)
  };
  refresh_shard_intents(engine, cache, &meta, &tail_li, last_seq).await?;
  let min_intent_ts = cache.borrow().min_intent_ts();
  let min_in_flight = engine
    .min_in_flight_commit_ts()
    .map(|(ms, log)| HlcTs::new(ms, log));
  Ok((
    resolved_ts_from_bounds(min_intent_ts, min_in_flight),
    min_in_flight,
  ))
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
  let live_seqs: Vec<u64> = meta.sealed_seg_li.iter().map(|(s, _)| *s).collect();
  {
    let mut c = cache.borrow_mut();
    c.evict_before(meta.min_retained_seq, &live_seqs);
  }

  // Ensure every live sealed segment has an immutable summary and validate seq continuity.
  type WalSegBatch = (u64, Rc<[WalRecord]>);
  let mut seg_summaries: Vec<(WalSegSummary, usize)> = Vec::with_capacity(meta.sealed_seg_li.len());
  let mut newly_read_segs: BTreeMap<u64, WalSegBatch> = BTreeMap::new();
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
        newly_read_segs.insert(*first_seq, (s.last_seq, rec_li));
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

  let last_tail_seq = tail_rec_li.last().map(|r| r.seq).or(prev_last_seq);
  let last_wal_seq = meta
    .pending_li
    .last()
    .map(|r| r.seq)
    .or(last_tail_seq)
    .unwrap_or(0);

  let need_seed_intents = {
    let c = cache.borrow();
    !c.intents_seeded || c.intent_seq < meta.min_retained_seq.saturating_sub(1)
  };
  if need_seed_intents {
    let intent_li = scan_intents_in_range(engine, b"", b"")
      .await
      .map_err(CdcPollErr::Kv)?;
    let mut c = cache.borrow_mut();
    c.active_intents.clear();
    for (k, r) in intent_li {
      c.active_intents.insert(k, r.start_ts);
    }
    c.intent_seq = last_wal_seq;
    c.intents_seeded = true;
  } else {
    let intent_seq = cache.borrow().intent_seq;
    if !newly_read_segs.is_empty() {
      let mut c = cache.borrow_mut();
      for (_, rec_li) in newly_read_segs.values() {
        c.apply_intent_records(rec_li)?;
      }
    }
    // Backfill any sealed segment not in `newly_read_segs` if `intent_seq` is behind its `last_seq`.
    let lag_segs: Vec<(u64, _)> = seg_summaries
      .iter()
      .filter(|(s, _)| s.last_seq > intent_seq && !newly_read_segs.contains_key(&s.first_seq))
      .map(|(s, idx)| (s.first_seq, meta.sealed_seg_li[*idx].1.clone()))
      .collect();
    for (first_seq, obj_key) in lag_segs {
      if let Some(rec_li) = engine
        .read_wal_segment(first_seq, &obj_key)
        .await
        .map_err(|e| CdcPollErr::Kv(map_lsm_err(e)))?
      {
        cache.borrow_mut().apply_intent_records(&rec_li)?;
      }
    }
    let mut c = cache.borrow_mut();
    c.apply_intent_records(&tail_rec_li)?;
    c.apply_intent_records(&meta.pending_li)?;
  }

  let min_in_flight = engine
    .min_in_flight_commit_ts()
    .map(|(ms, log)| HlcTs::new(ms, log));
  let resolved_ts = resolved_ts_from_bounds(cache.borrow().min_intent_ts(), min_in_flight);
  let strict_lt_ts = min_in_flight;

  let mut grouped = MvccGroupedMap::new();
  push_wal_records_into_grouped(&tail_rec_li, meta.min_retained_seq, &mut grouped)?;
  let pending_min = last_tail_seq.map_or(meta.min_retained_seq, |s| s.saturating_add(1));
  push_wal_records_into_grouped(&meta.pending_li, pending_min, &mut grouped)?;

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
  let filter = CdcPollFilter {
    after,
    include_same_ts,
    resolved_ts,
    strict_lt_ts,
  };
  for (cand_pos, &(_, first_seq, idx)) in candidates.iter().enumerate() {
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
        cache
          .borrow_mut()
          .insert_decoded(first_seq, meta.min_retained_seq, Rc::clone(&evs));
        evs
      }
    };
    let next_seg_min_ts = candidates.get(cand_pos + 1).map(|&(ts, ..)| ts);
    let start_idx = decoded_li.partition_point(|e| e.0 < after.commit_ts);
    let mut cur_ts: Option<HlcTs> = None;
    let mut early_stopped = false;
    for (commit_ts, user_key, txn_source, cdc_op, val) in &decoded_li[start_idx..] {
      if *commit_ts > resolved_ts || strict_lt_ts.is_some_and(|b| *commit_ts >= b) {
        break;
      }
      if let Some(prev_ts) = cur_ts
        && *commit_ts > prev_ts
        && next_seg_min_ts.is_none_or(|nm| nm > prev_ts)
        && has_enough_ordered_events(&grouped, &filter, needed_plus_one, *commit_ts)
      {
        early_stopped = true;
        break;
      }
      cur_ts = Some(*commit_ts);
      grouped
        .entry(*commit_ts)
        .or_default()
        .insert(user_key.clone(), (*txn_source, *cdc_op, val.clone()));
    }
    if early_stopped {
      break;
    }

    if let Some(next_min_ts) = next_seg_min_ts
      && has_enough_ordered_events(&grouped, &filter, needed_plus_one, next_min_ts)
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
