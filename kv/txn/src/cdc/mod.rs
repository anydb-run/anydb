//! Persistent WAL-backed shard CDC reader, deduplication, `resolved_ts` gating, and multi-shard merge.

mod merge;

use core::cell::RefCell;
use std::{collections::BTreeMap, rc::Rc};

use anydb_kv_format::{WAL_OP_DELETE, WAL_OP_PUT, WalRecord};
use anydb_kv_lsm::{LsmEngine, WalWindowMeta};
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcOp, CdcPage, KvErr};
use anydb_spi_obj::{ObjKey, ObjStore};
use hio_trait::FsExtDriver;
use hlc_clock::HlcTs;
pub use merge::merge_shard_cdc_pages;
pub(crate) use merge::merge_shard_cdc_pages_with_ts_cache;
use merge::{
  CdcPollFilter, count_ordered_events_before, drain_ordered_events, merge_decoded_seg_into_grouped,
};

use crate::{
  mvcc::{
    decode_intent_key, decode_mvcc_key_into, decode_mvcc_ts_only, decode_mvcc_val_with_source,
    is_meta_key,
  },
  participant::{map_lsm_err, scan_intents_in_range},
  participant_codec::decode_intent_record,
};

const MAX_WAL_SEG_SUMMARIES: usize = 8192;
const MAX_DECODED_SEG_CACHE: usize = 4;
const MAX_DECODED_SEG_EVENTS: usize = 16_384;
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

#[derive(Clone, Copy)]
pub(super) struct DecodedEventEntry {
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
  min_seq: u64,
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

  /// Returns `(event_cnt, arena_bytes, heap_alloc_cnt)` for a cached decoded segment, if resident.
  #[must_use]
  pub fn decoded_seg_alloc_stats(&self, first_seq: u64) -> Option<(usize, usize, usize)> {
    let seg = self.decoded_map.get(&first_seq).or_else(|| {
      self
        .oversized_seg
        .as_ref()
        .filter(|(s, _)| *s == first_seq)
        .map(|(_, seg)| seg)
    })?;
    Some((seg.entries.len(), seg.arena.len(), 2))
  }

  /// Returns the cached segment summary `(first_seq, last_seq, min_ts, max_ts)` if resident.
  #[must_use]
  pub fn seg_summary(&self, first_seq: u64) -> Option<SegSummary> {
    self
      .seg_map
      .get(&first_seq)
      .map(|s| (s.first_seq, s.last_seq, s.min_ts, s.max_ts))
  }

  fn get_decoded(&self, first_seq: u64, min_retained_seq: u64) -> Option<CachedDecodedSeg> {
    if let Some(seg) = self.decoded_map.get(&first_seq)
      && (seg.min_seq == min_retained_seq || min_retained_seq <= first_seq)
    {
      return Some(seg.clone());
    }
    if let Some((seq, seg)) = &self.oversized_seg
      && *seq == first_seq
      && (seg.min_seq == min_retained_seq || min_retained_seq <= first_seq)
    {
      return Some(seg.clone());
    }
    None
  }

  fn insert_decoded(&mut self, first_seq: u64, entry: CachedDecodedSeg) {
    if entry.entries.len() > MAX_DECODED_SEG_EVENTS {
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

fn mvcc_put_ops(rec_li: &[WalRecord], min_seq: u64) -> impl Iterator<Item = (&[u8], &[u8])> {
  rec_li
    .iter()
    .filter(move |r| r.seq >= min_seq)
    .flat_map(WalRecord::op_li)
    .filter(|op| op.kind == WAL_OP_PUT && !is_meta_key(&op.key))
    .map(|op| (op.key.as_slice(), op.val.as_slice()))
}

fn push_wal_records_into_grouped(
  rec_li: &[WalRecord],
  min_seq: u64,
  grouped: &mut MvccGroupedMap,
) -> Result<(), CdcPollErr> {
  let mut key_buf = Vec::new();
  for (raw_k, raw_v) in mvcc_put_ops(rec_li, min_seq) {
    let Some(commit_ts) = decode_mvcc_key_into(raw_k, &mut key_buf) else {
      continue;
    };
    let (val_opt, txn_source) = decode_mvcc_val_with_source(raw_v)
      .ok_or_else(|| CdcPollErr::Kv(KvErr::Internal(Box::from("corrupt mvcc val in wal"))))?;
    let (cdc_op, val) = match val_opt {
      Some(v) => (CdcOp::Put, Some(v.to_vec())),
      None => (CdcOp::Delete, None),
    };
    grouped
      .entry(commit_ts)
      .or_default()
      .insert(key_buf.clone(), (txn_source, cdc_op, val));
  }
  Ok(())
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

type DecodedWalSegMap = BTreeMap<u64, (u64, Rc<[WalRecord]>)>;

struct IntentSyncCtx<'a> {
  meta: &'a WalWindowMeta,
  sealed_segs: &'a [(u64, ObjKey)],
  newly_read_segs: &'a DecodedWalSegMap,
  tail_rec_li: &'a [WalRecord],
  last_wal_seq: u64,
  force_reseed: bool,
}

async fn sync_shard_intents<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  cache: &RefCell<ShardWalCdcCache>,
  ctx: &IntentSyncCtx<'_>,
) -> Result<(), CdcPollErr> {
  let need_seed = ctx.force_reseed || {
    let c = cache.borrow();
    !c.intents_seeded || c.intent_seq < ctx.meta.min_retained_seq.saturating_sub(1)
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
    c.intent_seq = ctx.last_wal_seq;
    c.intents_seeded = true;
    return Ok(());
  }

  let intent_seq = cache.borrow().intent_seq;
  let mut missing_segs = Vec::new();
  {
    let c = cache.borrow();
    for (first_seq, obj_key) in ctx.sealed_segs {
      if ctx.newly_read_segs.contains_key(first_seq) {
        continue;
      }
      let maybe_after = c
        .seg_map
        .get(first_seq)
        .is_none_or(|s| s.last_seq > intent_seq);
      if maybe_after {
        missing_segs.push((*first_seq, obj_key.clone()));
      }
    }
  }

  // Gather all unapplied segments (missing historical segments + newly read segments) into one
  // strictly ascending `first_seq` map before advancing `intent_seq`.
  let mut ordered_segs: BTreeMap<u64, Rc<[WalRecord]>> = BTreeMap::new();
  for (&first_seq, (_, rec_li)) in ctx.newly_read_segs {
    ordered_segs.insert(first_seq, Rc::clone(rec_li));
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
      c.intent_seq = ctx.last_wal_seq;
      c.intents_seeded = true;
      return Ok(());
    };
    ordered_segs.insert(first_seq, rec_li);
  }

  let mut c = cache.borrow_mut();
  for rec_li in ordered_segs.values() {
    c.apply_intent_records(rec_li)?;
  }
  c.apply_intent_records(ctx.tail_rec_li)?;
  c.apply_intent_records(&ctx.meta.pending_li)?;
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
  let empty_read = BTreeMap::new();
  sync_shard_intents(
    engine,
    cache,
    &IntentSyncCtx {
      meta: &meta,
      sealed_segs: &meta.sealed_seg_li,
      newly_read_segs: &empty_read,
      tail_rec_li: &tail_li,
      last_wal_seq: last_seq,
      force_reseed: false,
    },
  )
  .await?;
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
  let mut sealed_seg_read_missed = false;
  let live_seqs: Vec<u64> = meta.sealed_seg_li.iter().map(|(s, _)| *s).collect();
  {
    let mut c = cache.borrow_mut();
    c.evict_before(meta.min_retained_seq, &live_seqs);
  }

  // Ensure every live sealed segment has an immutable summary and validate seq continuity.
  let mut seg_summaries: Vec<(WalSegSummary, usize)> = Vec::with_capacity(meta.sealed_seg_li.len());
  let mut newly_read_summaries: Vec<WalSegSummary> = Vec::new();
  let mut newly_read_segs: DecodedWalSegMap = BTreeMap::new();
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
          sealed_seg_read_missed = true;
          continue;
        };
        let s = summarize_wal_records(*first_seq, &rec_li, meta.min_retained_seq);
        newly_read_summaries.push(s);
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

  let live_sealed: Vec<(u64, _)> = seg_summaries
    .iter()
    .map(|(_, idx)| meta.sealed_seg_li[*idx].clone())
    .collect();
  sync_shard_intents(
    engine,
    cache,
    &IntentSyncCtx {
      meta: &meta,
      sealed_segs: &live_sealed,
      newly_read_segs: &newly_read_segs,
      tail_rec_li: &tail_rec_li,
      last_wal_seq,
      force_reseed: sealed_seg_read_missed,
    },
  )
  .await?;
  if !newly_read_summaries.is_empty() {
    let mut c = cache.borrow_mut();
    for s in newly_read_summaries {
      c.insert(s);
    }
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
  let mut filter = CdcPollFilter {
    after,
    include_same_ts,
    resolved_ts,
    strict_lt_ts,
    after_ts_seq_base: 0,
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
        cache.borrow_mut().insert_decoded(first_seq, evs.clone());
        evs
      }
    };
    let next_seg_min_ts = candidates.get(cand_pos + 1).map(|&(ts, ..)| ts);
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
