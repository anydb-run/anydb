//! Bounded per-shard WAL summary/decode cache and incremental 2PC intent tracker.

use core::cell::RefCell;
use std::{
  collections::{BTreeMap, VecDeque},
  rc::Rc,
};

use anydb_kv_format::{WAL_OP_DELETE, WAL_OP_PUT, WalRecord};
use anydb_kv_lsm::{LsmEngine, WalWindowMeta};
use anydb_spi_kv::KvErr;
use anydb_spi_obj::{ObjKey, ObjStore};
use hio_trait::FsExtDriver;
use hlc_clock::HlcTs;

use super::{CachedDecodedSeg, CdcPollErr, SegSummary};
use crate::{
  mvcc::decode_intent_key_slice,
  participant::{map_lsm_err, scan_intents_in_range},
  ts::prev_ts,
};

pub(super) const MAX_WAL_SEG_SUMMARIES: usize = 8192;
const MAX_DECODED_SEG_CACHE: usize = 4;
pub(super) const MAX_DECODED_SEG_EVENTS: usize = 16_384;

const INTENT_MAGIC: [u8; 2] = *b"IN";
const INTENT_HDR_LEN: usize = 40;
const INTENT_OP_MASK: u8 = 0x03;
const INTENT_OP_LOCK_ONLY: u8 = 0;
const INTENT_OP_PUT: u8 = 1;
const INTENT_OP_DELETE: u8 = 2;
const INTENT_FLAG_PK_IN_TXN: u8 = 1 << 2;
const INTENT_FLAG_INLINE_VAL: u8 = 1 << 3;
const INTENT_INLINE_SHORT_VAL_MAX: usize = 4;

#[derive(Debug, Clone, Copy)]
pub(super) struct WalSegSummary {
  pub(super) first_seq: u64,
  pub(super) last_seq: u64,
  pub(super) min_ts: Option<HlcTs>,
  pub(super) max_ts: Option<HlcTs>,
}

pub(super) type DecodedWalSegMap = BTreeMap<u64, (u64, Rc<[WalRecord]>)>;

pub(super) struct IntentSyncCtx<'a> {
  pub(super) meta: &'a WalWindowMeta,
  pub(super) sealed_segs: &'a [(u64, ObjKey)],
  pub(super) newly_read_segs: &'a DecodedWalSegMap,
  pub(super) last_wal_seq: u64,
  pub(super) force_reseed: bool,
}

/// Returns the resolved watermark from the minimum intent bound and in-flight commit timestamp.
pub fn resolved_ts_from_bounds(
  min_intent_ts: Option<HlcTs>,
  min_in_flight: Option<HlcTs>,
) -> HlcTs {
  let mut resolved_ts = HlcTs::new(u64::MAX, u32::MAX);
  if let Some(t) = min_intent_ts {
    resolved_ts = resolved_ts.min(t);
  }
  if let Some(t) = min_in_flight {
    resolved_ts = resolved_ts.min(prev_ts(t));
  }
  resolved_ts
}

/// Validates and extracts `start_ts` directly from encoded 2PC intent bytes without heap allocs.
fn decode_intent_start_ts(raw: &[u8]) -> Result<HlcTs, CdcPollErr> {
  if raw.len() < INTENT_HDR_LEN {
    return Err(CdcPollErr::Kv(KvErr::Internal(Box::from(
      "corrupt 2pc intent record",
    ))));
  }
  if raw[0..2] != INTENT_MAGIC {
    return Err(CdcPollErr::Kv(KvErr::Internal(Box::from(
      "corrupt 2pc intent magic",
    ))));
  }
  let op_flags = raw[2];
  let op_tag = op_flags & INTENT_OP_MASK;
  let pk_in_txn = (op_flags & INTENT_FLAG_PK_IN_TXN) != 0;
  let inline_val = (op_flags & INTENT_FLAG_INLINE_VAL) != 0;
  if (op_flags & !(INTENT_OP_MASK | INTENT_FLAG_PK_IN_TXN | INTENT_FLAG_INLINE_VAL)) != 0 {
    return Err(CdcPollErr::Kv(KvErr::Internal(Box::from(
      "corrupt 2pc intent flags",
    ))));
  }
  let val_len = u32::from_le_bytes([raw[12], raw[13], raw[14], raw[15]]) as usize;
  let rest_len = raw.len() - INTENT_HDR_LEN;
  if inline_val {
    if !pk_in_txn
      || op_tag != INTENT_OP_PUT
      || val_len > INTENT_INLINE_SHORT_VAL_MAX
      || rest_len != 0
      || raw[8 + val_len..12].iter().any(|&b| b != 0)
    {
      return Err(CdcPollErr::Kv(KvErr::Internal(Box::from(
        "corrupt 2pc intent inline",
      ))));
    }
  } else {
    let pk_len = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]) as usize;
    if pk_in_txn && pk_len != 0 {
      return Err(CdcPollErr::Kv(KvErr::Internal(Box::from(
        "corrupt 2pc intent flags",
      ))));
    }
    let expected_tail = pk_len
      .checked_add(val_len)
      .ok_or_else(|| CdcPollErr::Kv(KvErr::Internal(Box::from("corrupt 2pc intent length"))))?;
    if rest_len != expected_tail {
      return Err(CdcPollErr::Kv(KvErr::Internal(Box::from(
        "corrupt 2pc intent record",
      ))));
    }
    match op_tag {
      INTENT_OP_LOCK_ONLY | INTENT_OP_DELETE if val_len == 0 => {}
      INTENT_OP_PUT => {}
      _ => {
        return Err(CdcPollErr::Kv(KvErr::Internal(Box::from(
          "corrupt 2pc intent op",
        ))));
      }
    }
  }
  let start_log = u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]);
  let start_ms = u64::from_le_bytes([
    raw[24], raw[25], raw[26], raw[27], raw[28], raw[29], raw[30], raw[31],
  ]);
  Ok(HlcTs::new(start_ms, start_log))
}

/// Bounded per-shard summary, recent-segment decode cache, and incremental intent tracker for CDC.
#[derive(Default)]
pub struct ShardWalCdcCache {
  min_retained_seq: u64,
  pub(super) seg_li: VecDeque<WalSegSummary>,
  pub(super) prefix_max_ts: VecDeque<Option<HlcTs>>,
  pub(super) verified_prefix_len: usize,
  pub(super) verified_first_seq: u64,
  pub(super) verified_last_seq: u64,
  pub(super) verified_last_wal_seq: u64,
  pub(super) verified_min_retained: u64,
  pub(super) verified_has_prefix_gap: bool,
  pub(super) verified_earliest_ts: Option<HlcTs>,
  decoded_map: BTreeMap<u64, CachedDecodedSeg>,
  oversized_seg: Option<(u64, CachedDecodedSeg)>,
  intents_seeded: bool,
  intent_seq: u64,
  active_intents: BTreeMap<Vec<u8>, HlcTs>,
  cached_min_intent_ts: Option<HlcTs>,
}

impl ShardWalCdcCache {
  /// Creates an empty bounded WAL segment summary cache.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  pub(super) fn evict_before(&mut self, min_retained_seq: u64, first_live: Option<u64>) {
    let min_adv = min_retained_seq > self.min_retained_seq;
    if min_adv {
      self.min_retained_seq = min_retained_seq;
      self.verified_prefix_len = 0;
    }
    let Some(first_live) = first_live else {
      self.seg_li.clear();
      self.prefix_max_ts.clear();
      self.verified_prefix_len = 0;
      self.decoded_map.clear();
      self.oversized_seg = None;
      return;
    };
    let floor = if min_adv {
      min_retained_seq.max(first_live)
    } else {
      first_live
    };
    if self.seg_li.front().is_some_and(|s| s.first_seq < floor) {
      while self.seg_li.front().is_some_and(|s| s.first_seq < floor) {
        self.seg_li.pop_front();
        self.prefix_max_ts.pop_front();
      }
      self.verified_prefix_len = 0;
    }
    while self
      .decoded_map
      .first_key_value()
      .is_some_and(|(&seq, _)| seq < floor)
    {
      self.decoded_map.pop_first();
    }
    if let Some((seq, _)) = self.oversized_seg
      && seq < floor
    {
      self.oversized_seg = None;
    }
  }

  pub(super) fn insert(&mut self, summary: WalSegSummary) {
    if self
      .seg_li
      .back()
      .is_none_or(|b| b.first_seq < summary.first_seq)
    {
      if self.seg_li.len() >= MAX_WAL_SEG_SUMMARIES {
        self.seg_li.pop_front();
        self.prefix_max_ts.pop_front();
        self.verified_prefix_len = 0;
      }
      let pmax = self
        .prefix_max_ts
        .back()
        .copied()
        .flatten()
        .max(summary.max_ts);
      self.seg_li.push_back(summary);
      self.prefix_max_ts.push_back(pmax);
      return;
    }
    match self
      .seg_li
      .binary_search_by_key(&summary.first_seq, |s| s.first_seq)
    {
      Ok(idx) => {
        self.seg_li[idx] = summary;
        self.recompute_prefix_max_from(idx);
      }
      Err(idx) => {
        if self.seg_li.len() >= MAX_WAL_SEG_SUMMARIES {
          self.seg_li.pop_front();
          self.prefix_max_ts.pop_front();
          let ins = idx.saturating_sub(1);
          self.seg_li.insert(ins, summary);
          self.prefix_max_ts.insert(ins, summary.max_ts);
          self.recompute_prefix_max_from(ins);
        } else {
          self.seg_li.insert(idx, summary);
          self.prefix_max_ts.insert(idx, summary.max_ts);
          self.recompute_prefix_max_from(idx);
        }
      }
    }
    self.verified_prefix_len = 0;
  }

  fn recompute_prefix_max_from(&mut self, start_idx: usize) {
    let mut cur = if start_idx > 0 {
      self.prefix_max_ts[start_idx - 1]
    } else {
      None
    };
    for (seg, pmax) in self
      .seg_li
      .range(start_idx..)
      .zip(self.prefix_max_ts.range_mut(start_idx..))
    {
      cur = cur.max(seg.max_ts);
      *pmax = cur;
    }
  }

  pub(super) fn seg_summary_struct(&self, first_seq: u64) -> Option<WalSegSummary> {
    if let Some(last) = self.seg_li.back()
      && last.first_seq == first_seq
    {
      return Some(*last);
    }
    let idx = self
      .seg_li
      .binary_search_by_key(&first_seq, |s| s.first_seq)
      .ok()?;
    Some(self.seg_li[idx])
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
      .seg_summary_struct(first_seq)
      .map(|s| (s.first_seq, s.last_seq, s.min_ts, s.max_ts))
  }

  pub(super) fn get_decoded(
    &self,
    first_seq: u64,
    min_retained_seq: u64,
  ) -> Option<CachedDecodedSeg> {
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

  pub(super) fn insert_decoded(&mut self, first_seq: u64, entry: CachedDecodedSeg) {
    if entry.entries.len() > MAX_DECODED_SEG_EVENTS {
      self.oversized_seg = Some((first_seq, entry));
      return;
    }
    if !self.decoded_map.contains_key(&first_seq) && self.decoded_map.len() >= MAX_DECODED_SEG_CACHE
    {
      self.decoded_map.pop_first();
    }
    self.decoded_map.insert(first_seq, entry);
  }

  fn apply_intent_records(&mut self, rec_li: &[WalRecord]) -> Result<(), CdcPollErr> {
    if rec_li.last().is_none_or(|r| r.seq <= self.intent_seq) {
      return Ok(());
    }
    let start = if rec_li.first().is_some_and(|r| r.seq <= self.intent_seq) {
      rec_li.partition_point(|r| r.seq <= self.intent_seq)
    } else {
      0
    };
    let mut touched = false;
    for rec in &rec_li[start..] {
      for op in rec.op_li() {
        if let Some(user_key) = decode_intent_key_slice(&op.key) {
          if op.kind == WAL_OP_PUT {
            let start_ts = match decode_intent_start_ts(&op.val) {
              Ok(ts) => ts,
              Err(err) => {
                if touched {
                  self.cached_min_intent_ts = self.active_intents.values().copied().min();
                }
                return Err(err);
              }
            };
            if let Some(slot) = self.active_intents.get_mut(user_key) {
              *slot = start_ts;
            } else {
              self.active_intents.insert(user_key.to_vec(), start_ts);
            }
            touched = true;
          } else if op.kind == WAL_OP_DELETE && self.active_intents.remove(user_key).is_some() {
            touched = true;
          }
        }
      }
      self.intent_seq = rec.seq;
    }
    if touched {
      self.cached_min_intent_ts = self.active_intents.values().copied().min();
    }
    Ok(())
  }

  #[inline]
  pub(super) fn min_intent_ts(&self) -> Option<HlcTs> {
    self.cached_min_intent_ts
  }
}

async fn reseed_shard_intents<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  cache: &RefCell<ShardWalCdcCache>,
  last_wal_seq: u64,
) -> Result<(), CdcPollErr> {
  let intent_li = scan_intents_in_range(engine, b"", b"")
    .await
    .map_err(CdcPollErr::Kv)?;
  let mut c = cache.borrow_mut();
  c.active_intents.clear();
  let mut min_ts: Option<HlcTs> = None;
  for (k, r) in intent_li {
    min_ts = Some(min_ts.map_or(r.start_ts, |prev| prev.min(r.start_ts)));
    c.active_intents.insert(k, r.start_ts);
  }
  c.cached_min_intent_ts = min_ts;
  c.intent_seq = last_wal_seq;
  c.intents_seeded = true;
  Ok(())
}

pub(super) async fn sync_shard_intents<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  cache: &RefCell<ShardWalCdcCache>,
  ctx: &IntentSyncCtx<'_>,
) -> Result<(), CdcPollErr> {
  let (need_seed, intent_seq) = {
    let c = cache.borrow();
    let need = ctx.force_reseed
      || !c.intents_seeded
      || c.intent_seq < ctx.meta.min_retained_seq.saturating_sub(1);
    (need, c.intent_seq)
  };
  if need_seed {
    return reseed_shard_intents(engine, cache, ctx.last_wal_seq).await;
  }

  let start_idx = ctx
    .sealed_segs
    .partition_point(|&(first_seq, _)| first_seq <= intent_seq)
    .saturating_sub(1);

  let mut missing_segs: Vec<(u64, ObjKey)> = Vec::new();
  let mut has_new_in_newly_read = false;
  if start_idx < ctx.sealed_segs.len() {
    let c = cache.borrow();
    for (first_seq, obj_key) in &ctx.sealed_segs[start_idx..] {
      if let Some(&(last_seq, _)) = ctx.newly_read_segs.get(first_seq) {
        if last_seq > intent_seq {
          has_new_in_newly_read = true;
        }
        continue;
      }
      let maybe_after = c
        .seg_summary_struct(*first_seq)
        .is_none_or(|s| s.last_seq > intent_seq);
      if maybe_after {
        missing_segs.push((*first_seq, obj_key.clone()));
      }
    }
  }

  let has_new_pending = ctx
    .meta
    .pending_li
    .last()
    .is_some_and(|r| r.seq > intent_seq);

  if missing_segs.is_empty() {
    if !has_new_in_newly_read && !has_new_pending {
      return Ok(());
    }
    let mut c = cache.borrow_mut();
    if has_new_in_newly_read {
      for &(last_seq, ref rec_li) in ctx.newly_read_segs.values() {
        if last_seq > intent_seq {
          c.apply_intent_records(rec_li)?;
        }
      }
    }
    if has_new_pending {
      c.apply_intent_records(&ctx.meta.pending_li)?;
    }
    return Ok(());
  }

  // Gather all unapplied segments (missing historical segments + newly read segments) into one
  // strictly ascending `first_seq` map before advancing `intent_seq`.
  let mut ordered_segs: BTreeMap<u64, Rc<[WalRecord]>> = BTreeMap::new();
  if has_new_in_newly_read {
    for (&first_seq, &(last_seq, ref rec_li)) in ctx.newly_read_segs {
      if last_seq > intent_seq {
        ordered_segs.insert(first_seq, Rc::clone(rec_li));
      }
    }
  }
  for (first_seq, obj_key) in missing_segs {
    let Some(rec_li) = engine
      .read_wal_segment(first_seq, &obj_key)
      .await
      .map_err(|e| CdcPollErr::Kv(map_lsm_err(e)))?
    else {
      return reseed_shard_intents(engine, cache, ctx.last_wal_seq).await;
    };
    ordered_segs.insert(first_seq, rec_li);
  }

  let mut c = cache.borrow_mut();
  for rec_li in ordered_segs.values() {
    c.apply_intent_records(rec_li)?;
  }
  if has_new_pending {
    c.apply_intent_records(&ctx.meta.pending_li)?;
  }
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
  let last_seq = meta
    .pending_li
    .last()
    .map(|r| r.seq)
    .unwrap_or_else(|| meta.durable_wal_seq.max(cache.borrow().intent_seq));
  let empty_read = BTreeMap::new();
  sync_shard_intents(
    engine,
    cache,
    &IntentSyncCtx {
      meta: &meta,
      sealed_segs: &meta.sealed_seg_li,
      newly_read_segs: &empty_read,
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
