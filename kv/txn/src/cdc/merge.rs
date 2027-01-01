//! Ordered multi-shard CDC event draining, pagination threshold checks, and same-ts caching.

use std::rc::Rc;

use anydb_spi_kv::{CdcCursor, CdcEvent, CdcPage};
use hlc_clock::HlcTs;

use super::{CachedDecodedSeg, MvccGroupedMap, ShardCdcPage};

pub(super) type SameTsSlice = (HlcTs, Rc<[CdcEvent]>);

#[derive(Clone, Copy)]
pub(super) struct CdcPollFilter {
  pub(super) after: CdcCursor,
  pub(super) include_same_ts: bool,
  pub(super) resolved_ts: HlcTs,
  pub(super) strict_lt_ts: Option<HlcTs>,
  pub(super) after_ts_seq_base: u32,
}

#[inline]
fn entry_event_cnt(commit_ts: HlcTs, key_cnt: usize, filter: &CdcPollFilter) -> usize {
  if commit_ts > filter.resolved_ts
    || filter.strict_lt_ts.is_some_and(|b| commit_ts >= b)
    || commit_ts < filter.after.commit_ts
  {
    return 0;
  }
  if filter.include_same_ts || commit_ts > filter.after.commit_ts {
    return key_cnt;
  }
  if filter.after.seq == u32::MAX {
    return 0;
  }
  let skip = filter.after.seq.saturating_sub(filter.after_ts_seq_base) as usize;
  key_cnt.saturating_sub(skip)
}

pub(super) struct SettledCount {
  target_cnt: usize,
  settled_before: Option<HlcTs>,
  settled_cnt: usize,
}

impl SettledCount {
  pub(super) const fn new(target_cnt: usize) -> Self {
    Self {
      target_cnt,
      settled_before: None,
      settled_cnt: 0,
    }
  }

  pub(super) fn count_before(
    &mut self,
    grouped: &MvccGroupedMap,
    filter: &CdcPollFilter,
    bound_ts: HlcTs,
    safe_ts: Option<HlcTs>,
  ) -> usize {
    if self.settled_before.is_some_and(|prev| prev > bound_ts) {
      return count_ordered_events_before(grouped, filter, self.target_cnt, bound_ts);
    }
    if self.settled_cnt >= self.target_cnt {
      return self.settled_cnt;
    }
    let settle_lim = safe_ts.map_or(bound_ts, |s| s.min(bound_ts));
    if self.settled_before.is_none_or(|prev| prev < settle_lim) {
      let mut hit_ceil = false;
      for (&commit_ts, key_map) in match self.settled_before {
        Some(prev) => grouped.range(prev..settle_lim),
        None => grouped.range(..settle_lim),
      } {
        if commit_ts > filter.resolved_ts || filter.strict_lt_ts.is_some_and(|b| commit_ts >= b) {
          hit_ceil = true;
          break;
        }
        let add = entry_event_cnt(commit_ts, key_map.len(), filter);
        self.settled_cnt = self.settled_cnt.saturating_add(add);
        if self.settled_cnt >= self.target_cnt {
          return self.settled_cnt;
        }
      }
      self.settled_before = Some(settle_lim);
      if hit_ceil {
        return self.settled_cnt;
      }
    }
    if self.settled_cnt >= self.target_cnt || settle_lim >= bound_ts {
      return self.settled_cnt;
    }
    let mut cnt = self.settled_cnt;
    let tail_start = self.settled_before.unwrap_or(settle_lim);
    for (&commit_ts, key_map) in grouped.range(tail_start..bound_ts) {
      if commit_ts > filter.resolved_ts || filter.strict_lt_ts.is_some_and(|b| commit_ts >= b) {
        break;
      }
      cnt = cnt.saturating_add(entry_event_cnt(commit_ts, key_map.len(), filter));
      if cnt >= self.target_cnt {
        return cnt;
      }
    }
    cnt
  }
}

pub(super) fn count_ordered_events_before(
  grouped: &MvccGroupedMap,
  filter: &CdcPollFilter,
  target_cnt: usize,
  next_min_ts: HlcTs,
) -> usize {
  let mut cnt = 0_usize;
  for (&commit_ts, key_map) in grouped.range(..next_min_ts) {
    if commit_ts > filter.resolved_ts || filter.strict_lt_ts.is_some_and(|b| commit_ts >= b) {
      break;
    }
    cnt = cnt.saturating_add(entry_event_cnt(commit_ts, key_map.len(), filter));
    if cnt >= target_cnt {
      return cnt;
    }
  }
  cnt
}

pub(super) fn try_emit_decoded_seg_direct(
  decoded: &CachedDecodedSeg,
  filter: &CdcPollFilter,
  limit: usize,
  next_seg_min_ts: Option<HlcTs>,
) -> Option<(Vec<CdcEvent>, bool)> {
  let start_pos = decoded
    .entries
    .partition_point(|e| e.commit_ts < filter.after.commit_ts);
  let needed_plus_one = limit.saturating_add(1);
  let mut cnt = 0_usize;
  let mut pos = start_pos;
  while pos < decoded.entries.len() {
    let commit_ts = decoded.entries[pos].commit_ts;
    if commit_ts > filter.resolved_ts || filter.strict_lt_ts.is_some_and(|b| commit_ts >= b) {
      break;
    }
    if next_seg_min_ts.is_some_and(|nm| commit_ts >= nm) {
      break;
    }
    let run_len = decoded.entries[pos..].partition_point(|e| e.commit_ts == commit_ts);
    let skip = if commit_ts == filter.after.commit_ts && !filter.include_same_ts {
      (filter.after.seq as usize).min(run_len)
    } else {
      0
    };
    let avail = if commit_ts == filter.after.commit_ts
      && !filter.include_same_ts
      && filter.after.seq == u32::MAX
    {
      0
    } else {
      run_len - skip
    };
    cnt = cnt.saturating_add(avail);
    if cnt >= needed_plus_one {
      break;
    }
    pos += run_len;
  }

  if next_seg_min_ts.is_some() && cnt < needed_plus_one {
    return None;
  }
  if cnt == 0 {
    return Some((Vec::new(), false));
  }

  let emit_cnt = cnt.min(limit);
  let has_more = cnt > limit;
  let mut event_li = Vec::with_capacity(emit_cnt);
  pos = start_pos;
  'emit: while pos < decoded.entries.len() && event_li.len() < emit_cnt {
    let commit_ts = decoded.entries[pos].commit_ts;
    if commit_ts > filter.resolved_ts || filter.strict_lt_ts.is_some_and(|b| commit_ts >= b) {
      break;
    }
    if next_seg_min_ts.is_some_and(|nm| commit_ts >= nm) {
      break;
    }
    let run_len = decoded.entries[pos..].partition_point(|e| e.commit_ts == commit_ts);
    let skip = if commit_ts == filter.after.commit_ts && !filter.include_same_ts {
      (filter.after.seq as usize).min(run_len)
    } else {
      0
    };
    for (rel_idx, entry) in decoded.entries[pos + skip..pos + run_len]
      .iter()
      .enumerate()
    {
      let idx = skip + rel_idx;
      let seq = u32::try_from(idx.saturating_add(1)).unwrap_or(u32::MAX);
      let include = if filter.include_same_ts {
        commit_ts >= filter.after.commit_ts
      } else {
        CdcCursor::new(commit_ts, seq) > filter.after
      };
      if !include {
        continue;
      }
      if event_li.len() >= emit_cnt {
        break 'emit;
      }
      event_li.push(CdcEvent {
        start_ts: entry.start_ts,
        commit_ts,
        seq,
        txn_source: entry.txn_source,
        op: entry.op,
        key: decoded.key_bytes(entry).to_vec(),
        val: decoded.val_bytes(entry).map(<[u8]>::to_vec),
      });
    }
    pos += run_len;
  }
  Some((event_li, has_more))
}

pub(super) fn merge_decoded_seg_into_grouped(
  decoded: &CachedDecodedSeg,
  grouped: &mut MvccGroupedMap,
  filter: &mut CdcPollFilter,
  settled: &mut SettledCount,
  next_seg_min_ts: Option<HlcTs>,
) -> bool {
  let target_cnt = settled.target_cnt;
  let mut pos = decoded
    .entries
    .partition_point(|e| e.commit_ts < filter.after.commit_ts);
  while pos < decoded.entries.len() {
    let commit_ts = decoded.entries[pos].commit_ts;
    if commit_ts > filter.resolved_ts || filter.strict_lt_ts.is_some_and(|b| commit_ts >= b) {
      break;
    }
    let run_len = decoded.entries[pos..].partition_point(|e| e.commit_ts == commit_ts);
    let run_end = pos + run_len;
    let safe_ts = Some(next_seg_min_ts.map_or(commit_ts, |nm| nm.min(commit_ts)));

    if next_seg_min_ts.is_none_or(|nm| nm >= commit_ts)
      && settled.count_before(grouped, filter, commit_ts, safe_ts) >= target_cnt
    {
      return true;
    }

    let exclusive_ts =
      !grouped.contains_key(&commit_ts) && next_seg_min_ts.is_none_or(|nm| nm > commit_ts);
    let (slice_start, slice_end, hit_limit_at_ts) = if exclusive_ts {
      let prior_cnt = settled.count_before(grouped, filter, commit_ts, safe_ts);
      let remaining_needed = target_cnt.saturating_sub(prior_cnt);
      if remaining_needed == 0 {
        return true;
      }
      let slice_start = if commit_ts == filter.after.commit_ts && !filter.include_same_ts {
        let skip = (filter.after.seq as usize).min(run_len);
        if skip >= run_len {
          pos = run_end;
          continue;
        }
        filter.after_ts_seq_base = u32::try_from(skip).unwrap_or(u32::MAX);
        pos + skip
      } else {
        pos
      };
      let take = (run_end - slice_start).min(remaining_needed);
      (slice_start, slice_start + take, take == remaining_needed)
    } else {
      (pos, run_end, false)
    };

    let key_map = grouped.entry(commit_ts).or_default();
    for entry in &decoded.entries[slice_start..slice_end] {
      key_map.insert(
        decoded.key_bytes(entry).to_vec(),
        (
          entry.start_ts,
          entry.txn_source,
          entry.op,
          decoded.val_bytes(entry).map(<[u8]>::to_vec),
        ),
      );
    }
    if hit_limit_at_ts {
      return true;
    }
    pos = run_end;
  }
  false
}

pub(super) fn drain_ordered_events(
  grouped: MvccGroupedMap,
  filter: &CdcPollFilter,
  limit: usize,
) -> (Vec<CdcEvent>, bool) {
  if grouped.is_empty() {
    return (Vec::new(), false);
  }
  let mut event_li = Vec::with_capacity(limit.min(256));
  let mut has_more = false;
  'outer: for (commit_ts, key_map) in grouped {
    if commit_ts > filter.resolved_ts || filter.strict_lt_ts.is_some_and(|b| commit_ts >= b) {
      break;
    }
    if commit_ts < filter.after.commit_ts {
      continue;
    }
    let seq_base = if commit_ts == filter.after.commit_ts {
      filter.after_ts_seq_base
    } else {
      0
    };
    for (idx, (key, (start_ts, txn_source, op, val))) in key_map.into_iter().enumerate() {
      let seq = seq_base.saturating_add(u32::try_from(idx.saturating_add(1)).unwrap_or(u32::MAX));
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
        start_ts,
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

/// Merges per-shard CDC pages without caching `O(M)` same-timestamp slices.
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

  let mut effective_resolved = min_resolved;
  let mut min_trunc: Option<(HlcTs, usize)> = None;
  for sp in &shard_pages {
    if sp.page.has_more {
      let trunc_ts = sp
        .page
        .event_li
        .last()
        .map_or(after.commit_ts, |ev| ev.commit_ts);
      effective_resolved = effective_resolved.min(trunc_ts);
      let at_trunc = sp
        .page
        .event_li
        .iter()
        .rev()
        .take_while(|ev| ev.commit_ts == trunc_ts)
        .count();
      min_trunc = Some(match min_trunc {
        Some((prev_ts, prev_cnt)) if prev_ts < trunc_ts => (prev_ts, prev_cnt),
        Some((prev_ts, prev_cnt)) if prev_ts == trunc_ts => (prev_ts, prev_cnt.min(at_trunc)),
        _ => (trunc_ts, at_trunc),
      });
    }
  }

  let mut any_shard_more = false;
  let mut merged = MvccGroupedMap::new();
  for sp in shard_pages {
    if sp.page.has_more
      && sp
        .page
        .event_li
        .last()
        .is_none_or(|ev| ev.commit_ts <= effective_resolved)
    {
      any_shard_more = true;
    }
    for ev in sp.page.event_li {
      if ev.commit_ts > effective_resolved {
        continue;
      }
      merged
        .entry(ev.commit_ts)
        .or_default()
        .insert(ev.key, (ev.start_ts, ev.txn_source, ev.op, ev.val));
    }
  }

  let mut strict_lt_ts = None;
  if let Some((trunc_ts, min_at_trunc)) = min_trunc
    && trunc_ts <= min_resolved
  {
    let before_trunc: usize = merged
      .range(..trunc_ts)
      .filter(|&(&ts, _)| ts >= after.commit_ts)
      .flat_map(|(&ts, key_map)| {
        (0..key_map.len()).filter(move |&idx| {
          let seq = u32::try_from(idx.saturating_add(1)).unwrap_or(u32::MAX);
          CdcCursor::new(ts, seq) > after
        })
      })
      .count();
    if before_trunc > 0 && before_trunc.saturating_add(min_at_trunc) <= limit {
      strict_lt_ts = Some(trunc_ts);
      any_shard_more = true;
    }
  }

  let (event_li, mut has_more) = drain_ordered_events(
    merged,
    &CdcPollFilter {
      after,
      include_same_ts: false,
      resolved_ts: effective_resolved,
      strict_lt_ts,
      after_ts_seq_base: 0,
    },
    limit,
  );
  if !has_more && any_shard_more {
    has_more = true;
  }
  let next_cursor = event_li.last().map_or(after, CdcEvent::cursor);
  (
    CdcPage {
      event_li,
      next_cursor,
      has_more,
    },
    None,
  )
}
