//! Ordered multi-shard CDC event draining, pagination threshold checks, and same-ts caching.

use std::rc::Rc;

use anydb_spi_kv::{CdcCursor, CdcEvent, CdcPage};
use hlc_clock::HlcTs;

use super::{MvccGroupedMap, ShardCdcPage};

pub(super) type SameTsSlice = (HlcTs, Rc<[CdcEvent]>);

#[derive(Clone, Copy)]
pub(super) struct CdcPollFilter {
  pub(super) after: CdcCursor,
  pub(super) include_same_ts: bool,
  pub(super) resolved_ts: HlcTs,
  pub(super) strict_lt_ts: Option<HlcTs>,
}

pub(super) fn has_enough_ordered_events(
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

pub(super) fn drain_ordered_events(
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
        .insert(ev.key, (ev.txn_source, ev.op, ev.val));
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

  let cache_candidate = if after > CdcCursor::ZERO
    && effective_resolved > after.commit_ts
    && strict_lt_ts.is_none_or(|b| b > after.commit_ts)
    && merged
      .get(&after.commit_ts)
      .is_some_and(|m| m.len() > limit && m.len() <= 65_536)
  {
    merged.get(&after.commit_ts).map(|key_map| {
      let evs: Vec<CdcEvent> = key_map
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
      (after.commit_ts, Rc::from(evs))
    })
  } else {
    None
  };

  let (event_li, mut has_more) = drain_ordered_events(
    merged,
    &CdcPollFilter {
      after,
      include_same_ts: false,
      resolved_ts: effective_resolved,
      strict_lt_ts,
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
    cache_candidate,
  )
}
