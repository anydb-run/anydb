//! Bounded range and prefix scan execution with SST filter, upper-bound, and tombstone pruning.

use core::{
  future::{Future, poll_fn},
  ops::Bound,
  pin::Pin,
  task::Poll,
};
use std::collections::VecDeque;

use anydb_kv_format::{DataBlock, EntryKind, SstFilterRef, SstIndexRef, SstMeta};
use anydb_spi_cache::{BlockCache, BlockKind};
use anydb_spi_obj::ObjStore;
use ordkey::prefix_end;

use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::parse_key,
  replay::MemTable,
};

impl<O: ObjStore, D, C: BlockCache> LsmEngine<O, D, C> {
  /// Bounded forward or reverse scan across `[start, end)` (empty `end` means unbounded).
  pub async fn scan(
    &self,
    start: &[u8],
    end: &[u8],
    reverse: bool,
    limit: usize,
  ) -> LsmResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.scan_inner(start, end, None, reverse, limit).await
  }

  /// Bounded forward or reverse prefix scan using explicit `prefix_end` upper bounds.
  pub async fn scan_prefix(
    &self,
    prefix: &[u8],
    reverse: bool,
    limit: usize,
  ) -> LsmResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let prefix_hint = if prefix.is_empty() {
      None
    } else {
      Some(prefix)
    };
    match prefix_end(prefix) {
      Some(end) => {
        self
          .scan_inner(prefix, &end, prefix_hint, reverse, limit)
          .await
      }
      None => {
        self
          .scan_inner(prefix, &[], prefix_hint, reverse, limit)
          .await
      }
    }
  }

  async fn scan_inner(
    &self,
    start: &[u8],
    end: &[u8],
    prefix_hint: Option<&[u8]>,
    reverse: bool,
    limit: usize,
  ) -> LsmResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if !end.is_empty() && start > end {
      return Err(LsmErr::InvalidRange);
    }
    if limit == 0 || (!end.is_empty() && start == end) {
      return Ok(Vec::new());
    }
    let mut merged: MemTable = MemTable::new();
    let sst_li = {
      let st = self.inner.state.borrow();
      merge_mem_range(&mut merged, &st.active, start, end);
      for imm in st.imm_li.iter().rev() {
        merge_mem_range(&mut merged, &imm.table, start, end);
      }
      let mut overlap: Vec<SstMeta> = st
        .manifest
        .sst_li
        .iter()
        .filter(|m| sst_overlaps(m, start, end))
        .cloned()
        .collect();
      overlap.reverse();
      overlap
    };

    let range = SstScanRange {
      start,
      end,
      prefix_hint,
      reverse,
      limit,
    };
    for (idx, meta) in sst_li.iter().enumerate() {
      if scan_satisfied_by_upper_bound(&merged, &sst_li[idx..], reverse, limit) {
        break;
      }
      self
        .merge_sst_range(meta, &sst_li[idx + 1..], range, &mut merged)
        .await?;
    }

    let mut out = Vec::new();
    if reverse {
      for (k, v) in merged.into_iter().rev() {
        if let Some(val) = v {
          out.push((k, val));
          if out.len() >= limit {
            break;
          }
        }
      }
    } else {
      for (k, v) in merged {
        if let Some(val) = v {
          out.push((k, val));
          if out.len() >= limit {
            break;
          }
        }
      }
    }
    Ok(out)
  }

  async fn merge_sst_range(
    &self,
    meta: &SstMeta,
    remaining_ssts: &[SstMeta],
    range: SstScanRange<'_>,
    merged: &mut MemTable,
  ) -> LsmResult<()> {
    let obj_key = parse_key(&meta.obj_key)?;
    let footer = self.fetch_footer(&obj_key, meta).await?;
    let filter_raw = self
      .fetch_block(
        &obj_key,
        meta.sst_id,
        footer.filter_off,
        footer.filter_len,
        BlockKind::Filter,
      )
      .await?;
    let filter = SstFilterRef::decode(&filter_raw)?;
    if let Some(prefix) = range.prefix_hint
      && !filter.may_contain_prefix(prefix)
    {
      return Ok(());
    }
    let lo = range.start.max(meta.min_key.as_slice());
    let hi = if range.end.is_empty() {
      meta.max_key.as_slice()
    } else {
      meta.max_key.as_slice().min(range.end)
    };
    if lo <= hi && !filter.may_have_range(lo, hi) {
      return Ok(());
    }

    let index_raw = self
      .fetch_block(
        &obj_key,
        meta.sst_id,
        footer.index_off,
        footer.index_len,
        BlockKind::Index,
      )
      .await?;
    let index = SstIndexRef::decode_checked(&index_raw)?;
    let (block_start, block_end) = find_block_bounds(&index, range.start, range.end);
    if block_start >= block_end {
      return Ok(());
    }

    let visit_li: Vec<usize> = if range.reverse {
      (block_start..block_end).rev().collect()
    } else {
      (block_start..block_end).collect()
    };

    const PREFETCH_BLOCKS: usize = 4;
    let mut queue = VecDeque::with_capacity(PREFETCH_BLOCKS);
    let mut next_push = 0_usize;

    for (pos, _) in visit_li.iter().enumerate() {
      while next_push < visit_li.len() && queue.len() < PREFETCH_BLOCKS {
        let block_idx = visit_li[next_push];
        next_push += 1;
        if let Some(entry) = index.get(block_idx) {
          let fut = Box::pin(self.fetch_block(
            &obj_key,
            meta.sst_id,
            entry.handle.off,
            entry.handle.len,
            BlockKind::Data,
          ));
          queue.push_back(PrefetchSlot::Pending(fut));
        }
      }

      let Some(block_res) = poll_next_prefetch(&mut queue).await else {
        continue;
      };
      let block_raw = block_res?;
      let block = DataBlock::decode(&block_raw)?;
      for item in block.entry_li()? {
        if item.key.as_slice() < range.start {
          continue;
        }
        if !range.end.is_empty() && item.key.as_slice() >= range.end {
          break;
        }
        let val = match item.kind {
          EntryKind::Put => Some(item.val),
          EntryKind::Delete => None,
        };
        merged.entry(item.key).or_insert(val);
      }

      let next_block_idx = visit_li.get(pos + 1).copied();
      if block_satisfied_early(merged, &index, next_block_idx, remaining_ssts, range) {
        break;
      }
    }
    Ok(())
  }
}

#[derive(Clone, Copy)]
struct SstScanRange<'a> {
  start: &'a [u8],
  end: &'a [u8],
  prefix_hint: Option<&'a [u8]>,
  reverse: bool,
  limit: usize,
}

enum PrefetchSlot<F: Future> {
  Pending(Pin<Box<F>>),
  Ready(Option<F::Output>),
}

async fn poll_next_prefetch<F: Future>(
  queue: &mut VecDeque<PrefetchSlot<F>>,
) -> Option<F::Output> {
  if queue.is_empty() {
    return None;
  }
  poll_fn(|cx| {
    for slot in queue.iter_mut() {
      if let PrefetchSlot::Pending(fut) = slot
        && let Poll::Ready(out) = fut.as_mut().poll(cx)
      {
        *slot = PrefetchSlot::Ready(Some(out));
      }
    }
    if let Some(PrefetchSlot::Ready(_)) = queue.front()
      && let Some(PrefetchSlot::Ready(out)) = queue.pop_front()
    {
      return Poll::Ready(out);
    }
    Poll::Pending
  })
  .await
}

fn find_block_bounds(index: &SstIndexRef<'_>, start: &[u8], end: &[u8]) -> (usize, usize) {
  let len = index.len();
  let mut lo = 0_usize;
  let mut hi = len;
  while lo < hi {
    let mid = lo + (hi - lo) / 2;
    let Some(entry) = index.get(mid) else {
      break;
    };
    if entry.last_key < start {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  let block_start = lo;
  if end.is_empty() || block_start >= len {
    return (block_start, len);
  }
  let mut hi_end = len;
  let mut lo_end = block_start;
  while lo_end < hi_end {
    let mid = lo_end + (hi_end - lo_end) / 2;
    let Some(entry) = index.get(mid) else {
      break;
    };
    if entry.first_key < end {
      lo_end = mid + 1;
    } else {
      hi_end = mid;
    }
  }
  (block_start, lo_end)
}

fn block_satisfied_early(
  merged: &MemTable,
  index: &SstIndexRef<'_>,
  next_block_idx: Option<usize>,
  remaining_ssts: &[SstMeta],
  range: SstScanRange<'_>,
) -> bool {
  if range.reverse {
    let block_max = next_block_idx
      .and_then(|i| index.get(i))
      .map(|e| e.last_key);
    let rem_max = remaining_ssts.iter().map(|m| m.max_key.as_slice()).max();
    let horizon = match (block_max, rem_max) {
      (Some(a), Some(b)) => Some(a.max(b)),
      (Some(a), None) => Some(a),
      (None, Some(b)) => Some(b),
      (None, None) => None,
    };
    let mut live_above = 0_usize;
    let bounds = match horizon {
      Some(h) => (Bound::Excluded(h), Bound::Unbounded),
      None => return false,
    };
    for (_, v) in merged.range::<[u8], _>(bounds) {
      if v.is_some() {
        live_above += 1;
        if live_above >= range.limit {
          return true;
        }
      }
    }
    false
  } else {
    let block_min = next_block_idx
      .and_then(|i| index.get(i))
      .map(|e| e.first_key);
    let rem_min = remaining_ssts.iter().map(|m| m.min_key.as_slice()).min();
    let horizon = match (block_min, rem_min) {
      (Some(a), Some(b)) => Some(a.min(b)),
      (Some(a), None) => Some(a),
      (None, Some(b)) => Some(b),
      (None, None) => None,
    };
    let mut live_below = 0_usize;
    let bounds = match horizon {
      Some(h) => (Bound::Unbounded, Bound::Excluded(h)),
      None => return false,
    };
    for (_, v) in merged.range::<[u8], _>(bounds) {
      if v.is_some() {
        live_below += 1;
        if live_below >= range.limit {
          return true;
        }
      }
    }
    false
  }
}

fn merge_mem_range(dst: &mut MemTable, src: &MemTable, start: &[u8], end: &[u8]) {
  let upper = if end.is_empty() {
    Bound::Unbounded
  } else {
    Bound::Excluded(end)
  };
  for (k, v) in src.range::<[u8], _>((Bound::Included(start), upper)) {
    dst.entry(k.clone()).or_insert_with(|| v.clone());
  }
}

fn scan_satisfied_by_upper_bound(
  merged: &MemTable,
  remaining_ssts: &[SstMeta],
  reverse: bool,
  limit: usize,
) -> bool {
  if reverse {
    let Some(rem_max) = remaining_ssts.iter().map(|m| m.max_key.as_slice()).max() else {
      return true;
    };
    let mut live_above = 0_usize;
    for (_, v) in merged.range::<[u8], _>((Bound::Excluded(rem_max), Bound::Unbounded)) {
      if v.is_some() {
        live_above += 1;
        if live_above >= limit {
          return true;
        }
      }
    }
    false
  } else {
    let Some(rem_min) = remaining_ssts.iter().map(|m| m.min_key.as_slice()).min() else {
      return true;
    };
    let mut live_below = 0_usize;
    for (_, v) in merged.range::<[u8], _>((Bound::Unbounded, Bound::Excluded(rem_min))) {
      if v.is_some() {
        live_below += 1;
        if live_below >= limit {
          return true;
        }
      }
    }
    false
  }
}

fn sst_overlaps(meta: &SstMeta, start: &[u8], end: &[u8]) -> bool {
  meta.max_key.as_slice() >= start && (end.is_empty() || meta.min_key.as_slice() < end)
}
