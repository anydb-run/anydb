//! Bounded range and prefix scan execution with SST filter, upper-bound, and tombstone pruning.

use core::{
  future::{Future, poll_fn},
  ops::Bound,
  pin::Pin,
  task::Poll,
};
use std::{collections::VecDeque, rc::Rc};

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
    let manifest = {
      let st = self.inner.state.borrow();
      merge_mem_range(&mut merged, &st.active, start, end);
      for imm in st.imm_li.iter().rev() {
        merge_mem_range(&mut merged, &imm.table, start, end);
      }
      Rc::clone(&st.manifest)
    };
    let sst_li: Vec<&SstMeta> = manifest
      .sst_li
      .iter()
      .rev()
      .filter(|m| sst_overlaps(m, start, end))
      .collect();

    let mut suffix_bounds: Vec<Option<&[u8]>> = vec![None; sst_li.len() + 1];
    for idx in (0..sst_li.len()).rev() {
      let key_bound = if reverse {
        sst_li[idx].max_key.as_slice()
      } else {
        sst_li[idx].min_key.as_slice()
      };
      suffix_bounds[idx] = Some(match suffix_bounds[idx + 1] {
        Some(prev) => {
          if reverse { prev.max(key_bound) } else { prev.min(key_bound) }
        }
        None => key_bound,
      });
    }

    let range = SstScanRange {
      start,
      end,
      prefix_hint,
      reverse,
      limit,
    };
    for (idx, &meta) in sst_li.iter().enumerate() {
      if satisfied_beyond_horizon(&merged, suffix_bounds[idx], reverse, limit) {
        break;
      }
      self
        .merge_sst_range(meta, suffix_bounds[idx + 1], range, &mut merged)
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
    rem_bound: Option<&[u8]>,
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

      let next_block_bound = visit_li
        .get(pos + 1)
        .copied()
        .and_then(|i| index.get(i))
        .map(|e| if range.reverse { e.last_key } else { e.first_key });
      let horizon = match (next_block_bound, rem_bound) {
        (Some(a), Some(b)) => Some(if range.reverse { a.max(b) } else { a.min(b) }),
        (Some(a), None) | (None, Some(a)) => Some(a),
        (None, None) => None,
      };
      if horizon.is_some()
        && satisfied_beyond_horizon(merged, horizon, range.reverse, range.limit)
      {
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

fn satisfied_beyond_horizon(
  merged: &MemTable,
  horizon: Option<&[u8]>,
  reverse: bool,
  limit: usize,
) -> bool {
  let Some(h) = horizon else {
    return true;
  };
  let mut live_cnt = 0_usize;
  let range_iter = if reverse {
    merged.range::<[u8], _>((Bound::Excluded(h), Bound::Unbounded))
  } else {
    merged.range::<[u8], _>((Bound::Unbounded, Bound::Excluded(h)))
  };
  for (_, v) in range_iter {
    if v.is_some() {
      live_cnt += 1;
      if live_cnt >= limit {
        return true;
      }
    }
  }
  false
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

fn sst_overlaps(meta: &SstMeta, start: &[u8], end: &[u8]) -> bool {
  meta.max_key.as_slice() >= start && (end.is_empty() || meta.min_key.as_slice() < end)
}
