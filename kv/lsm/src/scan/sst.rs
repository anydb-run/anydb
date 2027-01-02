//! Per-SST streaming block reader and bounded lookahead prefetcher for LSM scans.

use core::{
  array,
  cell::OnceCell,
  cmp::Ordering,
  future::{Future, poll_fn},
  mem,
  pin::Pin,
  task::{Context, Poll},
};
use std::collections::BTreeMap;

use anydb_kv_format::{BlockHandle, DataBlock, EntryKind, FilterKeyDomain, SstIndexRef, SstMeta};
use anydb_spi_cache::{BlockCache, BlockKind, CacheHint};
use anydb_spi_obj::{ObjKey, ObjStore};
use hio_exec::try_now_ns;

use super::{
  DecodedEntry, MAX_PREFETCH_BLOCKS, ScanOpts, StepResult,
  coalesce::{
    DEFAULT_COALESCE_LOOKAHEAD_BLOCKS, DataWindowReq, MAX_COALESCE_LOOKAHEAD_BLOCKS,
    fetch_coalesced_data_window, fetch_coalesced_meta,
  },
};
use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::{compare_domain_keys, domain_max, domain_min, sst_obj_key},
  read::{
    BlockSlice, decode_data_slice, decode_filter_slice, decode_index_slice, record_tier_read,
  },
};

pub(super) const MAX_INFLIGHT_SLOTS: usize = 8;
const _: () = assert!(MAX_PREFETCH_BLOCKS >= 1);
const _: () = assert!(MAX_PREFETCH_BLOCKS * 2 <= MAX_INFLIGHT_SLOTS);

type ReadySlots<C> = [Option<LsmResult<BlockSlice<<C as BlockCache>::Block>>>; MAX_PREFETCH_BLOCKS];

#[derive(Clone, Copy)]
struct SlotMeta {
  stream_idx: usize,
  block_idx: usize,
}

struct SstStreamingState<C: BlockCache> {
  blocks: Vec<(BlockHandle, Vec<u8>)>,
  next_decode_idx: usize,
  next_prefetch_idx: usize,
  ready_slots: ReadySlots<C>,
  in_flight_cnt: usize,
  coalesced_buf: BTreeMap<usize, BlockSlice<C::Block>>,
  coalesce_lookahead: usize,
  cur_block: Option<(DataBlock, Vec<u8>, usize)>,
  cur_entries: Vec<DecodedEntry>,
  cur_pos: usize,
}

#[inline]
const fn initial_coalesce_lookahead(limit: usize) -> usize {
  if limit <= 1 {
    1
  } else if limit <= 4 {
    4
  } else if limit <= 8 {
    8
  } else if limit < DEFAULT_COALESCE_LOOKAHEAD_BLOCKS {
    limit
  } else {
    DEFAULT_COALESCE_LOOKAHEAD_BLOCKS
  }
}

#[inline]
const fn next_coalesce_lookahead(cur: usize, limit: usize) -> usize {
  let stepped = match cur {
    0 | 1 => 4,
    2..=4 => 8,
    5..=8 => 16,
    _ => MAX_COALESCE_LOOKAHEAD_BLOCKS,
  };
  let cap = if limit < MAX_COALESCE_LOOKAHEAD_BLOCKS {
    limit
  } else {
    MAX_COALESCE_LOOKAHEAD_BLOCKS
  };
  if stepped > cap {
    if cap == 0 { 1 } else { cap }
  } else {
    stepped
  }
}

enum SstCursorState<C: BlockCache> {
  Unopened,
  Streaming(Box<SstStreamingState<C>>),
  Exhausted,
}

#[derive(Clone, Copy)]
pub(super) struct StreamQuery<'a> {
  pub(super) domain: FilterKeyDomain,
  pub(super) start: &'a [u8],
  pub(super) end: &'a [u8],
  pub(super) prefix_hint: Option<&'a [u8]>,
  pub(super) point_prefix: Option<(&'a [u8], u64)>,
  pub(super) opts: ScanOpts,
  pub(super) coalesce: bool,
}

pub(super) struct SstStream<'a, O: ObjStore, D, C: BlockCache> {
  engine: &'a LsmEngine<O, D, C>,
  meta: &'a SstMeta,
  domain: FilterKeyDomain,
  start: &'a [u8],
  end: &'a [u8],
  prefix_hint: Option<&'a [u8]>,
  point_prefix: Option<(&'a [u8], u64)>,
  opts: ScanOpts,
  coalesce: bool,
  state: SstCursorState<C>,
}

impl<'a, O: ObjStore, D, C: BlockCache> SstStream<'a, O, D, C> {
  pub(super) fn new(
    engine: &'a LsmEngine<O, D, C>,
    meta: &'a SstMeta,
    query: StreamQuery<'a>,
  ) -> Self {
    Self {
      engine,
      meta,
      domain: query.domain,
      start: query.start,
      end: query.end,
      prefix_hint: query.prefix_hint,
      point_prefix: query.point_prefix,
      opts: query.opts,
      coalesce: query.coalesce,
      state: SstCursorState::Unopened,
    }
  }

  pub(super) fn peek_next_key(&self) -> Option<Vec<u8>> {
    let SstCursorState::Streaming(st) = &self.state else {
      return None;
    };
    if let Some((key, _)) = st.cur_entries.get(st.cur_pos) {
      return Some(key.clone());
    }
    if let Some((_, resume_key, _)) = &st.cur_block {
      return Some(resume_key.clone());
    }
    st.blocks
      .get(st.next_decode_idx)
      .map(|(_, bound_key)| bound_key.clone())
  }

  async fn open_stream(&mut self, obj_key_cell: &OnceCell<ObjKey>) -> LsmResult<()> {
    let parsed_key = sst_obj_key(self.engine.shard_id(), self.meta)?;
    let obj_key = obj_key_cell.get_or_init(|| parsed_key);
    let (filter_raw, index_raw) = fetch_sst_filter_index(self.engine, obj_key, self.meta).await?;
    let filter = decode_filter_slice(&filter_raw)?;
    if filter.key_domain() == self.domain {
      if let Some((pfx, pfx_hash)) = self.point_prefix
        && filter.key_domain() == FilterKeyDomain::UserKeyPrefix
        && !filter.may_contain_prefix_hash(pfx, self.end, pfx_hash)
      {
        self.state = SstCursorState::Exhausted;
        return Ok(());
      }
      if let Some(prefix) = self.prefix_hint
        && !filter.may_contain_prefix(prefix)
      {
        self.state = SstCursorState::Exhausted;
        return Ok(());
      }
      let lo = domain_max(self.domain, self.start, self.meta.min_key.as_slice());
      let hi = if self.end.is_empty() {
        self.meta.max_key.as_slice()
      } else {
        domain_min(self.domain, self.meta.max_key.as_slice(), self.end)
      };
      if compare_domain_keys(self.domain, lo, hi) != Ordering::Greater
        && !filter.may_have_range(lo, hi)
      {
        self.state = SstCursorState::Exhausted;
        return Ok(());
      }
    }

    let mut part_handles = Vec::new();
    let mut flat_blocks = Vec::new();
    let is_partitioned = {
      let index = decode_index_slice(&index_raw)?;
      if index.is_partitioned() {
        collect_leaf_entries(self.domain, &index, self.start, self.end, &mut part_handles)?;
        true
      } else {
        collect_leaf_entries(self.domain, &index, self.start, self.end, &mut flat_blocks)?;
        false
      }
    };

    let leaf_entries = if is_partitioned {
      let part_reqs: Vec<(usize, BlockHandle, BlockKind)> = part_handles
        .iter()
        .enumerate()
        .map(|(idx, &(part_handle, ..))| (idx, part_handle, BlockKind::Index))
        .collect();
      let mut part_blocks =
        fetch_coalesced_meta(self.engine, obj_key, self.meta.sst_id, &part_reqs).await?;
      let mut out = Vec::new();
      for idx in 0..part_handles.len() {
        let part_raw = part_blocks
          .remove(&idx)
          .ok_or_else(|| LsmErr::Obj(Box::from("missing coalesced SST index partition")))?;
        let part_idx = decode_index_slice(&part_raw)?;
        collect_leaf_entries(self.domain, &part_idx, self.start, self.end, &mut out)?;
      }
      out
    } else {
      flat_blocks
    };

    if leaf_entries.is_empty() {
      self.state = SstCursorState::Exhausted;
      return Ok(());
    }

    let mut blocks = Vec::with_capacity(leaf_entries.len());
    if self.opts.reverse {
      for (handle, _, sep_key) in leaf_entries.into_iter().rev() {
        blocks.push((handle, sep_key));
      }
    } else {
      for (idx, (handle, prev_sep, _)) in leaf_entries.into_iter().enumerate() {
        let bound_key = if idx == 0 {
          domain_max(self.domain, self.start, self.meta.min_key.as_slice()).to_vec()
        } else {
          prev_sep
        };
        blocks.push((handle, bound_key));
      }
    }

    self.state = SstCursorState::Streaming(Box::new(SstStreamingState {
      blocks,
      next_decode_idx: 0,
      next_prefetch_idx: 0,
      ready_slots: array::from_fn(|_| None),
      in_flight_cnt: 0,
      coalesced_buf: BTreeMap::new(),
      coalesce_lookahead: initial_coalesce_lookahead(self.opts.limit),
      cur_block: None,
      cur_entries: Vec::new(),
      cur_pos: 0,
    }));
    Ok(())
  }

  async fn next_coalesced_block(&mut self, obj_key: &ObjKey) -> LsmResult<BlockSlice<C::Block>> {
    let SstCursorState::Streaming(st) = &mut self.state else {
      return Err(LsmErr::Obj(Box::from("invalid SST stream state")));
    };
    let cur_idx = st.next_decode_idx;
    if let Some(blk) = st.coalesced_buf.remove(&cur_idx) {
      st.next_decode_idx += 1;
      return Ok(blk);
    }
    let lookahead = st.coalesce_lookahead.clamp(1, self.opts.limit.max(1));
    let mut fetched = fetch_coalesced_data_window(
      self.engine,
      obj_key,
      self.meta.sst_id,
      &st.blocks,
      DataWindowReq {
        head_idx: cur_idx,
        lookahead,
        hint: self.opts.data_cache_hint,
        buffered: &st.coalesced_buf,
      },
    )
    .await?;
    let head = fetched
      .remove(&cur_idx)
      .ok_or_else(|| LsmErr::Obj(Box::from("missing head SST coalesced block")))?;
    st.coalesced_buf.extend(fetched);
    st.coalesce_lookahead = next_coalesce_lookahead(lookahead, self.opts.limit);
    st.next_decode_idx += 1;
    Ok(head)
  }
}

pub(super) struct PrefetchWindow<'w, Fut, F> {
  slots: [Pin<&'w mut Option<Fut>>; MAX_INFLIGHT_SLOTS],
  meta: [Option<SlotMeta>; MAX_INFLIGHT_SLOTS],
  make_fetch: F,
}

impl<'w, Fut, F> PrefetchWindow<'w, Fut, F> {
  pub(super) fn new(slots: [Pin<&'w mut Option<Fut>>; MAX_INFLIGHT_SLOTS], make_fetch: F) -> Self {
    Self {
      slots,
      meta: [None; MAX_INFLIGHT_SLOTS],
      make_fetch,
    }
  }

  fn steal_lookahead_slot<O: ObjStore, D, C: BlockCache>(
    &mut self,
    sst_streams: &mut [SstStream<'_, O, D, C>],
    active_stream: usize,
  ) -> Option<usize> {
    let mut best: Option<(usize, usize, usize)> = None;
    for (slot_i, meta_opt) in self.meta.iter().enumerate() {
      let Some(meta) = meta_opt else {
        continue;
      };
      if meta.stream_idx == active_stream {
        continue;
      }
      // Only steal lookahead depth >= 2 so demand heads (including prefetch_blocks == 0) stay pinned.
      if let SstCursorState::Streaming(st) = &sst_streams[meta.stream_idx].state
        && st.next_prefetch_idx > st.next_decode_idx + 1
        && meta.block_idx + 1 == st.next_prefetch_idx
      {
        let dist = meta.block_idx - st.next_decode_idx;
        if best.is_none_or(|(_, _, best_dist)| dist > best_dist) {
          best = Some((slot_i, meta.stream_idx, dist));
        }
      }
    }
    let (slot_i, victim_stream, _) = best?;
    self.slots[slot_i].as_mut().set(None);
    self.meta[slot_i] = None;
    if let SstCursorState::Streaming(st) = &mut sst_streams[victim_stream].state {
      st.next_prefetch_idx = st.next_prefetch_idx.saturating_sub(1);
      st.in_flight_cnt = st.in_flight_cnt.saturating_sub(1);
    }
    Some(slot_i)
  }

  fn fill_stream<O: ObjStore, D, C: BlockCache>(
    &mut self,
    sst_streams: &mut [SstStream<'_, O, D, C>],
    stream_idx: usize,
    mark_new: &mut [bool; MAX_INFLIGHT_SLOTS],
  ) where
    F: FnMut(usize, BlockHandle, CacheHint) -> Fut,
    Fut: Future<Output = LsmResult<BlockSlice<C::Block>>>,
  {
    let hint = sst_streams[stream_idx].opts.data_cache_hint;
    let prefetch_blocks = sst_streams[stream_idx].opts.prefetch_blocks;
    // `prefetch_blocks == 0` disables lookahead while still allowing the demand head block.
    let window_cap = if prefetch_blocks == 0 {
      1
    } else {
      prefetch_blocks.min(MAX_PREFETCH_BLOCKS)
    };
    loop {
      let (handle, b_idx, need_head) = {
        let SstCursorState::Streaming(st) = &sst_streams[stream_idx].state else {
          break;
        };
        let target_end = st
          .next_decode_idx
          .saturating_add(window_cap)
          .min(st.blocks.len());
        if st.next_prefetch_idx >= target_end {
          break;
        }
        (
          st.blocks[st.next_prefetch_idx].0,
          st.next_prefetch_idx,
          st.next_prefetch_idx == st.next_decode_idx,
        )
      };

      let slot_i = if let Some(idx) = self.meta.iter().position(Option::is_none) {
        idx
      } else if need_head {
        let Some(evict_idx) = self.steal_lookahead_slot(sst_streams, stream_idx) else {
          break;
        };
        evict_idx
      } else {
        break;
      };

      let fut = (self.make_fetch)(stream_idx, handle, hint);
      self.slots[slot_i].as_mut().set(Some(fut));
      self.meta[slot_i] = Some(SlotMeta {
        stream_idx,
        block_idx: b_idx,
      });
      mark_new[slot_i] = true;
      if let SstCursorState::Streaming(st) = &mut sst_streams[stream_idx].state {
        st.next_prefetch_idx += 1;
        st.in_flight_cnt += 1;
      }
    }
  }

  fn poll_slot_once<O: ObjStore, D, C: BlockCache>(
    &mut self,
    sst_streams: &mut [SstStream<'_, O, D, C>],
    slot_i: usize,
    cx: &mut Context<'_>,
  ) -> bool
  where
    Fut: Future<Output = LsmResult<BlockSlice<C::Block>>>,
  {
    let Some(meta) = self.meta[slot_i] else {
      return false;
    };
    let Some(fut) = self.slots[slot_i].as_mut().as_pin_mut() else {
      return false;
    };
    if let Poll::Ready(val) = fut.poll(cx) {
      self.slots[slot_i].as_mut().set(None);
      self.meta[slot_i] = None;
      if let SstCursorState::Streaming(st) = &mut sst_streams[meta.stream_idx].state {
        st.in_flight_cnt = st.in_flight_cnt.saturating_sub(1);
        if let Some(off) = meta.block_idx.checked_sub(st.next_decode_idx)
          && off < st.ready_slots.len()
        {
          st.ready_slots[off] = Some(val);
        }
      }
      return true;
    }
    false
  }

  fn pop_ready_head<O: ObjStore, D, C: BlockCache>(
    sst_streams: &mut [SstStream<'_, O, D, C>],
    stream_idx: usize,
  ) -> Option<LsmResult<BlockSlice<C::Block>>> {
    let SstCursorState::Streaming(st) = &mut sst_streams[stream_idx].state else {
      return None;
    };
    let res = st.ready_slots[0].take()?;
    for i in 0..MAX_PREFETCH_BLOCKS - 1 {
      st.ready_slots[i] = st.ready_slots[i + 1].take();
    }
    st.next_decode_idx += 1;
    Some(res)
  }

  async fn next_block<O: ObjStore, D, C: BlockCache>(
    &mut self,
    sst_streams: &mut [SstStream<'_, O, D, C>],
    stream_idx: usize,
  ) -> LsmResult<BlockSlice<C::Block>>
  where
    F: FnMut(usize, BlockHandle, CacheHint) -> Fut,
    Fut: Future<Output = LsmResult<BlockSlice<C::Block>>>,
  {
    poll_fn(|cx| {
      let mut mark_new = [false; MAX_INFLIGHT_SLOTS];
      // Refill whenever polling frees at least one slot so we never return Pending with zero
      // registered wakers (e.g., when 8 lookahead slots finish before stream 8 starts).
      loop {
        mark_new.fill(false);
        self.fill_stream(sst_streams, stream_idx, &mut mark_new);
        let mut completed_any = false;
        let mut has_pending = false;
        for slot_i in 0..MAX_INFLIGHT_SLOTS {
          if self.meta[slot_i].is_some() {
            if self.poll_slot_once(sst_streams, slot_i, cx) {
              completed_any = true;
            } else {
              has_pending = true;
            }
          }
        }
        if let Some(head_res) = Self::pop_ready_head(sst_streams, stream_idx) {
          if head_res.is_ok() && sst_streams[stream_idx].opts.prefetch_blocks > 0 {
            let mut refill_new = [false; MAX_INFLIGHT_SLOTS];
            self.fill_stream(sst_streams, stream_idx, &mut refill_new);
            for (slot_i, &is_new) in refill_new.iter().enumerate() {
              if is_new {
                let _ = self.poll_slot_once(sst_streams, slot_i, cx);
              }
            }
          }
          return Poll::Ready(head_res);
        }
        if !completed_any {
          if !has_pending {
            return Poll::Ready(Err(LsmErr::Obj(Box::from(
              "prefetch window stalled with no pending SST block reads",
            ))));
          }
          return Poll::Pending;
        }
      }
    })
    .await
  }
}

pub(super) async fn pop_or_step_stream<O: ObjStore, D, C: BlockCache, Fut, F>(
  sst_streams: &mut [SstStream<'_, O, D, C>],
  stream_idx: usize,
  obj_keys: &[OnceCell<ObjKey>],
  window: &mut PrefetchWindow<'_, Fut, F>,
) -> LsmResult<StepResult>
where
  F: FnMut(usize, BlockHandle, CacheHint) -> Fut,
  Fut: Future<Output = LsmResult<BlockSlice<C::Block>>>,
{
  loop {
    let (domain, start, end, opts) = {
      let s = &sst_streams[stream_idx];
      (s.domain, s.start, s.end, s.opts)
    };
    match &mut sst_streams[stream_idx].state {
      SstCursorState::Exhausted => return Ok(StepResult::Exhausted),
      SstCursorState::Unopened => {
        sst_streams[stream_idx]
          .open_stream(&obj_keys[stream_idx])
          .await?;
        if matches!(sst_streams[stream_idx].state, SstCursorState::Exhausted) {
          return Ok(StepResult::Exhausted);
        }
      }
      SstCursorState::Streaming(st) => {
        if st.cur_pos < st.cur_entries.len() {
          let (key, val) = mem::take(&mut st.cur_entries[st.cur_pos]);
          st.cur_pos += 1;
          return Ok(StepResult::ReadyEntry { key, val });
        }
        if let Some((block, resume_key, batch_lim)) = st.cur_block.take() {
          let (entries, next_resume) =
            decode_filtered_block(domain, &block, (&resume_key, end), false, batch_lim)?;
          if let Some(next_key) = next_resume {
            st.cur_block = Some((block, next_key, batch_lim.saturating_mul(2)));
          }
          if !entries.is_empty() {
            st.cur_entries = entries;
            st.cur_pos = 0;
            return Ok(StepResult::Advanced);
          }
          continue;
        }
        if st.next_decode_idx >= st.blocks.len() {
          sst_streams[stream_idx].state = SstCursorState::Exhausted;
          return Ok(StepResult::Exhausted);
        }
        let t0 = try_now_ns().unwrap_or(0);
        let block_raw = if sst_streams[stream_idx].coalesce {
          let Some(obj_key) = obj_keys.get(stream_idx).and_then(OnceCell::get) else {
            return Err(LsmErr::Obj(Box::from("missing initialized SST obj_key")));
          };
          sst_streams[stream_idx]
            .next_coalesced_block(obj_key)
            .await?
        } else {
          window.next_block(sst_streams, stream_idx).await?
        };
        let block = decode_data_slice(&block_raw)?;
        let elapsed_ns = try_now_ns().unwrap_or(t0).saturating_sub(t0);
        record_tier_read(
          &sst_streams[stream_idx].engine.inner.tier_stats,
          sst_streams[stream_idx].meta.level,
          &block_raw,
          elapsed_ns,
        );
        let limit = opts.limit.max(1);
        let (entries, next_resume) =
          decode_filtered_block(domain, &block, (start, end), opts.reverse, limit)?;
        let resume = next_resume.map(|key| (block, key, limit.saturating_mul(2)));
        if let SstCursorState::Streaming(st) = &mut sst_streams[stream_idx].state {
          st.cur_block = resume;
          if !entries.is_empty() {
            st.cur_entries = entries;
            st.cur_pos = 0;
            return Ok(StepResult::Advanced);
          }
        }
      }
    }
  }
}

pub(super) fn decode_filtered_block(
  domain: FilterKeyDomain,
  block: &DataBlock,
  range: (&[u8], &[u8]),
  reverse: bool,
  limit: usize,
) -> LsmResult<(Vec<DecodedEntry>, Option<Vec<u8>>)> {
  let (start, end) = range;
  let mut cursor = if start.is_empty() {
    block.cursor()
  } else {
    block.seek_with_cmp(start, |a, b| domain.cmp_keys(a, b))
  };
  let cap = if reverse { usize::MAX } else { limit.max(1) };
  let mut out = if cap < usize::MAX {
    Vec::with_capacity(cap.min(64))
  } else {
    Vec::new()
  };
  while cursor.valid() {
    let (key, kind, val) = cursor.entry()?;
    if !start.is_empty() && compare_domain_keys(domain, key, start) == Ordering::Less {
      if !cursor.advance() {
        break;
      }
      continue;
    }
    if !end.is_empty() && compare_domain_keys(domain, key, end) != Ordering::Less {
      break;
    }
    if out.len() >= cap {
      return Ok((out, Some(key.to_vec())));
    }
    let val = match kind {
      EntryKind::Put => Some(val.to_vec()),
      EntryKind::Delete => None,
    };
    out.push((key.to_vec(), val));
    if !cursor.advance() {
      break;
    }
  }
  if reverse {
    out.reverse();
  }
  Ok((out, None))
}

pub(super) type LeafBlockBound = (BlockHandle, Vec<u8>, Vec<u8>);

pub(super) fn collect_leaf_entries(
  domain: FilterKeyDomain,
  index: &SstIndexRef<'_>,
  start: &[u8],
  end: &[u8],
  out: &mut Vec<LeafBlockBound>,
) -> LsmResult<()> {
  let mut cursor = if start.is_empty() {
    index.cursor()
  } else {
    index.seek_with_cmp(start, |a, b| domain.cmp_keys(a, b))
  };
  let mut prev_sep = out
    .last()
    .map(|(_, _, sep)| sep.clone())
    .unwrap_or_else(|| start.to_vec());
  let mut prev_ge_end = out.last().is_some_and(|(_, _, sep)| {
    !end.is_empty() && compare_domain_keys(domain, sep.as_slice(), end) != Ordering::Less
  });

  while cursor.valid() {
    if prev_ge_end {
      break;
    }
    let (sep_key, handle) = cursor.entry()?;
    let sep_vec = sep_key.to_vec();
    out.push((handle, prev_sep, sep_vec.clone()));
    prev_ge_end = !end.is_empty() && compare_domain_keys(domain, sep_key, end) != Ordering::Less;
    prev_sep = sep_vec;
    if !cursor.advance() {
      break;
    }
  }
  Ok(())
}

/// Loads the SST filter and root index blocks via tail-meta shortcut or coalesced metadata fetch.
pub(super) async fn fetch_sst_filter_index<O: ObjStore, D, C: BlockCache>(
  engine: &LsmEngine<O, D, C>,
  obj_key: &ObjKey,
  meta: &SstMeta,
) -> LsmResult<(BlockSlice<C::Block>, BlockSlice<C::Block>)> {
  let (footer, tail_meta) = engine.fetch_footer(obj_key, meta).await?;
  let mut filter_raw: Option<BlockSlice<C::Block>> = tail_meta.filter;
  let mut index_raw: Option<BlockSlice<C::Block>> = tail_meta.index;
  if filter_raw.is_none() || index_raw.is_none() {
    let mut meta_reqs: Vec<(usize, BlockHandle, BlockKind)> = Vec::with_capacity(2);
    if filter_raw.is_none() {
      meta_reqs.push((
        0_usize,
        BlockHandle {
          off: footer.filter_off,
          len: footer.filter_len,
        },
        BlockKind::Filter,
      ));
    }
    if index_raw.is_none() {
      meta_reqs.push((
        1_usize,
        BlockHandle {
          off: footer.index_off,
          len: footer.index_len,
        },
        BlockKind::Index,
      ));
    }
    let mut meta_blocks = fetch_coalesced_meta(engine, obj_key, meta.sst_id, &meta_reqs).await?;
    if filter_raw.is_none() {
      filter_raw = meta_blocks.remove(&0);
    }
    if index_raw.is_none() {
      index_raw = meta_blocks.remove(&1);
    }
  }
  let filter_raw =
    filter_raw.ok_or_else(|| LsmErr::Obj(Box::from("missing coalesced SST filter block")))?;
  let index_raw =
    index_raw.ok_or_else(|| LsmErr::Obj(Box::from("missing coalesced SST index block")))?;
  Ok((filter_raw, index_raw))
}

pub(crate) fn sst_overlaps(
  domain: FilterKeyDomain,
  meta: &SstMeta,
  start: &[u8],
  end: &[u8],
) -> bool {
  compare_domain_keys(domain, meta.max_key.as_slice(), start) != Ordering::Less
    && (end.is_empty()
      || compare_domain_keys(domain, meta.min_key.as_slice(), end) == Ordering::Less)
}
