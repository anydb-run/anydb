//! Per-SST streaming block reader and bounded lookahead prefetcher for LSM scans.

use core::{
  array,
  cell::OnceCell,
  cmp::Ordering,
  future::{Future, poll_fn},
  ops::Deref,
  pin::Pin,
  task::{Context, Poll},
};
use std::collections::BTreeMap;

use anydb_kv_format::{BlockHandle, EntryKind, FilterKeyDomain, SstIndexRef, SstMeta};
use anydb_spi_cache::{BlockCache, BlockKind, CacheHint};
use anydb_spi_obj::{ObjKey, ObjStore};
use hio_exec::try_now_ns;

use super::{
  DecodedEntry, MAX_PREFETCH_BLOCKS, ScanOpts, StepResult,
  coalesce::{
    COALESCE_LOOKAHEAD_BLOCKS, DataWindowReq, fetch_coalesced_data_window, fetch_coalesced_meta,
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

enum SstCursorState<C: BlockCache> {
  Unopened,
  Streaming {
    blocks: Vec<(BlockHandle, Vec<u8>)>,
    next_decode_idx: usize,
    next_prefetch_idx: usize,
    ready_slots: ReadySlots<C>,
    in_flight_cnt: usize,
    coalesced_buf: BTreeMap<usize, BlockSlice<C::Block>>,
    cur_entries: Vec<DecodedEntry>,
    cur_pos: usize,
  },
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
    let SstCursorState::Streaming {
      blocks,
      next_decode_idx,
      cur_entries,
      cur_pos,
      ..
    } = &self.state
    else {
      return None;
    };
    if let Some((key, _)) = cur_entries.get(*cur_pos) {
      return Some(key.clone());
    }
    blocks
      .get(*next_decode_idx)
      .map(|(_, bound_key)| bound_key.clone())
  }

  async fn open_stream(&mut self, obj_key_cell: &OnceCell<ObjKey>) -> LsmResult<()> {
    let parsed_key = sst_obj_key(self.engine.shard_id(), self.meta)?;
    let obj_key = obj_key_cell.get_or_init(|| parsed_key);
    let (footer, tail_meta) = self.engine.fetch_footer(obj_key, self.meta).await?;
    let mut filter_raw: Option<BlockSlice<C::Block>> =
      tail_meta.filter.map(BlockSlice::BypassPayload);
    let mut index_raw: Option<BlockSlice<C::Block>> =
      tail_meta.index.map(BlockSlice::BypassPayload);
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
      let mut meta_blocks =
        fetch_coalesced_meta(self.engine, obj_key, self.meta.sst_id, &meta_reqs).await?;
      if filter_raw.is_none() {
        filter_raw = meta_blocks.remove(&0);
      }
      if index_raw.is_none() {
        index_raw = meta_blocks.remove(&1);
      }
    }
    let filter_raw =
      filter_raw.ok_or_else(|| LsmErr::Obj(Box::from("missing coalesced SST filter block")))?;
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

    let index_raw =
      index_raw.ok_or_else(|| LsmErr::Obj(Box::from("missing coalesced SST index block")))?;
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

    self.state = SstCursorState::Streaming {
      blocks,
      next_decode_idx: 0,
      next_prefetch_idx: 0,
      ready_slots: array::from_fn(|_| None),
      in_flight_cnt: 0,
      coalesced_buf: BTreeMap::new(),
      cur_entries: Vec::new(),
      cur_pos: 0,
    };
    Ok(())
  }

  async fn next_coalesced_block(&mut self, obj_key: &ObjKey) -> LsmResult<BlockSlice<C::Block>> {
    let SstCursorState::Streaming {
      blocks,
      next_decode_idx,
      coalesced_buf,
      ..
    } = &mut self.state
    else {
      return Err(LsmErr::Obj(Box::from("invalid SST stream state")));
    };
    let cur_idx = *next_decode_idx;
    if let Some(blk) = coalesced_buf.remove(&cur_idx) {
      *next_decode_idx += 1;
      return Ok(blk);
    }
    let lookahead = self.opts.limit.clamp(1, COALESCE_LOOKAHEAD_BLOCKS);
    let mut fetched = fetch_coalesced_data_window(
      self.engine,
      obj_key,
      self.meta.sst_id,
      blocks,
      DataWindowReq {
        head_idx: cur_idx,
        lookahead,
        hint: self.opts.data_cache_hint,
      },
    )
    .await?;
    let head = fetched
      .remove(&cur_idx)
      .ok_or_else(|| LsmErr::Obj(Box::from("missing head SST coalesced block")))?;
    coalesced_buf.extend(fetched);
    *next_decode_idx += 1;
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
      if let SstCursorState::Streaming {
        next_decode_idx,
        next_prefetch_idx,
        ..
      } = &sst_streams[meta.stream_idx].state
        && *next_prefetch_idx > *next_decode_idx + 1
        && meta.block_idx + 1 == *next_prefetch_idx
      {
        let dist = meta.block_idx - *next_decode_idx;
        if best.is_none_or(|(_, _, best_dist)| dist > best_dist) {
          best = Some((slot_i, meta.stream_idx, dist));
        }
      }
    }
    let (slot_i, victim_stream, _) = best?;
    self.slots[slot_i].as_mut().set(None);
    self.meta[slot_i] = None;
    if let SstCursorState::Streaming {
      next_prefetch_idx,
      in_flight_cnt,
      ..
    } = &mut sst_streams[victim_stream].state
    {
      *next_prefetch_idx = next_prefetch_idx.saturating_sub(1);
      *in_flight_cnt = in_flight_cnt.saturating_sub(1);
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
        let SstCursorState::Streaming {
          blocks,
          next_decode_idx,
          next_prefetch_idx,
          ..
        } = &sst_streams[stream_idx].state
        else {
          break;
        };
        let target_end = next_decode_idx.saturating_add(window_cap).min(blocks.len());
        if *next_prefetch_idx >= target_end {
          break;
        }
        (
          blocks[*next_prefetch_idx].0,
          *next_prefetch_idx,
          *next_prefetch_idx == *next_decode_idx,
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
      if let SstCursorState::Streaming {
        next_prefetch_idx,
        in_flight_cnt,
        ..
      } = &mut sst_streams[stream_idx].state
      {
        *next_prefetch_idx += 1;
        *in_flight_cnt += 1;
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
      if let SstCursorState::Streaming {
        next_decode_idx,
        ready_slots,
        in_flight_cnt,
        ..
      } = &mut sst_streams[meta.stream_idx].state
      {
        *in_flight_cnt = in_flight_cnt.saturating_sub(1);
        if let Some(off) = meta.block_idx.checked_sub(*next_decode_idx)
          && off < ready_slots.len()
        {
          ready_slots[off] = Some(val);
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
    let SstCursorState::Streaming {
      next_decode_idx,
      ready_slots,
      ..
    } = &mut sst_streams[stream_idx].state
    else {
      return None;
    };
    let res = ready_slots[0].take()?;
    for i in 0..MAX_PREFETCH_BLOCKS - 1 {
      ready_slots[i] = ready_slots[i + 1].take();
    }
    *next_decode_idx += 1;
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
      SstCursorState::Streaming {
        blocks,
        next_decode_idx,
        cur_entries,
        cur_pos,
        ..
      } => {
        if *cur_pos < cur_entries.len() {
          let (key, val) = cur_entries[*cur_pos].clone();
          *cur_pos += 1;
          return Ok(StepResult::ReadyEntry { key, val });
        }
        if *next_decode_idx >= blocks.len() {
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
        let entries = {
          let stream = &sst_streams[stream_idx];
          let entries = decode_filtered_block(
            stream.domain,
            &block_raw,
            stream.start,
            stream.end,
            stream.opts.reverse,
          )?;
          let elapsed_ns = try_now_ns().unwrap_or(t0).saturating_sub(t0);
          record_tier_read(
            &stream.engine.inner.tier_stats,
            stream.meta.level,
            &block_raw,
            elapsed_ns,
          );
          entries
        };
        if !entries.is_empty() {
          if let SstCursorState::Streaming {
            cur_entries,
            cur_pos,
            ..
          } = &mut sst_streams[stream_idx].state
          {
            *cur_entries = entries;
            *cur_pos = 0;
          }
          return Ok(StepResult::Advanced);
        }
      }
    }
  }
}

fn decode_filtered_block<B: Deref<Target = [u8]>>(
  domain: FilterKeyDomain,
  block_raw: &BlockSlice<B>,
  start: &[u8],
  end: &[u8],
  reverse: bool,
) -> LsmResult<Vec<DecodedEntry>> {
  let block = decode_data_slice(block_raw)?;
  let mut cursor = if start.is_empty() {
    block.cursor()
  } else {
    block.seek_with_cmp(start, |a, b| domain.cmp_keys(a, b))
  };
  let mut out = Vec::new();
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
  Ok(out)
}

type LeafBlockBound = (BlockHandle, Vec<u8>, Vec<u8>);

fn collect_leaf_entries(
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
