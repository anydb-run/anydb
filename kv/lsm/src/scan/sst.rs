//! Per-SST streaming block reader and bounded lookahead prefetcher for LSM scans.

use core::{
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
};
use std::collections::VecDeque;

use anydb_kv_format::{BlockHandle, DataBlock, EntryKind, FilterKeyDomain, SstIndexRef, SstMeta};
use anydb_spi_cache::{BlockCache, BlockKind, CacheHint};
use anydb_spi_obj::{ObjKey, ObjStore};

use super::{DecodedEntry, MAX_PREFETCH_BLOCKS, ScanOpts, StepResult, StreamHeapItem};
use crate::{
  engine::LsmEngine,
  error::LsmResult,
  keys::sst_obj_key,
  read::{BlockReq, BlockSlice, decode_filter_slice, decode_index_slice},
};

type PrefetchedBlockQueue<C> = VecDeque<LsmResult<BlockSlice<<C as BlockCache>::Block>>>;

enum SstCursorState<C: BlockCache> {
  Unopened,
  Streaming {
    obj_key: ObjKey,
    blocks: Vec<(BlockHandle, Vec<u8>)>,
    next_prefetch_idx: usize,
    prefetched: PrefetchedBlockQueue<C>,
    cur_entries: Vec<DecodedEntry>,
    cur_pos: usize,
  },
  Exhausted,
}

#[derive(Clone, Copy)]
pub(super) struct StreamQuery<'a> {
  pub(super) start: &'a [u8],
  pub(super) end: &'a [u8],
  pub(super) prefix_hint: Option<&'a [u8]>,
  pub(super) point_prefix: Option<(&'a [u8], u64)>,
  pub(super) opts: ScanOpts,
}

pub(super) struct SstStream<'a, O: ObjStore, D, C: BlockCache> {
  engine: &'a LsmEngine<O, D, C>,
  meta: &'a SstMeta,
  start: &'a [u8],
  end: &'a [u8],
  prefix_hint: Option<&'a [u8]>,
  point_prefix: Option<(&'a [u8], u64)>,
  opts: ScanOpts,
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
      start: query.start,
      end: query.end,
      prefix_hint: query.prefix_hint,
      point_prefix: query.point_prefix,
      opts: query.opts,
      state: SstCursorState::Unopened,
    }
  }

  pub(super) fn peek_next_heap_item(&self, rank: usize, src_idx: usize) -> Option<StreamHeapItem> {
    let SstCursorState::Streaming {
      blocks,
      next_prefetch_idx,
      prefetched,
      cur_entries,
      cur_pos,
      ..
    } = &self.state
    else {
      return None;
    };
    if let Some((key, _)) = cur_entries.get(*cur_pos) {
      return Some(StreamHeapItem {
        key: key.clone(),
        rank,
        src_idx,
        reverse: self.opts.reverse,
      });
    }
    let next_block_idx = next_prefetch_idx.saturating_sub(prefetched.len());
    blocks
      .get(next_block_idx)
      .map(|(_, bound_key)| StreamHeapItem {
        key: bound_key.clone(),
        rank,
        src_idx,
        reverse: self.opts.reverse,
      })
  }

  pub(super) async fn pop_or_step(&mut self) -> LsmResult<StepResult> {
    loop {
      match &mut self.state {
        SstCursorState::Exhausted => return Ok(StepResult::Exhausted),
        SstCursorState::Unopened => {
          self.open_stream().await?;
          if matches!(self.state, SstCursorState::Exhausted) {
            return Ok(StepResult::Exhausted);
          }
        }
        SstCursorState::Streaming {
          obj_key,
          blocks,
          next_prefetch_idx,
          prefetched,
          cur_entries,
          cur_pos,
        } => {
          if *cur_pos < cur_entries.len() {
            let (key, val) = cur_entries[*cur_pos].clone();
            *cur_pos += 1;
            return Ok(StepResult::ReadyEntry { key, val });
          }

          let engine = self.engine;
          let sst_id = self.meta.sst_id;
          let hint = self.opts.data_cache_hint;
          let prefetch_cap = self.opts.prefetch_blocks.min(MAX_PREFETCH_BLOCKS);

          loop {
            if prefetched.is_empty() && *next_prefetch_idx < blocks.len() {
              let batch_cnt = (blocks.len() - *next_prefetch_idx).min(prefetch_cap.max(1));
              let end_idx = *next_prefetch_idx + batch_cnt;
              fetch_block_batch(
                engine,
                obj_key,
                sst_id,
                &blocks[*next_prefetch_idx..end_idx],
                hint,
                prefetched,
              )
              .await;
              *next_prefetch_idx = end_idx;
            }

            let Some(block_res) = prefetched.pop_front() else {
              self.state = SstCursorState::Exhausted;
              return Ok(StepResult::Exhausted);
            };
            let block_raw = block_res?;
            let entries =
              decode_filtered_block(&block_raw, self.start, self.end, self.opts.reverse)?;
            if !entries.is_empty() {
              *cur_entries = entries;
              *cur_pos = 0;
              return Ok(StepResult::Advanced);
            }
          }
        }
      }
    }
  }

  async fn open_stream(&mut self) -> LsmResult<()> {
    let obj_key = sst_obj_key(self.engine.shard_id(), self.meta)?;
    let footer = self.engine.fetch_footer(&obj_key, self.meta).await?;
    let filter_raw = self
      .engine
      .fetch_block(
        &obj_key,
        self.meta.sst_id,
        footer.filter_off,
        footer.filter_len,
        BlockKind::Filter,
      )
      .await?;
    let filter = decode_filter_slice(&filter_raw)?;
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
    let lo = self.start.max(self.meta.min_key.as_slice());
    let hi = if self.end.is_empty() {
      self.meta.max_key.as_slice()
    } else {
      self.meta.max_key.as_slice().min(self.end)
    };
    if lo <= hi && !filter.may_have_range(lo, hi) {
      self.state = SstCursorState::Exhausted;
      return Ok(());
    }

    let index_raw = self
      .engine
      .fetch_block(
        &obj_key,
        self.meta.sst_id,
        footer.index_off,
        footer.index_len,
        BlockKind::Index,
      )
      .await?;
    let mut part_handles = Vec::new();
    let mut flat_blocks = Vec::new();
    let is_partitioned = {
      let index = decode_index_slice(&index_raw)?;
      if index.is_partitioned() {
        collect_leaf_entries(&index, self.start, self.end, &mut part_handles)?;
        true
      } else {
        collect_leaf_entries(&index, self.start, self.end, &mut flat_blocks)?;
        false
      }
    };

    let leaf_entries = if is_partitioned {
      let mut out = Vec::new();
      for (part_handle, ..) in part_handles {
        let part_raw = self
          .engine
          .fetch_block(
            &obj_key,
            self.meta.sst_id,
            part_handle.off,
            part_handle.len,
            BlockKind::Index,
          )
          .await?;
        let part_idx = decode_index_slice(&part_raw)?;
        collect_leaf_entries(&part_idx, self.start, self.end, &mut out)?;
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
          if self.start > self.meta.min_key.as_slice() {
            self.start.to_vec()
          } else {
            self.meta.min_key.clone()
          }
        } else {
          prev_sep
        };
        blocks.push((handle, bound_key));
      }
    }

    self.state = SstCursorState::Streaming {
      obj_key,
      blocks,
      next_prefetch_idx: 0,
      prefetched: VecDeque::new(),
      cur_entries: Vec::new(),
      cur_pos: 0,
    };
    Ok(())
  }
}

fn decode_filtered_block(
  block_raw: &[u8],
  start: &[u8],
  end: &[u8],
  reverse: bool,
) -> LsmResult<Vec<DecodedEntry>> {
  let block = DataBlock::decode(block_raw)?;
  let mut cursor = if start.is_empty() {
    block.cursor()
  } else {
    block.seek(start)
  };
  let mut out = Vec::new();
  while cursor.valid() {
    let (key, kind, val) = cursor.entry()?;
    if !end.is_empty() && key >= end {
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

async fn fetch_block_opt<O: ObjStore, D, C: BlockCache>(
  engine: &LsmEngine<O, D, C>,
  obj_key: &ObjKey,
  sst_id: u64,
  handle: Option<BlockHandle>,
  hint: CacheHint,
) -> Option<LsmResult<BlockSlice<C::Block>>> {
  let handle = handle?;
  Some(
    engine
      .fetch_block_with_hint(
        obj_key,
        BlockReq {
          sst_id,
          off: handle.off,
          len: handle.len,
          kind: BlockKind::Data,
        },
        hint,
      )
      .await,
  )
}

async fn fetch_block_batch<O: ObjStore, D, C: BlockCache>(
  engine: &LsmEngine<O, D, C>,
  obj_key: &ObjKey,
  sst_id: u64,
  handles: &[(BlockHandle, Vec<u8>)],
  hint: CacheHint,
  out: &mut PrefetchedBlockQueue<C>,
) {
  if handles.len() == 1 {
    if let Some(res) = fetch_block_opt(engine, obj_key, sst_id, Some(handles[0].0), hint).await {
      out.push_back(res);
    }
    return;
  }
  let mut f0 = pin!(fetch_block_opt(
    engine,
    obj_key,
    sst_id,
    handles.first().map(|(h, _)| *h),
    hint,
  ));
  let mut f1 = pin!(fetch_block_opt(
    engine,
    obj_key,
    sst_id,
    handles.get(1).map(|(h, _)| *h),
    hint,
  ));
  let mut f2 = pin!(fetch_block_opt(
    engine,
    obj_key,
    sst_id,
    handles.get(2).map(|(h, _)| *h),
    hint,
  ));
  let mut f3 = pin!(fetch_block_opt(
    engine,
    obj_key,
    sst_id,
    handles.get(3).map(|(h, _)| *h),
    hint,
  ));
  let mut res = [None, None, None, None];
  poll_fn(|cx| {
    let mut jobs = [f0.as_mut(), f1.as_mut(), f2.as_mut(), f3.as_mut()];
    let mut pending = false;
    for (idx, slot) in jobs.iter_mut().enumerate() {
      if res[idx].is_none() {
        match slot.as_mut().poll(cx) {
          Poll::Ready(val) => res[idx] = Some(val),
          Poll::Pending => pending = true,
        }
      }
    }
    if pending {
      Poll::Pending
    } else {
      Poll::Ready(())
    }
  })
  .await;
  for item in res.into_iter().flatten().flatten() {
    out.push_back(item);
  }
}

type LeafBlockBound = (BlockHandle, Vec<u8>, Vec<u8>);

fn collect_leaf_entries(
  index: &SstIndexRef<'_>,
  start: &[u8],
  end: &[u8],
  out: &mut Vec<LeafBlockBound>,
) -> LsmResult<()> {
  let mut cursor = if start.is_empty() {
    index.cursor()
  } else {
    index.seek(start)
  };
  let mut prev_sep = out
    .last()
    .map(|(_, _, sep)| sep.clone())
    .unwrap_or_else(|| start.to_vec());
  let mut prev_ge_end = out
    .last()
    .is_some_and(|(_, _, sep)| !end.is_empty() && sep.as_slice() >= end);

  while cursor.valid() {
    if prev_ge_end {
      break;
    }
    let (sep_key, handle) = cursor.entry()?;
    let sep_vec = sep_key.to_vec();
    out.push((handle, prev_sep, sep_vec.clone()));
    prev_ge_end = !end.is_empty() && sep_key >= end;
    prev_sep = sep_vec;
    if !cursor.advance() {
      break;
    }
  }
  Ok(())
}

pub(crate) fn sst_overlaps(meta: &SstMeta, start: &[u8], end: &[u8]) -> bool {
  meta.max_key.as_slice() >= start && (end.is_empty() || meta.min_key.as_slice() < end)
}
