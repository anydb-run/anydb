//! Streaming bidirectional k-way heap scan over bounded MemTable cursors and SST block prefetchers.

use core::{
  cmp::Ordering,
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
};
use std::{
  collections::{BinaryHeap, VecDeque},
  rc::Rc,
};

use anydb_kv_format::{BlockHandle, DataBlock, EntryKind, SstIndexRef, SstMeta};
use anydb_spi_cache::{BlockCache, BlockKind, CacheHint};
use anydb_spi_obj::{ObjKey, ObjStore};
use ihash::hash64;
use ordkey::prefix_end;

use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::sst_obj_key,
  memtable::MemRangeIter,
  read::{BlockReq, BlockSlice, decode_filter_slice, decode_index_slice},
  replay::MemTable,
};

type DecodedEntry = (Vec<u8>, Option<Vec<u8>>);

const DEFAULT_PREFETCH_BLOCKS: usize = 2;
const MAX_PREFETCH_BLOCKS: usize = 4;

/// Streaming scan controls for bounded prefetch and cache admission hints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanOpts {
  /// Scans descending when `true`, ascending when `false`.
  pub reverse: bool,
  /// Maximum number of live key-value pairs returned.
  pub limit: usize,
  /// Number of lookahead data blocks prefetched per opened SST (`0..=4`; `0` disables prefetch).
  pub prefetch_blocks: usize,
  /// Cache admission hint passed through for SST data blocks (`LowBypass` skips cache admission).
  pub data_cache_hint: CacheHint,
}

impl Default for ScanOpts {
  fn default() -> Self {
    Self {
      reverse: false,
      limit: usize::MAX,
      prefetch_blocks: DEFAULT_PREFETCH_BLOCKS,
      data_cache_hint: CacheHint::Normal,
    }
  }
}

impl<O: ObjStore, D, C: BlockCache> LsmEngine<O, D, C> {
  /// Bounded forward or reverse scan across `[start, end)` (empty `end` means unbounded).
  pub async fn scan(
    &self,
    start: &[u8],
    end: &[u8],
    reverse: bool,
    limit: usize,
  ) -> LsmResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self
      .scan_inner(
        start,
        end,
        None,
        None,
        ScanOpts {
          reverse,
          limit,
          prefetch_blocks: DEFAULT_PREFETCH_BLOCKS,
          data_cache_hint: CacheHint::Normal,
        },
      )
      .await
  }

  /// Bounded forward or reverse scan using explicit prefetch window and cache admission hint.
  pub async fn scan_with_opts(
    &self,
    start: &[u8],
    end: &[u8],
    opts: ScanOpts,
  ) -> LsmResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.scan_inner(start, end, None, None, opts).await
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
    let opts = ScanOpts {
      reverse,
      limit,
      prefetch_blocks: DEFAULT_PREFETCH_BLOCKS,
      data_cache_hint: CacheHint::Normal,
    };
    match prefix_end(prefix) {
      Some(end) => self.scan_inner(prefix, &end, prefix_hint, None, opts).await,
      None => self.scan_inner(prefix, &[], prefix_hint, None, opts).await,
    }
  }

  /// Point-filtered forward lookup returning the first live `(key, val)` in `[seek_start, range_end)`.
  ///
  /// Uses SST point filters hashed on `prefix` (`key_split` domain) plus binary-searched index
  /// lookups so negative SSTs are pruned in O(log C) without index/data block reads.
  pub async fn get_latest_by_prefix(
    &self,
    prefix: &[u8],
    seek_start: &[u8],
    range_end: &[u8],
  ) -> LsmResult<Option<(Vec<u8>, Vec<u8>)>> {
    let opts = ScanOpts {
      reverse: false,
      limit: 1,
      prefetch_blocks: 0,
      data_cache_hint: CacheHint::Normal,
    };
    let point_prefix = (!prefix.is_empty()).then(|| (prefix, hash64(prefix)));
    let rows = self
      .scan_inner(seek_start, range_end, None, point_prefix, opts)
      .await?;
    Ok(rows.into_iter().next())
  }

  async fn scan_inner(
    &self,
    start: &[u8],
    end: &[u8],
    prefix_hint: Option<&[u8]>,
    point_prefix: Option<(&[u8], u64)>,
    opts: ScanOpts,
  ) -> LsmResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if !end.is_empty() && start > end {
      return Err(LsmErr::InvalidRange);
    }
    if opts.limit == 0 || (!end.is_empty() && start == end) {
      return Ok(Vec::new());
    }

    let (mem_entries, mem_cutoff, manifest) = {
      let st = self.inner.state.borrow();
      let mut tables: Vec<&MemTable> = Vec::with_capacity(1 + st.imm_li.len());
      tables.push(&st.active);
      for imm in st.imm_li.iter().rev() {
        tables.push(&imm.table);
      }
      let (entries, cutoff) =
        collect_mem_stream_prefix(&tables, start, end, opts.reverse, opts.limit);
      (entries, cutoff, Rc::clone(&st.manifest))
    };

    let (eff_start, eff_end, skip_eq_cutoff) = match (&mem_cutoff, opts.reverse) {
      (Some(cut), false) => {
        let next_end = if end.is_empty() {
          cut.as_slice()
        } else {
          end.min(cut.as_slice())
        };
        (start, next_end, true)
      }
      (Some(cut), true) => (start.max(cut.as_slice()), end, true),
      (None, _) => (start, end, false),
    };

    let sst_disabled = skip_eq_cutoff
      && !eff_end.is_empty()
      && ((opts.reverse && eff_start >= eff_end) || (!opts.reverse && eff_start >= eff_end));

    let mut sst_streams: Vec<SstStream<'_, O, D, C>> = Vec::new();
    let mut heap: BinaryHeap<StreamHeapItem> = BinaryHeap::new();

    let mut mem_pos = 0_usize;
    if let Some((first_k, _)) = mem_entries.first() {
      heap.push(StreamHeapItem {
        key: first_k.clone(),
        rank: 0,
        src_idx: 0,
        reverse: opts.reverse,
      });
    }

    if !sst_disabled {
      for (rev_idx, meta) in manifest.sst_li.iter().rev().enumerate() {
        if !sst_overlaps(meta, eff_start, eff_end) {
          continue;
        }
        if skip_eq_cutoff
          && opts.reverse
          && let Some(cut) = mem_cutoff.as_deref()
          && meta.max_key.as_slice() <= cut
        {
          continue;
        }
        let init_key = if opts.reverse {
          if eff_end.is_empty() {
            meta.max_key.clone()
          } else {
            meta.max_key.as_slice().min(eff_end).to_vec()
          }
        } else {
          meta.min_key.as_slice().max(eff_start).to_vec()
        };
        let rank = rev_idx + 1;
        let stream_idx = sst_streams.len();
        sst_streams.push(SstStream::new(
          self,
          meta,
          StreamQuery {
            start: eff_start,
            end: eff_end,
            prefix_hint,
            point_prefix,
            opts,
          },
        ));
        heap.push(StreamHeapItem {
          key: init_key,
          rank,
          src_idx: stream_idx + 1,
          reverse: opts.reverse,
        });
      }
    }

    let mut out = Vec::with_capacity(opts.limit.min(256));
    let mut last_emitted: Option<Vec<u8>> = None;

    while let Some(top) = heap.pop() {
      if top.src_idx == 0 {
        let key = top.key;
        let val_opt = &mem_entries[mem_pos].1;
        mem_pos += 1;
        if let Some((next_k, _)) = mem_entries.get(mem_pos) {
          heap.push(StreamHeapItem {
            key: next_k.clone(),
            rank: 0,
            src_idx: 0,
            reverse: opts.reverse,
          });
        }
        if last_emitted.as_deref() == Some(key.as_slice()) {
          continue;
        }
        last_emitted = Some(key.clone());
        if let Some(val) = val_opt {
          out.push((key, val.clone()));
          if out.len() >= opts.limit {
            break;
          }
        }
        continue;
      }

      let stream = &mut sst_streams[top.src_idx - 1];
      match stream.pop_or_step().await? {
        StepResult::ReadyEntry { key, val } => {
          if let Some(next_item) = stream.peek_next_heap_item(top.rank, top.src_idx) {
            heap.push(next_item);
          }
          if last_emitted.as_deref() == Some(key.as_slice()) {
            continue;
          }
          last_emitted = Some(key.clone());
          if let Some(v) = val {
            out.push((key, v));
            if out.len() >= opts.limit {
              break;
            }
          }
        }
        StepResult::Advanced => {
          if let Some(next_item) = stream.peek_next_heap_item(top.rank, top.src_idx) {
            heap.push(next_item);
          }
        }
        StepResult::Exhausted => {}
      }
    }

    Ok(out)
  }
}

type MemStreamEntries = (Vec<(Vec<u8>, Option<Vec<u8>>)>, Option<Vec<u8>>);

#[derive(Eq, PartialEq)]
struct MemHeapItem<'a> {
  key: &'a [u8],
  rank: usize,
  val: Option<&'a [u8]>,
  iter_idx: usize,
  reverse: bool,
}

impl Ord for MemHeapItem<'_> {
  fn cmp(&self, other: &Self) -> Ordering {
    let key_ord = if self.reverse {
      self.key.cmp(other.key)
    } else {
      other.key.cmp(self.key)
    };
    key_ord.then_with(|| other.rank.cmp(&self.rank))
  }
}

impl PartialOrd for MemHeapItem<'_> {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

fn collect_mem_stream_prefix(
  tables: &[&MemTable],
  start: &[u8],
  end: &[u8],
  reverse: bool,
  limit: usize,
) -> MemStreamEntries {
  let mut iters: Vec<MemRangeIter<'_>> = Vec::with_capacity(tables.len());
  let mut heap: BinaryHeap<MemHeapItem<'_>> = BinaryHeap::new();

  for (rank, table) in tables.iter().enumerate() {
    let mut it = table.range_iter(start, end, reverse);
    let iter_idx = iters.len();
    if let Some((k, v)) = it.next() {
      heap.push(MemHeapItem {
        key: k,
        rank,
        val: v,
        iter_idx,
        reverse,
      });
    }
    iters.push(it);
  }

  let mut out = Vec::new();
  let mut last_key: Option<&[u8]> = None;
  let mut live_cnt = 0_usize;
  let mut cutoff = None;

  while let Some(top) = heap.pop() {
    if let Some((nk, nv)) = iters[top.iter_idx].next() {
      heap.push(MemHeapItem {
        key: nk,
        rank: top.rank,
        val: nv,
        iter_idx: top.iter_idx,
        reverse,
      });
    }
    if last_key == Some(top.key) {
      continue;
    }
    last_key = Some(top.key);
    if let Some(val) = top.val {
      live_cnt += 1;
      out.push((top.key.to_vec(), Some(val.to_vec())));
      if live_cnt >= limit {
        cutoff = Some(top.key.to_vec());
        break;
      }
    } else {
      out.push((top.key.to_vec(), None));
    }
  }

  (out, cutoff)
}

#[derive(Eq, PartialEq)]
struct StreamHeapItem {
  key: Vec<u8>,
  rank: usize,
  src_idx: usize,
  reverse: bool,
}

impl Ord for StreamHeapItem {
  fn cmp(&self, other: &Self) -> Ordering {
    let key_ord = if self.reverse {
      self.key.cmp(&other.key)
    } else {
      other.key.cmp(&self.key)
    };
    key_ord.then_with(|| other.rank.cmp(&self.rank))
  }
}

impl PartialOrd for StreamHeapItem {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

enum StepResult {
  ReadyEntry { key: Vec<u8>, val: Option<Vec<u8>> },
  Advanced,
  Exhausted,
}

struct PrefetchJob<F: Future> {
  fut: F,
  done: Option<F::Output>,
}

type BlockFut<'a, C> =
  Pin<Box<dyn Future<Output = LsmResult<BlockSlice<<C as BlockCache>::Block>>> + 'a>>;

enum SstCursorState<'a, C: BlockCache> {
  Unopened,
  Streaming {
    obj_key: ObjKey,
    blocks: Vec<(BlockHandle, Vec<u8>)>,
    next_prefetch_idx: usize,
    queue: VecDeque<PrefetchJob<BlockFut<'a, C>>>,
    cur_entries: Vec<DecodedEntry>,
    cur_pos: usize,
  },
  Exhausted,
}

#[derive(Clone, Copy)]
struct StreamQuery<'a> {
  start: &'a [u8],
  end: &'a [u8],
  prefix_hint: Option<&'a [u8]>,
  point_prefix: Option<(&'a [u8], u64)>,
  opts: ScanOpts,
}

struct SstStream<'a, O: ObjStore, D, C: BlockCache> {
  engine: &'a LsmEngine<O, D, C>,
  meta: &'a SstMeta,
  start: &'a [u8],
  end: &'a [u8],
  prefix_hint: Option<&'a [u8]>,
  point_prefix: Option<(&'a [u8], u64)>,
  opts: ScanOpts,
  state: SstCursorState<'a, C>,
}

impl<'a, O: ObjStore, D, C: BlockCache> SstStream<'a, O, D, C> {
  fn new(engine: &'a LsmEngine<O, D, C>, meta: &'a SstMeta, query: StreamQuery<'a>) -> Self {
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

  fn peek_next_heap_item(&self, rank: usize, src_idx: usize) -> Option<StreamHeapItem> {
    let SstCursorState::Streaming {
      blocks,
      next_prefetch_idx,
      queue,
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
    let next_block_idx = next_prefetch_idx.saturating_sub(queue.len());
    blocks
      .get(next_block_idx)
      .map(|(_, bound_key)| StreamHeapItem {
        key: bound_key.clone(),
        rank,
        src_idx,
        reverse: self.opts.reverse,
      })
  }

  async fn pop_or_step(&mut self) -> LsmResult<StepResult> {
    match &mut self.state {
      SstCursorState::Exhausted => Ok(StepResult::Exhausted),
      SstCursorState::Unopened => {
        self.open_stream().await?;
        if matches!(self.state, SstCursorState::Exhausted) {
          Ok(StepResult::Exhausted)
        } else {
          Ok(StepResult::Advanced)
        }
      }
      SstCursorState::Streaming {
        obj_key,
        blocks,
        next_prefetch_idx,
        queue,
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
          let target_queue = prefetch_cap.max(1);
          while queue.is_empty()
            || (*next_prefetch_idx < blocks.len() && queue.len() < target_queue)
          {
            if *next_prefetch_idx >= blocks.len() {
              break;
            }
            let (handle, _) = &blocks[*next_prefetch_idx];
            *next_prefetch_idx += 1;
            let off = handle.off;
            let len = handle.len;
            let ok = obj_key.clone();
            let fut: BlockFut<'a, C> = Box::pin(async move {
              engine
                .fetch_block_with_hint(
                  &ok,
                  BlockReq {
                    sst_id,
                    off,
                    len,
                    kind: BlockKind::Data,
                  },
                  hint,
                )
                .await
            });
            queue.push_back(PrefetchJob { fut, done: None });
            if prefetch_cap == 0 {
              break;
            }
          }

          let Some(block_res) = poll_next_prefetch(queue).await else {
            self.state = SstCursorState::Exhausted;
            return Ok(StepResult::Exhausted);
          };
          let block_raw = block_res?;
          let entries = decode_filtered_block(&block_raw, self.start, self.end, self.opts.reverse)?;
          if !entries.is_empty() {
            *cur_entries = entries;
            *cur_pos = 0;
            return Ok(StepResult::Advanced);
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
      for (part_handle, _, _) in part_handles {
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
      queue: VecDeque::new(),
      cur_entries: Vec::new(),
      cur_pos: 0,
    };
    let _ = Box::pin(self.pop_or_step()).await?;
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

async fn poll_next_prefetch<F: Future + Unpin>(
  queue: &mut VecDeque<PrefetchJob<F>>,
) -> Option<F::Output> {
  if queue.is_empty() {
    return None;
  }
  poll_fn(|cx| {
    for job in queue.iter_mut() {
      if job.done.is_none()
        && let Poll::Ready(out) = Pin::new(&mut job.fut).poll(cx)
      {
        job.done = Some(out);
      }
    }
    if queue.front().is_some_and(|j| j.done.is_some())
      && let Some(job) = queue.pop_front()
    {
      return Poll::Ready(job.done);
    }
    Poll::Pending
  })
  .await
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

fn sst_overlaps(meta: &SstMeta, start: &[u8], end: &[u8]) -> bool {
  meta.max_key.as_slice() >= start && (end.is_empty() || meta.min_key.as_slice() < end)
}
