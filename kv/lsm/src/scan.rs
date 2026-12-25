//! Streaming bidirectional k-way heap scan over bounded MemTable cursors and SST block prefetchers.

use core::{
  cmp::Ordering,
  future::{Future, poll_fn},
  ops::Bound,
  pin::Pin,
  task::Poll,
};
use std::{
  collections::{BinaryHeap, VecDeque},
  rc::Rc,
};

use anydb_kv_format::{BlockHandle, DataBlock, EntryKind, SstFilterRef, SstIndexRef, SstMeta};
use anydb_spi_cache::{BlockCache, BlockKind, CacheHint};
use anydb_spi_obj::{ObjKey, ObjStore};
use ordkey::prefix_end;

use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::parse_key,
  read::{BlockReq, BlockSlice},
  replay::MemTable,
};

type MemEntryIter<'a> = Box<dyn Iterator<Item = (&'a Vec<u8>, &'a Option<Vec<u8>>)> + 'a>;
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
    self.scan_inner(start, end, None, opts).await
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
      Some(end) => self.scan_inner(prefix, &end, prefix_hint, opts).await,
      None => self.scan_inner(prefix, &[], prefix_hint, opts).await,
    }
  }

  async fn scan_inner(
    &self,
    start: &[u8],
    end: &[u8],
    prefix_hint: Option<&[u8]>,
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
      let (entries, cutoff) = collect_mem_stream_prefix(&tables, start, end, opts.reverse, opts.limit);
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
        sst_streams.push(SstStream::new(self, meta, eff_start, eff_end, prefix_hint, opts));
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
  val: &'a Option<Vec<u8>>,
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
  let upper = if end.is_empty() {
    Bound::Unbounded
  } else {
    Bound::Excluded(end)
  };
  let mut iters: Vec<MemEntryIter<'_>> = Vec::with_capacity(tables.len());
  let mut heap: BinaryHeap<MemHeapItem<'_>> = BinaryHeap::new();

  for (rank, table) in tables.iter().enumerate() {
    let range = table.range::<[u8], _>((Bound::Included(start), upper));
    let mut it: MemEntryIter<'_> = if reverse {
      Box::new(range.rev())
    } else {
      Box::new(range)
    };
    let iter_idx = iters.len();
    if let Some((k, v)) = it.next() {
      heap.push(MemHeapItem {
        key: k.as_slice(),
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
        key: nk.as_slice(),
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
    if top.val.is_some() {
      live_cnt += 1;
      out.push((top.key.to_vec(), top.val.clone()));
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

struct SstStream<'a, O: ObjStore, D, C: BlockCache> {
  engine: &'a LsmEngine<O, D, C>,
  meta: &'a SstMeta,
  start: &'a [u8],
  end: &'a [u8],
  prefix_hint: Option<&'a [u8]>,
  opts: ScanOpts,
  state: SstCursorState<'a, C>,
}

impl<'a, O: ObjStore, D, C: BlockCache> SstStream<'a, O, D, C> {
  fn new(
    engine: &'a LsmEngine<O, D, C>,
    meta: &'a SstMeta,
    start: &'a [u8],
    end: &'a [u8],
    prefix_hint: Option<&'a [u8]>,
    opts: ScanOpts,
  ) -> Self {
    Self {
      engine,
      meta,
      start,
      end,
      prefix_hint,
      opts,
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
    blocks.get(next_block_idx).map(|(_, bound_key)| StreamHeapItem {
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
          while queue.is_empty() || (*next_prefetch_idx < blocks.len() && queue.len() < target_queue)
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
    let obj_key = parse_key(&self.meta.obj_key)?;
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
    let filter = SstFilterRef::decode(&filter_raw)?;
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
    let index = SstIndexRef::decode_checked(&index_raw)?;
    let (block_start, block_end) = find_block_bounds(&index, self.start, self.end);
    if block_start >= block_end {
      self.state = SstCursorState::Exhausted;
      return Ok(());
    }

    let mut blocks = Vec::with_capacity(block_end - block_start);
    if self.opts.reverse {
      for idx in (block_start..block_end).rev() {
        if let Some(e) = index.get(idx) {
          blocks.push((e.handle, e.last_key.to_vec()));
        }
      }
    } else {
      for idx in block_start..block_end {
        if let Some(e) = index.get(idx) {
          blocks.push((e.handle, e.first_key.to_vec()));
        }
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
  let items = block.entry_li()?;
  let mut out = Vec::with_capacity(items.len());
  for item in items {
    if item.key.as_slice() < start {
      continue;
    }
    if !end.is_empty() && item.key.as_slice() >= end {
      break;
    }
    let val = match item.kind {
      EntryKind::Put => Some(item.val),
      EntryKind::Delete => None,
    };
    out.push((item.key, val));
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

fn sst_overlaps(meta: &SstMeta, start: &[u8], end: &[u8]) -> bool {
  meta.max_key.as_slice() >= start && (end.is_empty() || meta.min_key.as_slice() < end)
}
