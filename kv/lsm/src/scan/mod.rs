//! Streaming bidirectional k-way heap scan over bounded MemTable cursors and SST block prefetchers.

mod sst;

use core::{cell::OnceCell, cmp::Ordering, future::Future, pin::pin};
use std::{collections::BinaryHeap, rc::Rc};

use anydb_kv_format::{BlockHandle, FilterKeyDomain};
use anydb_spi_cache::{BlockCache, BlockKind, CacheHint};
use anydb_spi_obj::{ObjKey, ObjStore};
use ihash::hash64;
use ordkey::prefix_end;
pub(crate) use sst::sst_overlaps;
use sst::{PrefetchWindow, SstStream, StreamQuery, pop_or_step_stream};

use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  memtable::MemRangeIter,
  read::{BlockReq, BlockSlice},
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
    let domain = self.inner.cfg.filter_key_domain;
    let point_prefix = (!prefix.is_empty()
      && domain == FilterKeyDomain::UserKeyPrefix
      && (seek_start.is_empty() || domain.split_key(seek_start) == prefix))
      .then(|| (prefix, hash64(prefix)));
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

    let (mem_entries, mem_cutoff, level_view) = {
      let st = self.inner.state.borrow();
      let mut tables: Vec<&MemTable> = Vec::with_capacity(1 + st.imm_li.len());
      tables.push(&st.active);
      for imm in st.imm_li.iter().rev() {
        tables.push(&imm.table);
      }
      let (entries, cutoff) =
        collect_mem_stream_prefix(&tables, start, end, opts.reverse, opts.limit);
      (entries, cutoff, Rc::clone(&st.level_view))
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

    let sst_disabled = skip_eq_cutoff && !eff_end.is_empty() && eff_start >= eff_end;

    let mut sst_streams: Vec<SstStream<'_, O, D, C>> = Vec::new();
    let mut heap: BinaryHeap<StreamHeapItem> = BinaryHeap::new();
    let mut candidates = Vec::new();

    if let Some((first_k, _)) = mem_entries.first() {
      heap.push(StreamHeapItem {
        key: first_k.clone(),
        rank: 0,
        src_idx: 0,
        reverse: opts.reverse,
      });
    }

    if !sst_disabled {
      let cut_opt = if skip_eq_cutoff && opts.reverse {
        mem_cutoff.as_deref()
      } else {
        None
      };
      level_view.collect_scan_candidates(eff_start, eff_end, cut_opt, &mut candidates);
      for (rank_idx, &meta) in candidates.iter().enumerate() {
        let init_key = if opts.reverse {
          if eff_end.is_empty() {
            meta.max_key.clone()
          } else {
            meta.max_key.as_slice().min(eff_end).to_vec()
          }
        } else {
          meta.min_key.as_slice().max(eff_start).to_vec()
        };
        let rank = rank_idx + 1;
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

    let obj_keys: Vec<OnceCell<ObjKey>> = (0..candidates.len()).map(|_| OnceCell::new()).collect();
    let make_fetch = |stream_idx: usize, handle: BlockHandle, hint: CacheHint| {
      let obj_key = obj_keys[stream_idx]
        .get()
        .expect("opened SST stream must initialize obj_key");
      let sst_id = candidates[stream_idx].sst_id;
      self.fetch_block_with_hint(
        obj_key,
        BlockReq {
          sst_id,
          off: handle.off,
          len: handle.len,
          kind: BlockKind::Data,
        },
        hint,
      )
    };
    let mut merge = ScanMergeState {
      obj_keys: &obj_keys,
      sst_streams: &mut sst_streams,
      mem_entries: &mem_entries,
      mem_pos: 0,
      heap: &mut heap,
      opts,
    };
    scan_drive_window(&mut merge, make_fetch).await
  }
}

struct ScanMergeState<'m, 'a, O: ObjStore, D, C: BlockCache> {
  obj_keys: &'m [OnceCell<ObjKey>],
  sst_streams: &'m mut [SstStream<'a, O, D, C>],
  mem_entries: &'m [DecodedEntry],
  mem_pos: usize,
  heap: &'m mut BinaryHeap<StreamHeapItem>,
  opts: ScanOpts,
}

async fn scan_drive_window<O: ObjStore, D, C: BlockCache, Fut, F>(
  merge: &mut ScanMergeState<'_, '_, O, D, C>,
  make_fetch: F,
) -> LsmResult<Vec<(Vec<u8>, Vec<u8>)>>
where
  F: FnMut(usize, BlockHandle, CacheHint) -> Fut,
  Fut: Future<Output = LsmResult<BlockSlice<C::Block>>>,
{
  let mut slot0 = pin!(Option::<Fut>::None);
  let mut slot1 = pin!(Option::<Fut>::None);
  let mut slot2 = pin!(Option::<Fut>::None);
  let mut slot3 = pin!(Option::<Fut>::None);
  let mut slot4 = pin!(Option::<Fut>::None);
  let mut slot5 = pin!(Option::<Fut>::None);
  let mut slot6 = pin!(Option::<Fut>::None);
  let mut slot7 = pin!(Option::<Fut>::None);
  let mut window = PrefetchWindow::new(
    [
      slot0.as_mut(),
      slot1.as_mut(),
      slot2.as_mut(),
      slot3.as_mut(),
      slot4.as_mut(),
      slot5.as_mut(),
      slot6.as_mut(),
      slot7.as_mut(),
    ],
    make_fetch,
  );

  let mut out = Vec::with_capacity(merge.opts.limit.min(256));
  let mut last_emitted: Option<Vec<u8>> = None;

  while let Some(top) = merge.heap.pop() {
    if top.src_idx == 0 {
      let key = top.key;
      let val_opt = &merge.mem_entries[merge.mem_pos].1;
      merge.mem_pos += 1;
      if let Some((next_k, _)) = merge.mem_entries.get(merge.mem_pos) {
        merge.heap.push(StreamHeapItem {
          key: next_k.clone(),
          rank: 0,
          src_idx: 0,
          reverse: merge.opts.reverse,
        });
      }
      if last_emitted.as_deref() == Some(key.as_slice()) {
        continue;
      }
      last_emitted = Some(key.clone());
      if let Some(val) = val_opt {
        out.push((key, val.clone()));
        if out.len() >= merge.opts.limit {
          break;
        }
      }
      continue;
    }

    let stream_idx = top.src_idx - 1;
    match pop_or_step_stream(merge.sst_streams, stream_idx, merge.obj_keys, &mut window).await? {
      StepResult::ReadyEntry { key, val } => {
        if let Some(next_item) =
          merge.sst_streams[stream_idx].peek_next_heap_item(top.rank, top.src_idx)
        {
          merge.heap.push(next_item);
        }
        if last_emitted.as_deref() == Some(key.as_slice()) {
          continue;
        }
        last_emitted = Some(key.clone());
        if let Some(v) = val {
          out.push((key, v));
          if out.len() >= merge.opts.limit {
            break;
          }
        }
      }
      StepResult::Advanced => {
        if let Some(next_item) =
          merge.sst_streams[stream_idx].peek_next_heap_item(top.rank, top.src_idx)
        {
          merge.heap.push(next_item);
        }
      }
      StepResult::Exhausted => {}
    }
  }

  Ok(out)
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
