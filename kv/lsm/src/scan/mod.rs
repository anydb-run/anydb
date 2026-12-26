//! Streaming bidirectional k-way heap scan over bounded MemTable cursors and SST block prefetchers.

mod coalesce;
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
const MEM_STREAM_PAGE_CAP: usize = 512;
/// Range-scan `limit` threshold above which SST data blocks bypass `S3Fifo` admission.
pub const LOW_BYPASS_SCAN_LIMIT: usize = 64;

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
    let data_cache_hint = if limit > LOW_BYPASS_SCAN_LIMIT {
      CacheHint::LowBypass
    } else {
      CacheHint::Normal
    };
    let (rows, _) = self
      .scan_inner(
        start,
        end,
        ScanPlanCfg {
          prefix_hint: None,
          point_prefix: None,
          opts: ScanOpts {
            reverse,
            limit,
            prefetch_blocks: DEFAULT_PREFETCH_BLOCKS,
            data_cache_hint,
          },
          coalesce: limit > 1,
        },
      )
      .await?;
    Ok(rows)
  }

  /// Bounded forward or reverse scan using explicit prefetch window and cache admission hint.
  pub async fn scan_with_opts(
    &self,
    start: &[u8],
    end: &[u8],
    opts: ScanOpts,
  ) -> LsmResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let (rows, _) = self
      .scan_inner(
        start,
        end,
        ScanPlanCfg {
          prefix_hint: None,
          point_prefix: None,
          opts,
          coalesce: false,
        },
      )
      .await?;
    Ok(rows)
  }

  /// Bounded forward or reverse scan with explicit options and coalesced uncached data-block reads.
  pub async fn scan_coalesced(
    &self,
    start: &[u8],
    end: &[u8],
    opts: ScanOpts,
  ) -> LsmResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let coalesce = opts.limit > 1 && opts.prefetch_blocks > 0;
    let (rows, _) = self
      .scan_inner(
        start,
        end,
        ScanPlanCfg {
          prefix_hint: None,
          point_prefix: None,
          opts,
          coalesce,
        },
      )
      .await?;
    Ok(rows)
  }

  /// Executes a scan and also returns the peak MemTable preload entry count (for tombstone-bound tests).
  pub async fn scan_with_preload_peak(
    &self,
    start: &[u8],
    end: &[u8],
    opts: ScanOpts,
  ) -> LsmResult<(Vec<(Vec<u8>, Vec<u8>)>, usize)> {
    self
      .scan_inner(
        start,
        end,
        ScanPlanCfg {
          prefix_hint: None,
          point_prefix: None,
          opts,
          coalesce: false,
        },
      )
      .await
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
    let data_cache_hint = if limit > LOW_BYPASS_SCAN_LIMIT {
      CacheHint::LowBypass
    } else {
      CacheHint::Normal
    };
    let opts = ScanOpts {
      reverse,
      limit,
      prefetch_blocks: DEFAULT_PREFETCH_BLOCKS,
      data_cache_hint,
    };
    let coalesce = limit > 1;
    let (rows, _) = match prefix_end(prefix) {
      Some(end) => {
        self
          .scan_inner(
            prefix,
            &end,
            ScanPlanCfg {
              prefix_hint,
              point_prefix: None,
              opts,
              coalesce,
            },
          )
          .await?
      }
      None => {
        self
          .scan_inner(
            prefix,
            &[],
            ScanPlanCfg {
              prefix_hint,
              point_prefix: None,
              opts,
              coalesce,
            },
          )
          .await?
      }
    };
    Ok(rows)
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
    let (rows, _) = self
      .scan_inner(
        seek_start,
        range_end,
        ScanPlanCfg {
          prefix_hint: None,
          point_prefix,
          opts,
          coalesce: false,
        },
      )
      .await?;
    Ok(rows.into_iter().next())
  }

  fn refill_mem_page(&self, entries: &mut Vec<DecodedEntry>, cursor: &mut MemCursorState) {
    entries.clear();
    let Some(resume) = cursor.next_cursor.take() else {
      cursor.exhausted = true;
      return;
    };
    let remaining_live = cursor.live_limit.saturating_sub(cursor.live_emitted);
    if remaining_live == 0 {
      cursor.exhausted = true;
      return;
    }
    let st = self.inner.state.borrow();
    let mut tables: Vec<&MemTable> = Vec::with_capacity(1 + st.imm_li.len());
    tables.push(&st.active);
    for imm in st.imm_li.iter().rev() {
      tables.push(&imm.table);
    }
    let (page_start, page_end) = if cursor.reverse {
      (cursor.start.as_slice(), resume.as_slice())
    } else {
      (resume.as_slice(), cursor.end.as_slice())
    };
    let page = collect_mem_stream_page(
      &tables,
      page_start,
      page_end,
      MemPageCfg {
        reverse: cursor.reverse,
        limit: remaining_live,
        entry_cap: MEM_STREAM_PAGE_CAP,
        keep_tombstones: cursor.keep_tombstones,
      },
    );
    *entries = page.entries;
    cursor.next_cursor = page.next_cursor;
    cursor.exhausted = cursor.next_cursor.is_none();
    cursor.peak_preload = cursor.peak_preload.max(entries.len());
  }

  async fn scan_inner(
    &self,
    start: &[u8],
    end: &[u8],
    cfg: ScanPlanCfg<'_>,
  ) -> LsmResult<(Vec<(Vec<u8>, Vec<u8>)>, usize)> {
    let ScanPlanCfg {
      prefix_hint,
      point_prefix,
      opts,
      coalesce,
    } = cfg;
    if !end.is_empty() && start > end {
      return Err(LsmErr::InvalidRange);
    }
    if opts.limit == 0 || (!end.is_empty() && start == end) {
      return Ok((Vec::new(), 0));
    }

    let level_view = Rc::clone(&self.inner.state.borrow().level_view);
    let mut candidates = Vec::new();
    level_view.collect_scan_candidates(start, end, None, &mut candidates);
    let keep_tombstones = !candidates.is_empty();
    let (mut mem_entries, mem_cutoff, mem_next_cursor) = {
      let st = self.inner.state.borrow();
      let mut tables: Vec<&MemTable> = Vec::with_capacity(1 + st.imm_li.len());
      tables.push(&st.active);
      for imm in st.imm_li.iter().rev() {
        tables.push(&imm.table);
      }
      let page = collect_mem_stream_page(
        &tables,
        start,
        end,
        MemPageCfg {
          reverse: opts.reverse,
          limit: opts.limit,
          entry_cap: MEM_STREAM_PAGE_CAP,
          keep_tombstones,
        },
      );
      (page.entries, page.cutoff, page.next_cursor)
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

    if let Some((first_k, _)) = mem_entries.first() {
      heap.push(StreamHeapItem {
        key: first_k.clone(),
        rank: 0,
        src_idx: 0,
        reverse: opts.reverse,
      });
    }

    if sst_disabled {
      candidates.clear();
    } else if !candidates.is_empty() {
      let cut_opt = if skip_eq_cutoff && opts.reverse {
        mem_cutoff.as_deref()
      } else {
        None
      };
      if mem_cutoff.is_some() {
        level_view.collect_scan_candidates(eff_start, eff_end, cut_opt, &mut candidates);
      }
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
            coalesce,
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
      let key_res = obj_keys
        .get(stream_idx)
        .and_then(OnceCell::get)
        .ok_or_else(|| LsmErr::Obj(Box::from("missing initialized SST obj_key")));
      let sst_id = candidates[stream_idx].sst_id;
      async move {
        let obj_key = key_res?;
        self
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
          .await
      }
    };
    let initial_peak = mem_entries.len();
    let mut merge = ScanMergeState {
      engine: self,
      obj_keys: &obj_keys,
      sst_streams: &mut sst_streams,
      mem_entries: &mut mem_entries,
      mem_pos: 0,
      mem_cursor: MemCursorState {
        start: start.to_vec(),
        end: end.to_vec(),
        reverse: opts.reverse,
        live_limit: opts.limit,
        live_emitted: 0,
        keep_tombstones,
        exhausted: mem_next_cursor.is_none(),
        next_cursor: mem_next_cursor,
        peak_preload: initial_peak,
      },
      heap: &mut heap,
      opts,
    };
    let rows = scan_drive_window(&mut merge, make_fetch).await?;
    Ok((rows, merge.mem_cursor.peak_preload))
  }
}

struct MemCursorState {
  start: Vec<u8>,
  end: Vec<u8>,
  reverse: bool,
  live_limit: usize,
  live_emitted: usize,
  keep_tombstones: bool,
  next_cursor: Option<Vec<u8>>,
  exhausted: bool,
  peak_preload: usize,
}

struct ScanMergeState<'m, 'a, O: ObjStore, D, C: BlockCache> {
  engine: &'a LsmEngine<O, D, C>,
  obj_keys: &'m [OnceCell<ObjKey>],
  sst_streams: &'m mut [SstStream<'a, O, D, C>],
  mem_entries: &'m mut Vec<DecodedEntry>,
  mem_pos: usize,
  mem_cursor: MemCursorState,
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
  let mut last_emitted: Vec<u8> = Vec::new();
  let mut has_last_emitted = false;

  while let Some(top) = merge.heap.pop() {
    if top.src_idx == 0 {
      let key = top.key;
      let val_opt = merge.mem_entries[merge.mem_pos].1.take();
      merge.mem_pos += 1;
      if val_opt.is_some() {
        merge.mem_cursor.live_emitted = merge.mem_cursor.live_emitted.saturating_add(1);
      }
      if merge.mem_pos >= merge.mem_entries.len() && !merge.mem_cursor.exhausted {
        merge
          .engine
          .refill_mem_page(merge.mem_entries, &mut merge.mem_cursor);
        merge.mem_pos = 0;
      }
      if let Some((next_k, _)) = merge.mem_entries.get(merge.mem_pos) {
        merge.heap.push(StreamHeapItem {
          key: next_k.clone(),
          rank: 0,
          src_idx: 0,
          reverse: merge.opts.reverse,
        });
      }
      if has_last_emitted && last_emitted.as_slice() == key.as_slice() {
        continue;
      }
      last_emitted.clear();
      last_emitted.extend_from_slice(&key);
      has_last_emitted = true;
      if let Some(val) = val_opt {
        out.push((key, val));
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
        if has_last_emitted && last_emitted.as_slice() == key.as_slice() {
          continue;
        }
        last_emitted.clear();
        last_emitted.extend_from_slice(&key);
        has_last_emitted = true;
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

struct ScanPlanCfg<'a> {
  prefix_hint: Option<&'a [u8]>,
  point_prefix: Option<(&'a [u8], u64)>,
  opts: ScanOpts,
  coalesce: bool,
}

struct MemPageCfg {
  reverse: bool,
  limit: usize,
  entry_cap: usize,
  keep_tombstones: bool,
}

struct MemPageOut {
  entries: Vec<DecodedEntry>,
  cutoff: Option<Vec<u8>>,
  next_cursor: Option<Vec<u8>>,
}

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

fn collect_mem_stream_page(
  tables: &[&MemTable],
  start: &[u8],
  end: &[u8],
  cfg: MemPageCfg,
) -> MemPageOut {
  let MemPageCfg {
    reverse,
    limit,
    entry_cap,
    keep_tombstones,
  } = cfg;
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
  let mut next_cursor = None;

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
    } else if keep_tombstones {
      out.push((top.key.to_vec(), None));
    }
    if out.len() >= entry_cap && !heap.is_empty() {
      next_cursor = if reverse {
        (!top.key.is_empty() && top.key > start).then(|| top.key.to_vec())
      } else {
        let mut next = top.key.to_vec();
        next.push(0);
        if !end.is_empty() && next.as_slice() >= end {
          None
        } else {
          Some(next)
        }
      };
      break;
    }
  }

  MemPageOut {
    entries: out,
    cutoff,
    next_cursor,
  }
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
