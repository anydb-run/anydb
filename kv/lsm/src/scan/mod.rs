//! Streaming bidirectional k-way heap scan over bounded MemTable cursors and SST block prefetchers.

mod batch;
mod coalesce;
mod sst;
mod sst_meta;

use core::{cell::OnceCell, cmp::Ordering, future::Future, mem, pin::pin};
use std::rc::Rc;

use anydb_kv_format::{BlockHandle, FilterKeyDomain};
use anydb_spi_cache::{BlockCache, BlockKind, CacheHint};
use anydb_spi_obj::{ObjKey, ObjStore};
pub use batch::PrefixScanReq;
use batch::batch_scan_latest_by_prefix_inner;
use ihash::hash64;
use loser_tree::LoserTree;
use ordkey::prefix_end;
use sst::{PrefetchWindow, SstStream, StreamQuery, pop_or_step_stream};
pub(crate) use sst_meta::sst_overlaps;

use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::{compare_domain_keys, domain_max, domain_min},
  read::{BlockReq, BlockSlice},
  replay::{MemRangeIter, MemTable},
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

  /// Bounded point-filtered forward lookup returning up to `limit` live `(key, val)` pairs
  /// in `[seek_start, range_end)` sharing `prefix`.
  ///
  /// Preserves `UserKeyPrefix` point-filter pruning and disables lookahead prefetch so negative
  /// SSTs are skipped without index or data block reads, falling back conservatively if domains
  /// mismatch.
  pub async fn scan_latest_by_prefix(
    &self,
    prefix: &[u8],
    seek_start: &[u8],
    range_end: &[u8],
    limit: usize,
  ) -> LsmResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let data_cache_hint = if limit > LOW_BYPASS_SCAN_LIMIT {
      CacheHint::LowBypass
    } else {
      CacheHint::Normal
    };
    let opts = ScanOpts {
      reverse: false,
      limit,
      prefetch_blocks: 0,
      data_cache_hint,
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
    Ok(
      self
        .scan_latest_by_prefix(prefix, seek_start, range_end, 1)
        .await?
        .into_iter()
        .next(),
    )
  }

  /// Batched point-filtered forward lookup pinning `LevelView` and `MemTable` layers once
  /// across all `reqs`, sharing SST metadata/filter/index and adjacent data blocks in order.
  pub async fn batch_scan_latest_by_prefix(
    &self,
    reqs: &[PrefixScanReq<'_>],
    limit: usize,
  ) -> LsmResult<Vec<Vec<(Vec<u8>, Vec<u8>)>>> {
    batch_scan_latest_by_prefix_inner(self, reqs, limit).await
  }

  fn refill_mem_page(&self, entries: &mut Vec<DecodedEntry>, cursor: &mut MemCursorState<'_>) {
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
    let tables: Vec<&MemTable> = cursor.pinned_mems.iter().map(Rc::as_ref).collect();
    let (page_start, page_end) = if cursor.reverse {
      (cursor.start, resume.as_slice())
    } else {
      (resume.as_slice(), cursor.end)
    };
    let page = collect_mem_stream_page(
      self.inner.cfg.filter_key_domain,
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
    let domain = self.inner.cfg.filter_key_domain;
    if !end.is_empty() {
      match compare_domain_keys(domain, start, end) {
        Ordering::Greater => return Err(LsmErr::InvalidRange),
        Ordering::Equal => return Ok((Vec::new(), 0)),
        Ordering::Less => {}
      }
    }
    if opts.limit == 0 {
      return Ok((Vec::new(), 0));
    }

    // Snapshot level_view and matching memtable layers atomically; freeze active only when
    // pagination may yield across `.await` so concurrent flush cannot tear the scan view.
    let level_view;
    let mut candidates = Vec::new();
    let (page, pinned_mems, keep_tombstones) = {
      let mut st = self.inner.state.borrow_mut();
      level_view = Rc::clone(&st.level_view);
      level_view.collect_scan_candidates(start, end, None, &mut candidates);
      let keep_tombstones = !candidates.is_empty();
      let page = {
        let mut tables: Vec<&MemTable> = Vec::with_capacity(1 + st.imm_li.len());
        tables.push(&st.active);
        for imm in st.imm_li.iter().rev() {
          tables.push(&imm.table);
        }
        collect_mem_stream_page(
          domain,
          &tables,
          start,
          end,
          MemPageCfg {
            reverse: opts.reverse,
            limit: opts.limit,
            entry_cap: MEM_STREAM_PAGE_CAP,
            keep_tombstones,
          },
        )
      };
      let pinned_mems = if page.next_cursor.is_some() {
        if !st.active.is_empty() {
          self.inner.freeze_active(&mut st);
        }
        st.imm_li
          .iter()
          .rev()
          .map(|imm| Rc::clone(&imm.table))
          .collect()
      } else {
        Vec::new()
      };
      (page, pinned_mems, keep_tombstones)
    };
    let (mut mem_entries, mem_cutoff, mem_next_cursor) =
      (page.entries, page.cutoff, page.next_cursor);

    let (eff_start, eff_end) = match (&mem_cutoff, opts.reverse) {
      (Some(cut), false) => {
        let next_end = if end.is_empty() {
          cut.as_slice()
        } else {
          domain_min(domain, end, cut.as_slice())
        };
        (start, next_end)
      }
      (Some(cut), true) => (domain_max(domain, start, cut.as_slice()), end),
      (None, _) => (start, end),
    };

    let sst_disabled = mem_cutoff.is_some()
      && !eff_end.is_empty()
      && compare_domain_keys(domain, eff_start, eff_end) != Ordering::Less;

    if sst_disabled {
      candidates.clear();
    } else if !candidates.is_empty() && mem_cutoff.is_some() {
      // Narrow SST candidates to `(eff_start, eff_end)` when the memtable cutoff clipped the range.
      let cut_opt = if opts.reverse {
        mem_cutoff.as_deref()
      } else {
        None
      };
      level_view.collect_scan_candidates(eff_start, eff_end, cut_opt, &mut candidates);
    }

    if mem_entries.is_empty() && mem_next_cursor.is_none() && candidates.is_empty() {
      return Ok((Vec::new(), 0));
    }
    if candidates.is_empty() && mem_next_cursor.is_none() {
      let peak = mem_entries.len();
      let rows = mem_entries
        .into_iter()
        .filter_map(|(k, v)| v.map(|val| (k, val)))
        .take(opts.limit)
        .collect();
      return Ok((rows, peak));
    }

    let mut sst_streams: Vec<SstStream<'_, O, D, C>> = Vec::with_capacity(candidates.len());
    let mut init_items: Vec<Option<Vec<u8>>> =
      Vec::with_capacity(candidates.len().saturating_add(1));
    init_items.push(mem_entries.first_mut().map(|(k, _)| mem::take(k)));
    for &meta in &candidates {
      let init_key = if opts.reverse {
        if eff_end.is_empty() {
          meta.max_key.clone()
        } else {
          domain_min(domain, meta.max_key.as_slice(), eff_end).to_vec()
        }
      } else {
        domain_max(domain, meta.min_key.as_slice(), eff_start).to_vec()
      };
      sst_streams.push(SstStream::new(
        self,
        meta,
        StreamQuery {
          domain,
          start: eff_start,
          end: eff_end,
          prefix_hint,
          point_prefix,
          opts,
          coalesce,
        },
      ));
      init_items.push(Some(init_key));
    }
    let reverse = opts.reverse;
    let mut tree = LoserTree::new(init_items, move |a: &Vec<u8>, b: &Vec<u8>| {
      if reverse {
        domain.cmp_keys(b.as_slice(), a.as_slice())
      } else {
        domain.cmp_keys(a.as_slice(), b.as_slice())
      }
    });

    let obj_keys: Vec<OnceCell<ObjKey>> = (0..candidates.len()).map(|_| OnceCell::new()).collect();
    let make_fetch = |stream_idx: usize, handle: BlockHandle, hint: CacheHint| {
      let key_res = obj_keys[stream_idx]
        .get()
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
        start,
        end,
        reverse: opts.reverse,
        live_limit: opts.limit,
        live_emitted: 0,
        keep_tombstones,
        exhausted: mem_next_cursor.is_none(),
        next_cursor: mem_next_cursor,
        peak_preload: initial_peak,
        pinned_mems,
      },
      tree: &mut tree,
      opts,
    };
    let rows = scan_drive_window(&mut merge, make_fetch).await?;
    Ok((rows, merge.mem_cursor.peak_preload))
  }
}

struct MemCursorState<'a> {
  start: &'a [u8],
  end: &'a [u8],
  reverse: bool,
  live_limit: usize,
  live_emitted: usize,
  keep_tombstones: bool,
  next_cursor: Option<Vec<u8>>,
  exhausted: bool,
  peak_preload: usize,
  pinned_mems: Vec<Rc<MemTable>>,
}

struct ScanMergeState<'m, 'a, O: ObjStore, D, C: BlockCache, Cmp> {
  engine: &'a LsmEngine<O, D, C>,
  obj_keys: &'m [OnceCell<ObjKey>],
  sst_streams: &'m mut [SstStream<'a, O, D, C>],
  mem_entries: &'m mut Vec<DecodedEntry>,
  mem_pos: usize,
  mem_cursor: MemCursorState<'a>,
  tree: &'m mut LoserTree<Vec<u8>, Cmp>,
  opts: ScanOpts,
}

async fn scan_drive_window<O: ObjStore, D, C: BlockCache, Fut, F, Cmp>(
  merge: &mut ScanMergeState<'_, '_, O, D, C, Cmp>,
  make_fetch: F,
) -> LsmResult<Vec<(Vec<u8>, Vec<u8>)>>
where
  F: FnMut(usize, BlockHandle, CacheHint) -> Fut,
  Fut: Future<Output = LsmResult<BlockSlice<C::Block>>>,
  Cmp: FnMut(&Vec<u8>, &Vec<u8>) -> Ordering,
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

  while let Some((src_idx, _)) = merge.tree.peek_winner() {
    if src_idx == 0 {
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
      let next_k = merge
        .mem_entries
        .get_mut(merge.mem_pos)
        .map(|(k, _)| mem::take(k));
      let Some((_, key)) = merge.tree.replace_winner(next_k) else {
        break;
      };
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

    let stream_idx = src_idx - 1;
    match pop_or_step_stream(merge.sst_streams, stream_idx, merge.obj_keys, &mut window).await? {
      StepResult::ReadyEntry { key, val } => {
        let next_k = merge.sst_streams[stream_idx].peek_next_key();
        let _ = merge.tree.replace_winner(next_k);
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
        let next_k = merge.sst_streams[stream_idx].peek_next_key();
        let _ = merge.tree.replace_winner(next_k);
      }
      StepResult::Exhausted => {
        let _ = merge.tree.replace_winner(None);
      }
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

fn collect_mem_stream_page(
  domain: FilterKeyDomain,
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
  type MemKvEntry<'a> = (&'a [u8], Option<&'a [u8]>);
  type MemInitItem<'a> = Option<MemKvEntry<'a>>;
  let mut iters: Vec<MemRangeIter<'_>> = Vec::with_capacity(tables.len());
  let mut init_items: Vec<MemInitItem<'_>> = Vec::with_capacity(tables.len());

  for table in tables {
    let mut it = table.range_iter(start, end, reverse);
    init_items.push(it.next());
    iters.push(it);
  }
  let mut tree = LoserTree::new(init_items, move |a: &MemKvEntry<'_>, b: &MemKvEntry<'_>| {
    if reverse {
      domain.cmp_keys(b.0, a.0)
    } else {
      domain.cmp_keys(a.0, b.0)
    }
  });

  let mut out = Vec::new();
  let mut last_key: Option<&[u8]> = None;
  let mut live_cnt = 0_usize;
  let mut cutoff = None;
  let mut next_cursor = None;

  while let Some((_, (top_key, top_val))) = {
    let next_item = tree.peek_winner().and_then(|(idx, _)| iters[idx].next());
    tree.replace_winner(next_item)
  } {
    if last_key == Some(top_key) {
      continue;
    }
    if out.len() >= entry_cap {
      // Resume at the next distinct key for inclusive starts. Reverse scans exclude the
      // previous key instead. Neither cursor needs to synthesize a domain successor.
      next_cursor = if reverse {
        last_key.map(<[u8]>::to_vec)
      } else {
        Some(top_key.to_vec())
      };
      break;
    }
    last_key = Some(top_key);
    if let Some(val) = top_val {
      live_cnt += 1;
      out.push((top_key.to_vec(), Some(val.to_vec())));
      if live_cnt >= limit {
        cutoff = Some(top_key.to_vec());
        break;
      }
    } else if keep_tombstones {
      out.push((top_key.to_vec(), None));
    }
  }

  MemPageOut {
    entries: out,
    cutoff,
    next_cursor,
  }
}

enum StepResult {
  ReadyEntry { key: Vec<u8>, val: Option<Vec<u8>> },
  Advanced,
  Exhausted,
}
