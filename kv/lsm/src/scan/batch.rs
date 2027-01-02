//! Batched forward prefix lookups sharing a single pinned LSM state and SST metadata cache.

use core::{cmp::Ordering, mem};
use std::rc::Rc;

use anydb_kv_format::{BlockHandle, DataBlock, FilterKeyDomain, SstMeta};
use anydb_spi_cache::{BlockCache, BlockKind, CacheHint};
use anydb_spi_obj::{ObjKey, ObjStore};
use hio_exec::try_now_ns;
use ihash::{HashMap, HashMapExt, hash64};
use loser_tree::LoserTree;

use super::{
  DecodedEntry, LOW_BYPASS_SCAN_LIMIT, MEM_STREAM_PAGE_CAP, MemCursorState, MemPageCfg, MemPageOut,
  StepResult,
  coalesce::fetch_coalesced_meta,
  collect_mem_stream_page,
  sst_meta::{
    LeafBlockBound, collect_leaf_entries, decode_filtered_block, fetch_sst_filter_index,
    sst_overlaps,
  },
};
use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::{compare_domain_keys, domain_max, domain_min, sst_obj_key},
  read::{
    BlockReq, BlockSlice, decode_data_slice, decode_filter_slice, decode_index_slice,
    record_tier_read,
  },
  replay::MemTable,
};

/// One forward prefix lookup request in [`LsmEngine::batch_scan_latest_by_prefix`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrefixScanReq<'a> {
  /// User-key prefix hashed for `UserKeyPrefix` point-filter pruning (empty disables pruning).
  pub prefix: &'a [u8],
  /// Inclusive lower bound of the lookup range.
  pub seek_start: &'a [u8],
  /// Exclusive upper bound of the lookup range (empty means unbounded).
  pub range_end: &'a [u8],
}

struct CachedSstMeta<C: BlockCache> {
  obj_key: ObjKey,
  filter_raw: BlockSlice<C::Block>,
  index_raw: BlockSlice<C::Block>,
  part_idx_blocks: HashMap<u64, BlockSlice<C::Block>>,
  last_data_blocks: [Option<(u64, u32, Rc<DataBlock>)>; 2],
  next_data_slot: usize,
}

struct BatchSstCache<C: BlockCache> {
  sst_map: HashMap<u64, CachedSstMeta<C>>,
}

impl<C: BlockCache> BatchSstCache<C> {
  fn new() -> Self {
    Self {
      sst_map: HashMap::new(),
    }
  }

  fn get_obj_key(&self, sst_id: u64) -> LsmResult<ObjKey> {
    self
      .sst_map
      .get(&sst_id)
      .map(|entry| entry.obj_key.clone())
      .ok_or_else(|| LsmErr::Obj(Box::from("missing cached SST metadata")))
  }

  fn get_data_block(&self, sst_id: u64, handle: BlockHandle) -> Option<Rc<DataBlock>> {
    let entry = self.sst_map.get(&sst_id)?;
    for slot in &entry.last_data_blocks {
      if let Some((off, len, block)) = slot
        && *off == handle.off
        && *len == handle.len
      {
        return Some(Rc::clone(block));
      }
    }
    None
  }

  fn put_data_block(&mut self, sst_id: u64, handle: BlockHandle, block: Rc<DataBlock>) {
    let Some(entry) = self.sst_map.get_mut(&sst_id) else {
      return;
    };
    let slot = entry.next_data_slot & 1;
    entry.next_data_blocks_set(slot, handle, block);
    entry.next_data_slot = slot ^ 1;
  }

  async fn ensure_sst_meta<O: ObjStore, D>(
    &mut self,
    engine: &LsmEngine<O, D, C>,
    meta: &SstMeta,
  ) -> LsmResult<&mut CachedSstMeta<C>> {
    if !self.sst_map.contains_key(&meta.sst_id) {
      let obj_key = sst_obj_key(engine.shard_id(), meta)?;
      let (filter_raw, index_raw) = fetch_sst_filter_index(engine, &obj_key, meta).await?;
      self.sst_map.insert(
        meta.sst_id,
        CachedSstMeta {
          obj_key,
          filter_raw,
          index_raw,
          part_idx_blocks: HashMap::new(),
          last_data_blocks: [None, None],
          next_data_slot: 0,
        },
      );
    }
    self
      .sst_map
      .get_mut(&meta.sst_id)
      .ok_or_else(|| LsmErr::Obj(Box::from("missing cached SST metadata")))
  }
}

impl<C: BlockCache> CachedSstMeta<C> {
  fn next_data_blocks_set(&mut self, slot: usize, handle: BlockHandle, block: Rc<DataBlock>) {
    self.last_data_blocks[slot] = Some((handle.off, handle.len, block));
  }
}

struct BatchStreamingState {
  blocks: Vec<(BlockHandle, Vec<u8>)>,
  next_decode_idx: usize,
  cur_block: Option<(Rc<DataBlock>, Vec<u8>, usize)>,
  cur_entries: Vec<DecodedEntry>,
  cur_pos: usize,
}

enum BatchStreamState {
  Unopened,
  Streaming(Box<BatchStreamingState>),
  Exhausted,
}

struct BatchSstStream {
  meta: Rc<SstMeta>,
  state: BatchStreamState,
}

struct BatchStreamCfg<'a> {
  domain: FilterKeyDomain,
  start: &'a [u8],
  end: &'a [u8],
  point_prefix: Option<(&'a [u8], u64)>,
  limit: usize,
  data_cache_hint: CacheHint,
}

impl BatchSstStream {
  fn new(meta: Rc<SstMeta>) -> Self {
    Self {
      meta,
      state: BatchStreamState::Unopened,
    }
  }

  fn peek_next_key(&self) -> Option<Vec<u8>> {
    let BatchStreamState::Streaming(st) = &self.state else {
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

  async fn open_stream<O: ObjStore, D, C: BlockCache>(
    &mut self,
    engine: &LsmEngine<O, D, C>,
    cache: &mut BatchSstCache<C>,
    cfg: &BatchStreamCfg<'_>,
  ) -> LsmResult<()> {
    let cached = cache.ensure_sst_meta(engine, &self.meta).await?;
    {
      let filter = decode_filter_slice(&cached.filter_raw)?;
      if filter.key_domain() == cfg.domain {
        if let Some((pfx, pfx_hash)) = cfg.point_prefix
          && filter.key_domain() == FilterKeyDomain::UserKeyPrefix
          && !filter.may_contain_prefix_hash(pfx, cfg.end, pfx_hash)
        {
          self.state = BatchStreamState::Exhausted;
          return Ok(());
        }
        let lo = domain_max(cfg.domain, cfg.start, self.meta.min_key.as_slice());
        let hi = if cfg.end.is_empty() {
          self.meta.max_key.as_slice()
        } else {
          domain_min(cfg.domain, self.meta.max_key.as_slice(), cfg.end)
        };
        if compare_domain_keys(cfg.domain, lo, hi) != Ordering::Greater
          && !filter.may_have_range(lo, hi)
        {
          self.state = BatchStreamState::Exhausted;
          return Ok(());
        }
      }
    }

    let mut part_handles: Vec<LeafBlockBound> = Vec::new();
    let mut flat_blocks: Vec<LeafBlockBound> = Vec::new();
    let is_partitioned = {
      let index = decode_index_slice(&cached.index_raw)?;
      if index.is_partitioned() {
        collect_leaf_entries(cfg.domain, &index, cfg.start, cfg.end, &mut part_handles)?;
        true
      } else {
        collect_leaf_entries(cfg.domain, &index, cfg.start, cfg.end, &mut flat_blocks)?;
        false
      }
    };

    let leaf_entries = if is_partitioned {
      let mut missing: Vec<(usize, BlockHandle, BlockKind)> = Vec::new();
      for (idx, &(part_handle, ..)) in part_handles.iter().enumerate() {
        if !cached.part_idx_blocks.contains_key(&part_handle.off) {
          missing.push((idx, part_handle, BlockKind::Index));
        }
      }
      if !missing.is_empty() {
        let mut fetched =
          fetch_coalesced_meta(engine, &cached.obj_key, self.meta.sst_id, &missing).await?;
        for &(idx, part_handle, _) in &missing {
          let part_raw = fetched
            .remove(&idx)
            .ok_or_else(|| LsmErr::Obj(Box::from("missing coalesced SST index partition")))?;
          cached.part_idx_blocks.insert(part_handle.off, part_raw);
        }
      }
      let mut out = Vec::new();
      for &(part_handle, ..) in &part_handles {
        let part_raw = cached
          .part_idx_blocks
          .get(&part_handle.off)
          .ok_or_else(|| LsmErr::Obj(Box::from("missing coalesced SST index partition")))?;
        let part_idx = decode_index_slice(part_raw)?;
        collect_leaf_entries(cfg.domain, &part_idx, cfg.start, cfg.end, &mut out)?;
      }
      out
    } else {
      flat_blocks
    };

    if leaf_entries.is_empty() {
      self.state = BatchStreamState::Exhausted;
      return Ok(());
    }

    let mut blocks = Vec::with_capacity(leaf_entries.len());
    for (idx, (handle, prev_sep, _)) in leaf_entries.into_iter().enumerate() {
      let bound_key = if idx == 0 {
        domain_max(cfg.domain, cfg.start, self.meta.min_key.as_slice()).to_vec()
      } else {
        prev_sep
      };
      blocks.push((handle, bound_key));
    }

    self.state = BatchStreamState::Streaming(Box::new(BatchStreamingState {
      blocks,
      next_decode_idx: 0,
      cur_block: None,
      cur_entries: Vec::new(),
      cur_pos: 0,
    }));
    Ok(())
  }
}

async fn fetch_cached_data_block<O: ObjStore, D, C: BlockCache>(
  engine: &LsmEngine<O, D, C>,
  cache: &mut BatchSstCache<C>,
  meta: &SstMeta,
  handle: BlockHandle,
  hint: CacheHint,
) -> LsmResult<Rc<DataBlock>> {
  if let Some(hit) = cache.get_data_block(meta.sst_id, handle) {
    return Ok(hit);
  }
  let obj_key = cache.get_obj_key(meta.sst_id)?;
  let t0 = try_now_ns().unwrap_or(0);
  let block_raw = engine
    .fetch_block_with_hint(
      &obj_key,
      BlockReq {
        sst_id: meta.sst_id,
        off: handle.off,
        len: handle.len,
        kind: BlockKind::Data,
      },
      hint,
    )
    .await?;
  let block = decode_data_slice(&block_raw)?;
  let elapsed_ns = try_now_ns().unwrap_or(t0).saturating_sub(t0);
  record_tier_read(&engine.inner.tier_stats, meta.level, &block_raw, elapsed_ns);
  let rc = Rc::new(block);
  cache.put_data_block(meta.sst_id, handle, Rc::clone(&rc));
  Ok(rc)
}

async fn pop_or_step_batch_stream<O: ObjStore, D, C: BlockCache>(
  engine: &LsmEngine<O, D, C>,
  cache: &mut BatchSstCache<C>,
  stream: &mut BatchSstStream,
  cfg: &BatchStreamCfg<'_>,
) -> LsmResult<StepResult> {
  loop {
    match &mut stream.state {
      BatchStreamState::Exhausted => return Ok(StepResult::Exhausted),
      BatchStreamState::Unopened => {
        stream.open_stream(engine, cache, cfg).await?;
        if matches!(stream.state, BatchStreamState::Exhausted) {
          return Ok(StepResult::Exhausted);
        }
      }
      BatchStreamState::Streaming(st) => {
        if st.cur_pos < st.cur_entries.len() {
          let (key, val) = mem::take(&mut st.cur_entries[st.cur_pos]);
          st.cur_pos += 1;
          return Ok(StepResult::ReadyEntry { key, val });
        }
        if let Some((block, resume_key, batch_lim)) = st.cur_block.take() {
          let (entries, next_resume) =
            decode_filtered_block(cfg.domain, &block, (&resume_key, cfg.end), false, batch_lim)?;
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
          stream.state = BatchStreamState::Exhausted;
          return Ok(StepResult::Exhausted);
        }
        let handle = st.blocks[st.next_decode_idx].0;
        st.next_decode_idx += 1;
        let block =
          fetch_cached_data_block(engine, cache, &stream.meta, handle, cfg.data_cache_hint).await?;
        let limit = cfg.limit.max(1);
        let (entries, next_resume) =
          decode_filtered_block(cfg.domain, &block, (cfg.start, cfg.end), false, limit)?;
        let resume = next_resume.map(|key| (block, key, limit.saturating_mul(2)));
        if let BatchStreamState::Streaming(st) = &mut stream.state {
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

struct BatchItemMerge<'m, 'a, O: ObjStore, D, C: BlockCache> {
  engine: &'a LsmEngine<O, D, C>,
  cache: &'m mut BatchSstCache<C>,
  cfg: &'m BatchStreamCfg<'a>,
  streams: Vec<BatchSstStream>,
  mem_entries: Vec<DecodedEntry>,
  mem_pos: usize,
  mem_cursor: MemCursorState<'a>,
}

async fn drive_batch_item<O: ObjStore, D, C: BlockCache>(
  item: &mut BatchItemMerge<'_, '_, O, D, C>,
) -> LsmResult<Vec<(Vec<u8>, Vec<u8>)>> {
  let domain = item.cfg.domain;
  let mut init_items: Vec<Option<Vec<u8>>> =
    Vec::with_capacity(item.streams.len().saturating_add(1));
  init_items.push(item.mem_entries.first_mut().map(|(k, _)| mem::take(k)));
  for stream in &item.streams {
    let init_key = domain_max(domain, stream.meta.min_key.as_slice(), item.cfg.start).to_vec();
    init_items.push(Some(init_key));
  }
  let mut tree = LoserTree::new(init_items, |a: &Vec<u8>, b: &Vec<u8>| {
    domain.cmp_keys(a.as_slice(), b.as_slice())
  });

  let mut out = Vec::with_capacity(item.cfg.limit.min(256));
  let mut last_emitted: Vec<u8> = Vec::new();
  let mut has_last_emitted = false;

  while let Some((src_idx, _)) = tree.peek_winner() {
    if src_idx == 0 {
      let val_opt = item.mem_entries[item.mem_pos].1.take();
      item.mem_pos += 1;
      if val_opt.is_some() {
        item.mem_cursor.live_emitted = item.mem_cursor.live_emitted.saturating_add(1);
      }
      if item.mem_pos >= item.mem_entries.len() && !item.mem_cursor.exhausted {
        item
          .engine
          .refill_mem_page(&mut item.mem_entries, &mut item.mem_cursor);
        item.mem_pos = 0;
      }
      let next_k = item
        .mem_entries
        .get_mut(item.mem_pos)
        .map(|(k, _)| mem::take(k));
      let Some((_, key)) = tree.replace_winner(next_k) else {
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
        if out.len() >= item.cfg.limit {
          break;
        }
      }
      continue;
    }

    let stream_idx = src_idx - 1;
    match pop_or_step_batch_stream(
      item.engine,
      item.cache,
      &mut item.streams[stream_idx],
      item.cfg,
    )
    .await?
    {
      StepResult::ReadyEntry { key, val } => {
        let next_k = item.streams[stream_idx].peek_next_key();
        let _ = tree.replace_winner(next_k);
        if has_last_emitted && last_emitted.as_slice() == key.as_slice() {
          continue;
        }
        last_emitted.clear();
        last_emitted.extend_from_slice(&key);
        has_last_emitted = true;
        if let Some(v) = val {
          out.push((key, v));
          if out.len() >= item.cfg.limit {
            break;
          }
        }
      }
      StepResult::Advanced => {
        let next_k = item.streams[stream_idx].peek_next_key();
        let _ = tree.replace_winner(next_k);
      }
      StepResult::Exhausted => {
        let _ = tree.replace_winner(None);
      }
    }
  }

  Ok(out)
}

pub(super) async fn batch_scan_latest_by_prefix_inner<O: ObjStore, D, C: BlockCache>(
  engine: &LsmEngine<O, D, C>,
  reqs: &[PrefixScanReq<'_>],
  limit: usize,
) -> LsmResult<Vec<Vec<(Vec<u8>, Vec<u8>)>>> {
  if reqs.is_empty() {
    return Ok(Vec::new());
  }
  let domain = engine.inner.cfg.filter_key_domain;
  for req in reqs {
    if !req.range_end.is_empty()
      && compare_domain_keys(domain, req.seek_start, req.range_end) == Ordering::Greater
    {
      return Err(LsmErr::InvalidRange);
    }
  }
  let mut out: Vec<Vec<(Vec<u8>, Vec<u8>)>> = vec![Vec::new(); reqs.len()];
  if limit == 0 {
    return Ok(out);
  }

  let mut order: Vec<usize> = (0..reqs.len()).collect();
  let is_sorted = reqs
    .windows(2)
    .all(|w| compare_domain_keys(domain, w[0].seek_start, w[1].seek_start) != Ordering::Greater);
  if !is_sorted {
    order.sort_by(|&a, &b| compare_domain_keys(domain, reqs[a].seek_start, reqs[b].seek_start));
  }

  // Pin LevelView and MemTable snapshot atomically once for the entire batch; freeze active
  // only when at least one prefix requires paginated MemTable continuation across `.await`.
  let mut cand_lists: Vec<Vec<Rc<SstMeta>>> = vec![Vec::new(); reqs.len()];
  let mut mem_pages: Vec<Option<MemPageOut>> = (0..reqs.len()).map(|_| None).collect();
  let mut keep_tombstones_li = vec![false; reqs.len()];
  let pinned_mems: Vec<Rc<MemTable>> = {
    let mut st = engine.inner.state.borrow_mut();
    let level_view = Rc::clone(&st.level_view);
    level_view.collect_batch_scan_candidates(reqs, &order, &mut cand_lists);

    let has_mem_entries = !st.active.is_empty() || !st.imm_li.is_empty();
    let mut need_pin_mems = false;
    if has_mem_entries {
      let mut tables: Vec<&MemTable> = Vec::with_capacity(1 + st.imm_li.len());
      tables.push(&st.active);
      for imm in st.imm_li.iter().rev() {
        tables.push(&imm.table);
      }
      for &idx in &order {
        let req = &reqs[idx];
        if !req.range_end.is_empty()
          && compare_domain_keys(domain, req.seek_start, req.range_end) == Ordering::Equal
        {
          continue;
        }
        let keep_tombstones = !cand_lists[idx].is_empty();
        keep_tombstones_li[idx] = keep_tombstones;
        let page = collect_mem_stream_page(
          domain,
          &tables,
          req.seek_start,
          req.range_end,
          MemPageCfg {
            reverse: false,
            limit,
            entry_cap: MEM_STREAM_PAGE_CAP,
            keep_tombstones,
          },
        );
        if page.next_cursor.is_some() {
          need_pin_mems = true;
        }
        mem_pages[idx] = Some(page);
      }
    }

    if need_pin_mems {
      if !st.active.is_empty() {
        engine.inner.freeze_active(&mut st);
      }
      st.imm_li
        .iter()
        .rev()
        .map(|imm| Rc::clone(&imm.table))
        .collect()
    } else {
      Vec::new()
    }
  };

  let data_cache_hint = if limit > LOW_BYPASS_SCAN_LIMIT {
    CacheHint::LowBypass
  } else {
    CacheHint::Normal
  };
  let mut sst_cache: BatchSstCache<C> = BatchSstCache::new();

  for &idx in &order {
    let req = &reqs[idx];
    if !req.range_end.is_empty()
      && compare_domain_keys(domain, req.seek_start, req.range_end) == Ordering::Equal
    {
      continue;
    }

    let page = mem_pages[idx].take().unwrap_or(MemPageOut {
      entries: Vec::new(),
      cutoff: None,
      next_cursor: None,
    });
    let eff_end_owned = page.cutoff.as_ref().map(|cut| {
      if req.range_end.is_empty() {
        cut.clone()
      } else {
        domain_min(domain, req.range_end, cut.as_slice()).to_vec()
      }
    });
    let eff_end = eff_end_owned.as_deref().unwrap_or(req.range_end);

    let mut cands = mem::take(&mut cand_lists[idx]);
    let sst_disabled = page.cutoff.is_some()
      && !eff_end.is_empty()
      && compare_domain_keys(domain, req.seek_start, eff_end) != Ordering::Less;
    if sst_disabled {
      cands.clear();
    } else if !cands.is_empty() && page.cutoff.is_some() {
      cands.retain(|meta| sst_overlaps(domain, meta, req.seek_start, eff_end));
    }

    if cands.is_empty() && page.next_cursor.is_none() {
      out[idx] = page
        .entries
        .into_iter()
        .filter_map(|(k, v)| v.map(|val| (k, val)))
        .take(limit)
        .collect();
      continue;
    }

    let point_prefix = (!req.prefix.is_empty()
      && domain == FilterKeyDomain::UserKeyPrefix
      && (req.seek_start.is_empty() || domain.split_key(req.seek_start) == req.prefix))
      .then(|| (req.prefix, hash64(req.prefix)));
    let cfg = BatchStreamCfg {
      domain,
      start: req.seek_start,
      end: eff_end,
      point_prefix,
      limit,
      data_cache_hint,
    };
    let streams: Vec<BatchSstStream> = cands.into_iter().map(BatchSstStream::new).collect();
    let initial_peak = page.entries.len();
    let exhausted = page.next_cursor.is_none();
    let item_pinned_mems = if exhausted {
      Vec::new()
    } else {
      pinned_mems.clone()
    };
    let mut merge = BatchItemMerge {
      engine,
      cache: &mut sst_cache,
      cfg: &cfg,
      streams,
      mem_entries: page.entries,
      mem_pos: 0,
      mem_cursor: MemCursorState {
        start: req.seek_start,
        end: req.range_end,
        reverse: false,
        live_limit: limit,
        live_emitted: 0,
        keep_tombstones: keep_tombstones_li[idx],
        next_cursor: page.next_cursor,
        exhausted,
        peak_preload: initial_peak,
        pinned_mems: item_pinned_mems,
      },
    };
    out[idx] = drive_batch_item(&mut merge).await?;
  }

  Ok(out)
}
