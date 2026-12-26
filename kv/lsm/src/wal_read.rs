//! Persistent and shared per-core WAL segment reader for CDC and retention watermark enforcement.

use core::{cell::RefCell, fmt};
use std::{collections::BTreeSet, rc::Rc};

use anydb_kv_format::{FormatErr, VersionEdit, WalRecord, decode_wal_stream};
use anydb_spi_cache::BlockCache;
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPageReq, ObjErr, ObjKey, ObjStore, ObjStreamStore,
};
use ihash::{HashMap, HashMapExt};

use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::{
    WAL_LIST_PAGE_SIZE, map_obj_err, next_list_cursor, parse_wal_seq, wal_prefix, wal_tail_key,
  },
};

const EMPTY_SLOT: usize = usize::MAX;
/// Maximum default byte budget for the per-core shared decoded WAL segment cache.
pub const DEFAULT_WAL_CACHE_MAX_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone)]
pub(crate) struct CachedWalSeg {
  pub(crate) first_seq: u64,
  pub(crate) last_seq: u64,
  pub(crate) byte_len: usize,
  pub(crate) record_li: Rc<[WalRecord]>,
}

/// Live occupancy and eviction statistics for [`SharedWalSegCache`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WalSegCacheStats {
  /// Resident encoded WAL bytes tracked by cached decoded segments.
  pub used_bytes: usize,
  /// Maximum byte budget enforced across all shards sharing this cache.
  pub max_bytes: usize,
  /// Number of decoded WAL segments currently resident.
  pub cached_segs: usize,
  /// Cumulative number of segments evicted due to byte-budget pressure.
  pub evict_cnt: u64,
}

struct WalCacheSlot {
  shard_id: u64,
  seg: Option<CachedWalSeg>,
  prev: usize,
  next: usize,
}

/// Bounded `O(1)` lookup and `O(1)` eviction WAL segment cache shared across shards on one core.
pub(crate) struct WalSegCache {
  slots: Vec<WalCacheSlot>,
  free_head: usize,
  head: usize,
  tail: usize,
  index: HashMap<(u64, u64), usize>,
  shard_seqs: HashMap<u64, BTreeSet<u64>>,
  total_bytes: usize,
  max_bytes: usize,
  evict_cnt: u64,
}

impl WalSegCache {
  fn new(max_bytes: usize) -> Self {
    Self {
      slots: Vec::new(),
      free_head: EMPTY_SLOT,
      head: EMPTY_SLOT,
      tail: EMPTY_SLOT,
      index: HashMap::new(),
      shard_seqs: HashMap::new(),
      total_bytes: 0,
      max_bytes: max_bytes.max(1),
      evict_cnt: 0,
    }
  }

  fn link_tail(&mut self, idx: usize) {
    let prev_tail = self.tail;
    self.slots[idx].prev = prev_tail;
    self.slots[idx].next = EMPTY_SLOT;
    if prev_tail != EMPTY_SLOT {
      self.slots[prev_tail].next = idx;
    } else {
      self.head = idx;
    }
    self.tail = idx;
  }

  fn unlink(&mut self, idx: usize) {
    let prev = self.slots[idx].prev;
    let next = self.slots[idx].next;
    self.slots[idx].prev = EMPTY_SLOT;
    self.slots[idx].next = EMPTY_SLOT;
    if prev != EMPTY_SLOT {
      self.slots[prev].next = next;
    } else {
      self.head = next;
    }
    if next != EMPTY_SLOT {
      self.slots[next].prev = prev;
    } else {
      self.tail = prev;
    }
  }

  fn pop_front_slot(&mut self) -> Option<usize> {
    let idx = self.head;
    if idx == EMPTY_SLOT {
      return None;
    }
    self.unlink(idx);
    Some(idx)
  }

  fn alloc_slot(&mut self, shard_id: u64, seg: CachedWalSeg) -> usize {
    if self.free_head != EMPTY_SLOT {
      let idx = self.free_head;
      self.free_head = self.slots[idx].next;
      self.slots[idx] = WalCacheSlot {
        shard_id,
        seg: Some(seg),
        prev: EMPTY_SLOT,
        next: EMPTY_SLOT,
      };
      idx
    } else {
      let idx = self.slots.len();
      self.slots.push(WalCacheSlot {
        shard_id,
        seg: Some(seg),
        prev: EMPTY_SLOT,
        next: EMPTY_SLOT,
      });
      idx
    }
  }

  fn free_slot(&mut self, idx: usize) {
    self.slots[idx].seg = None;
    self.slots[idx].prev = EMPTY_SLOT;
    self.slots[idx].next = self.free_head;
    self.free_head = idx;
  }

  fn get(&self, shard_id: u64, first_seq: u64) -> Option<&CachedWalSeg> {
    let &idx = self.index.get(&(shard_id, first_seq))?;
    self.slots[idx].seg.as_ref()
  }

  fn insert(&mut self, shard_id: u64, seg: CachedWalSeg) {
    self.remove(shard_id, seg.first_seq);
    if seg.byte_len > self.max_bytes {
      return;
    }
    while self.total_bytes.saturating_add(seg.byte_len) > self.max_bytes
      && let Some(old_idx) = self.pop_front_slot()
    {
      let old_shard = self.slots[old_idx].shard_id;
      if let Some(old_seg) = self.slots[old_idx].seg.take() {
        self.total_bytes = self.total_bytes.saturating_sub(old_seg.byte_len);
        self.index.remove(&(old_shard, old_seg.first_seq));
        let empty = if let Some(seqs) = self.shard_seqs.get_mut(&old_shard) {
          seqs.remove(&old_seg.first_seq);
          seqs.is_empty()
        } else {
          false
        };
        if empty {
          self.shard_seqs.remove(&old_shard);
        }
        self.evict_cnt = self.evict_cnt.saturating_add(1);
      }
      self.free_slot(old_idx);
    }
    let first_seq = seg.first_seq;
    self.total_bytes = self.total_bytes.saturating_add(seg.byte_len);
    let idx = self.alloc_slot(shard_id, seg);
    self.link_tail(idx);
    self.index.insert((shard_id, first_seq), idx);
    self
      .shard_seqs
      .entry(shard_id)
      .or_default()
      .insert(first_seq);
  }

  fn remove(&mut self, shard_id: u64, first_seq: u64) {
    let Some(idx) = self.index.remove(&(shard_id, first_seq)) else {
      return;
    };
    self.unlink(idx);
    if let Some(removed) = self.slots[idx].seg.take() {
      self.total_bytes = self.total_bytes.saturating_sub(removed.byte_len);
    }
    self.free_slot(idx);
    let remove_shard = if let Some(seqs) = self.shard_seqs.get_mut(&shard_id) {
      seqs.remove(&first_seq);
      seqs.is_empty()
    } else {
      false
    };
    if remove_shard {
      self.shard_seqs.remove(&shard_id);
    }
  }

  fn retain_since(&mut self, shard_id: u64, cur_wm: u64) {
    loop {
      let next_seq = self
        .shard_seqs
        .get(&shard_id)
        .and_then(|seqs| seqs.first().copied());
      let Some(first_seq) = next_seq else {
        break;
      };
      let should_remove = self
        .get(shard_id, first_seq)
        .is_some_and(|seg| seg.last_seq < cur_wm);
      if !should_remove {
        break;
      }
      self.remove(shard_id, first_seq);
    }
  }

  fn evict_shard(&mut self, shard_id: u64) {
    let Some(seqs) = self.shard_seqs.remove(&shard_id) else {
      return;
    };
    for first_seq in seqs {
      if let Some(idx) = self.index.remove(&(shard_id, first_seq)) {
        self.unlink(idx);
        if let Some(removed) = self.slots[idx].seg.take() {
          self.total_bytes = self.total_bytes.saturating_sub(removed.byte_len);
        }
        self.free_slot(idx);
      }
    }
  }

  fn stats(&self) -> WalSegCacheStats {
    WalSegCacheStats {
      used_bytes: self.total_bytes,
      max_bytes: self.max_bytes,
      cached_segs: self.index.len(),
      evict_cnt: self.evict_cnt,
    }
  }
}

/// Shareable per-core `!Send` bounded WAL segment cache attached via [`crate::LsmCfg::wal_seg_cache`].
#[derive(Clone)]
pub struct SharedWalSegCache {
  inner: Rc<RefCell<WalSegCache>>,
}

impl Default for SharedWalSegCache {
  fn default() -> Self {
    Self::new(DEFAULT_WAL_CACHE_MAX_BYTES)
  }
}

impl fmt::Debug for SharedWalSegCache {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("SharedWalSegCache")
      .field("stats", &self.stats())
      .finish()
  }
}

impl SharedWalSegCache {
  /// Creates a shared WAL segment cache bounded to `max_bytes` bytes (minimum 1).
  #[must_use]
  pub fn new(max_bytes: usize) -> Self {
    Self {
      inner: Rc::new(RefCell::new(WalSegCache::new(max_bytes))),
    }
  }

  /// Derives a bounded WAL segment cache (`<= dram_budget_bytes / 8`, capped at 16 MiB).
  #[must_use]
  pub fn from_dram_budget(dram_budget_bytes: usize) -> Self {
    Self::new(Self::budget_from_dram(dram_budget_bytes))
  }

  /// Computes the WAL cache byte budget carved from a core's total DRAM cache budget.
  #[must_use]
  pub fn budget_from_dram(dram_budget_bytes: usize) -> usize {
    (dram_budget_bytes / 8).clamp(1, DEFAULT_WAL_CACHE_MAX_BYTES)
  }

  /// Returns current residency, byte cap, and eviction statistics.
  #[must_use]
  pub fn stats(&self) -> WalSegCacheStats {
    self.inner.borrow().stats()
  }

  pub(crate) fn remove(&self, shard_id: u64, first_seq: u64) {
    self.inner.borrow_mut().remove(shard_id, first_seq);
  }

  pub(crate) fn retain_since(&self, shard_id: u64, cur_wm: u64) {
    self.inner.borrow_mut().retain_since(shard_id, cur_wm);
  }

  pub(crate) fn evict_shard(&self, shard_id: u64) {
    self.inner.borrow_mut().evict_shard(shard_id);
  }

  fn get(&self, shard_id: u64, first_seq: u64) -> Option<CachedWalSeg> {
    self.inner.borrow().get(shard_id, first_seq).cloned()
  }

  fn insert(&self, shard_id: u64, seg: CachedWalSeg) {
    self.inner.borrow_mut().insert(shard_id, seg);
  }
}

/// Metadata summary of a shard's WAL window without decoding segment payloads.
#[derive(Debug, Clone)]
pub struct WalWindowMeta {
  /// Effective lowest sequence in the retention window (`low_watermark_seq.max(1)`).
  pub min_retained_seq: u64,
  /// Persisted `Manifest.low_watermark_seq`.
  pub low_watermark_seq: u64,
  /// Highest WAL sequence confirmed durable in `ObjStore` at read time.
  pub durable_wal_seq: u64,
  /// `true` when records before the earliest retained segment are missing or evicted.
  pub has_prefix_gap: bool,
  /// Sorted `(first_seq, obj_key)` pairs of sealed WAL segments currently in `ObjStore`.
  pub sealed_seg_li: Vec<(u64, ObjKey)>,
  /// In-memory unpersisted `pending_wal` records snapshot.
  pub pending_li: Vec<WalRecord>,
}

fn validate_wal_seq_range(expected_start: u64, rec_li: &[WalRecord]) -> LsmResult<()> {
  let mut expected = expected_start;
  for rec in rec_li {
    if rec.seq != expected {
      return Err(LsmErr::WalSequence {
        expected,
        actual: rec.seq,
      });
    }
    expected = expected.saturating_add(1);
  }
  Ok(())
}

impl<O: ObjStore, D, C> LsmEngine<O, D, C> {
  /// Returns live residency and eviction statistics for this engine's WAL segment cache.
  #[must_use]
  pub fn wal_cache_stats(&self) -> WalSegCacheStats {
    self.inner.state.borrow().wal_seg_cache.stats()
  }

  /// Persists `Manifest.low_watermark_seq >= min_retained_seq` without deleting segments.
  pub async fn advance_low_watermark(&self, min_retained_seq: u64) -> LsmResult<u64> {
    let _flush_guard = self.inner.flush_gate.lock().await;
    let (edit, cur_wm) = {
      let st = self.inner.state.borrow();
      if min_retained_seq <= st.manifest_head.low_watermark_seq {
        return Ok(st.manifest_head.low_watermark_seq);
      }
      let edit = VersionEdit {
        shard_id: st.manifest_head.shard_id,
        edit_seq: st.manifest_head.edit_seq.saturating_add(1),
        epoch: self.inner.cfg.epoch.0,
        next_sst_id: st.manifest_head.next_sst_id,
        wal_flushed_seq: st.manifest_head.wal_flushed_seq,
        low_watermark_seq: min_retained_seq,
        add_sst_li: Vec::new(),
        del_sst_id_li: Vec::new(),
        add_checkpoints: Vec::new(),
        del_checkpoint_id_li: Vec::new(),
      };
      (edit, min_retained_seq)
    };
    let _ = self.commit_version_edit_locked(edit).await?;
    let mut st = self.inner.state.borrow_mut();
    st.wal_seg_cache
      .retain_since(self.inner.cfg.shard_id, cur_wm);
    st.wal_write_gen = st.wal_write_gen.saturating_add(1);
    Ok(cur_wm)
  }

  /// Advances `Manifest.low_watermark_seq` to `min_retained_seq` (flushing memtables first if
  /// needed) and deletes sealed WAL segments whose records all precede `min_retained_seq`.
  pub async fn truncate_wal_before(&self, min_retained_seq: u64) -> LsmResult<u64>
  where
    O: ObjStreamStore,
    C: BlockCache,
  {
    let needs_flush = {
      let st = self.inner.state.borrow();
      min_retained_seq > st.manifest_head.wal_flushed_seq.saturating_add(1)
    };
    if needs_flush {
      let _ = self.flush_wal().await?;
      while self.flush().await?.is_some() {}
    }

    let effective_min = {
      let st = self.inner.state.borrow();
      min_retained_seq.min(st.manifest_head.wal_flushed_seq.saturating_add(1))
    };
    let wm = self.advance_low_watermark(effective_min).await?;
    if wm <= 1 {
      return Ok(0);
    }

    let prefix = wal_prefix(self.inner.cfg.shard_id);
    let mut start_after = None;
    let mut candidate_li = Vec::new();
    let mut next_after_wm: Option<u64> = None;
    'list: loop {
      let req = ListPageReq {
        prefix: prefix.clone().into_boxed_str(),
        start_after,
        limit: WAL_LIST_PAGE_SIZE,
      };
      let page = self.inner.obj.list_page(&req).await.map_err(map_obj_err)?;
      for meta in page.item_li {
        let first_seq = parse_wal_seq(&prefix, meta.key.as_str())?;
        if first_seq >= wm {
          next_after_wm = Some(first_seq);
          break 'list;
        }
        candidate_li.push((first_seq, meta.key));
      }
      match next_list_cursor(page.truncated, page.next_cursor, &prefix)? {
        Some(next) => start_after = Some(next),
        None => break,
      }
    }

    let mut deleted_cnt = 0_u64;
    for (idx, (first_seq, key)) in candidate_li.iter().enumerate() {
      let next_first = candidate_li.get(idx + 1).map(|&(s, _)| s).or(next_after_wm);
      let fully_below_wm = if next_first.is_some_and(|n| n <= wm) {
        // Adjacent segment invariant: all records in [first_seq, next_first) precede wm.
        true
      } else {
        self
          .segment_last_seq(*first_seq, key)
          .await?
          .is_some_and(|last| last < wm)
      };
      let del_cond = DeleteCond::fence(self.inner.cfg.scope.clone(), self.inner.cfg.epoch);
      if fully_below_wm
        && self
          .inner
          .obj
          .delete(key, del_cond)
          .await
          .map_err(map_obj_err)?
      {
        deleted_cnt = deleted_cnt.saturating_add(1);
        let mut st = self.inner.state.borrow_mut();
        st.wal_seg_cache.remove(self.inner.cfg.shard_id, *first_seq);
        st.wal_write_gen = st.wal_write_gen.saturating_add(1);
        st.sealed_wal_index.remove(first_seq);
      }
    }
    Ok(deleted_cnt)
  }

  async fn segment_last_seq(&self, first_seq: u64, key: &ObjKey) -> LsmResult<Option<u64>> {
    // Always fetch and decode the authoritative boundary segment rather than trusting cached bounds.
    let obj_data = match self.inner.obj.get(key).await {
      Ok(d) => d,
      Err(ObjErr::NotFound) => return Ok(None),
      Err(e) => return Err(map_obj_err(e)),
    };
    let recovered = decode_wal_stream(&obj_data.data)?;
    if recovered.truncated_tail || recovered.record_li.is_empty() {
      return Err(LsmErr::Format(FormatErr::Truncated));
    }
    let last_seq = recovered.record_li.last().map_or(first_seq, |r| r.seq);
    Ok(Some(last_seq))
  }

  /// Inspects WAL segment keys and pending buffer without decoding sealed segment payloads.
  pub async fn list_wal_window_meta(&self) -> LsmResult<WalWindowMeta> {
    let (low_watermark_seq, wal_flushed_seq, durable_wal_seq, pending_li) = {
      let st = self.inner.state.borrow();
      let pending: Vec<WalRecord> = st.pending_wal.iter().map(|(rec, _)| rec.clone()).collect();
      (
        st.manifest_head.low_watermark_seq,
        st.manifest_head.wal_flushed_seq,
        st.durable_wal_seq,
        pending,
      )
    };
    let min_retained_seq = low_watermark_seq.max(1);
    let sealed_seg_li = self.list_sealed_wal_keys().await?;

    let mut has_prefix_gap = low_watermark_seq > 1;
    if let Some(&(first_seq, _)) = sealed_seg_li.first() {
      if first_seq > 1 {
        has_prefix_gap = true;
      }
    } else if wal_flushed_seq > 0 {
      has_prefix_gap = true;
    } else if let Some(first_pending) = pending_li.first()
      && first_pending.seq > 1
    {
      let tail_1 = wal_tail_key(self.inner.cfg.shard_id, 1)?;
      match self.inner.obj.head(&tail_1).await {
        Ok(_) => {}
        Err(ObjErr::NotFound) => has_prefix_gap = true,
        Err(e) => return Err(map_obj_err(e)),
      }
    }

    Ok(WalWindowMeta {
      min_retained_seq,
      low_watermark_seq,
      durable_wal_seq,
      has_prefix_gap,
      sealed_seg_li,
      pending_li,
    })
  }

  /// Decodes one sealed WAL segment `shard/{id}/wal/{first_seq:020}` (returning `None` if removed).
  pub async fn read_wal_segment(
    &self,
    first_seq: u64,
    key: &ObjKey,
  ) -> LsmResult<Option<Rc<[WalRecord]>>> {
    let Some(seg) = self.load_or_cache_wal_seg(first_seq, key).await? else {
      return Ok(None);
    };
    validate_wal_seq_range(first_seq, &seg.record_li)?;
    Ok(Some(seg.record_li))
  }

  /// Reads unsealed `wal_tail/{tail_seq:020}` records if present in `ObjStore`.
  pub async fn read_wal_tail(&self, tail_seq: u64) -> LsmResult<Vec<WalRecord>> {
    let tail_key = wal_tail_key(self.inner.cfg.shard_id, tail_seq)?;
    match self.inner.obj.get(&tail_key).await {
      Ok(obj_data) => {
        let recovered = decode_wal_stream(&obj_data.data)?;
        validate_wal_seq_range(tail_seq, &recovered.record_li)?;
        Ok(recovered.record_li)
      }
      Err(ObjErr::NotFound) => Ok(Vec::new()),
      Err(e) => Err(map_obj_err(e)),
    }
  }

  async fn list_sealed_wal_keys(&self) -> LsmResult<Vec<(u64, ObjKey)>> {
    let prefix = wal_prefix(self.inner.cfg.shard_id);
    let mut start_after = {
      let st = self.inner.state.borrow();
      if st.sealed_wal_seeded {
        st.sealed_wal_index
          .last_key_value()
          .map(|(_, k)| ListCursor::new(k.as_str()))
      } else {
        None
      }
    };
    let mut discovered = Vec::new();
    loop {
      let req = ListPageReq {
        prefix: prefix.clone().into_boxed_str(),
        start_after,
        limit: WAL_LIST_PAGE_SIZE,
      };
      let page = self.inner.obj.list_page(&req).await.map_err(map_obj_err)?;
      for meta in page.item_li {
        let first_seq = parse_wal_seq(&prefix, meta.key.as_str())?;
        discovered.push((first_seq, meta.key));
      }
      match next_list_cursor(page.truncated, page.next_cursor, &prefix)? {
        Some(next) => start_after = Some(next),
        None => break,
      }
    }

    let mut st = self.inner.state.borrow_mut();
    for (first_seq, key) in discovered {
      st.sealed_wal_index.insert(first_seq, key);
    }
    st.sealed_wal_seeded = true;
    Ok(
      st.sealed_wal_index
        .iter()
        .map(|(&seq, key)| (seq, key.clone()))
        .collect(),
    )
  }

  async fn load_or_cache_wal_seg(
    &self,
    first_seq: u64,
    key: &ObjKey,
  ) -> LsmResult<Option<CachedWalSeg>> {
    let shard_id = self.inner.cfg.shard_id;
    let gen_before = {
      let st = self.inner.state.borrow();
      if let Some(cached) = st.wal_seg_cache.get(shard_id, first_seq) {
        return Ok(Some(cached));
      }
      st.wal_write_gen
    };
    let obj_data = match self.inner.obj.get(key).await {
      Ok(d) => d,
      Err(ObjErr::NotFound) => return Ok(None),
      Err(e) => return Err(map_obj_err(e)),
    };
    let byte_len = obj_data.data.len();
    let recovered = decode_wal_stream(&obj_data.data)?;
    if recovered.truncated_tail || recovered.record_li.is_empty() {
      return Err(LsmErr::Format(FormatErr::Truncated));
    }
    let last_seq = recovered.record_li.last().map_or(first_seq, |r| r.seq);
    let record_li: Rc<[WalRecord]> = Rc::from(recovered.record_li);
    let seg = CachedWalSeg {
      first_seq,
      last_seq,
      byte_len,
      record_li,
    };
    let st = self.inner.state.borrow();
    if st.wal_write_gen == gen_before {
      st.wal_seg_cache.insert(shard_id, seg.clone());
    }
    Ok(Some(seg))
  }
}
