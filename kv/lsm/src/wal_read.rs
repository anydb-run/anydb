//! Persistent and shared per-core WAL segment reader for CDC and retention watermark enforcement.

use core::{cell::RefCell, fmt};
use std::{collections::BTreeSet, rc::Rc};

use anydb_kv_format::{FormatErr, ShardBackupSpanMeta, WalRecord, decode_wal_stream};
use anydb_spi_cache::BlockCache;
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPageReq, ObjErr, ObjKey, ObjStore, ObjStreamStore,
};
use ihash::{HashMap, HashMapExt};
use s3fifo::S3Fifo;

use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  group_commit::LsmState,
  keys::{
    WAL_LIST_PAGE_SIZE, checked_list_page, map_obj_err, parse_wal_seq, wal_key_str, wal_prefix,
  },
};

/// Maximum default byte budget for the per-core shared decoded WAL segment cache.
pub const DEFAULT_WAL_CACHE_MAX_BYTES: usize = 16 * 1024 * 1024;

/// Maximum full scans before returning uncached results under concurrent WAL mutations.
const SEALED_WAL_SCAN_RETRY_LIMIT: usize = 3;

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
  /// Number of `(shard, first_seq)` entries tracked in the per-shard index.
  pub indexed_segs: usize,
  /// Cumulative number of segments evicted due to byte-budget pressure.
  pub evict_cnt: u64,
  /// Cumulative number of indexed sequence entries removed.
  pub index_del_cnt: u64,
}

/// Bounded `O(1)` lookup and scan-resistant S3-FIFO WAL segment cache shared across shards.
pub(crate) struct WalSegCache {
  cache: S3Fifo<(u64, u64), CachedWalSeg>,
  shard_seqs: HashMap<u64, BTreeSet<u64>>,
  indexed_segs: usize,
  evict_cnt: u64,
  index_del_cnt: u64,
}

impl WalSegCache {
  fn new(max_bytes: usize) -> Self {
    Self {
      cache: S3Fifo::new(max_bytes.max(1)),
      shard_seqs: HashMap::new(),
      indexed_segs: 0,
      evict_cnt: 0,
      index_del_cnt: 0,
    }
  }

  fn get(&mut self, shard_id: u64, first_seq: u64) -> Option<&CachedWalSeg> {
    self.cache.get(&(shard_id, first_seq))
  }

  fn remove_shard_seq(&mut self, shard_id: u64, first_seq: u64) {
    remove_indexed_seq(
      &mut self.shard_seqs,
      &mut self.indexed_segs,
      &mut self.index_del_cnt,
      shard_id,
      first_seq,
    );
  }

  fn insert(&mut self, shard_id: u64, seg: CachedWalSeg) {
    let first_seq = seg.first_seq;
    let byte_len = seg.byte_len;
    let key = (shard_id, first_seq);
    let had_existing = self.cache.peek(&key).is_some();
    let Self {
      cache,
      shard_seqs,
      indexed_segs,
      evict_cnt,
      index_del_cnt,
    } = self;
    let inserted = cache.insert_with(key, seg, byte_len, |&(evict_shard, evict_seq)| {
      *evict_cnt = evict_cnt.saturating_add(1);
      remove_indexed_seq(
        shard_seqs,
        indexed_segs,
        index_del_cnt,
        evict_shard,
        evict_seq,
      );
    });
    if !inserted {
      if had_existing {
        remove_indexed_seq(shard_seqs, indexed_segs, index_del_cnt, shard_id, first_seq);
      }
      return;
    }
    if shard_seqs.entry(shard_id).or_default().insert(first_seq) {
      *indexed_segs = indexed_segs.saturating_add(1);
    }
  }

  fn remove(&mut self, shard_id: u64, first_seq: u64) {
    let _ = self.cache.remove(&(shard_id, first_seq));
    self.remove_shard_seq(shard_id, first_seq);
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
      match self.cache.peek(&(shard_id, first_seq)) {
        None => self.remove_shard_seq(shard_id, first_seq),
        Some(seg) if seg.last_seq < cur_wm => self.remove(shard_id, first_seq),
        Some(_) => break,
      }
    }
  }

  fn evict_shard(&mut self, shard_id: u64) {
    let Some(seqs) = self.shard_seqs.remove(&shard_id) else {
      return;
    };
    for first_seq in seqs {
      let _ = self.cache.remove(&(shard_id, first_seq));
      self.indexed_segs = self.indexed_segs.saturating_sub(1);
      self.index_del_cnt = self.index_del_cnt.saturating_add(1);
    }
  }

  fn stats(&self) -> WalSegCacheStats {
    WalSegCacheStats {
      used_bytes: self.cache.used_byte(),
      max_bytes: self.cache.max_byte(),
      cached_segs: self.cache.len(),
      indexed_segs: self.indexed_segs,
      evict_cnt: self.evict_cnt,
      index_del_cnt: self.index_del_cnt,
    }
  }
}

fn remove_indexed_seq(
  shard_seqs: &mut HashMap<u64, BTreeSet<u64>>,
  indexed_segs: &mut usize,
  index_del_cnt: &mut u64,
  shard_id: u64,
  first_seq: u64,
) {
  let (removed, empty) = match shard_seqs.get_mut(&shard_id) {
    Some(seqs) => {
      let removed = seqs.remove(&first_seq);
      (removed, seqs.is_empty())
    }
    None => (false, false),
  };
  if empty {
    shard_seqs.remove(&shard_id);
  }
  if removed {
    *indexed_segs = indexed_segs.saturating_sub(1);
    *index_del_cnt = index_del_cnt.saturating_add(1);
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

  /// Inserts a synthetic empty segment; exposed for cache index regression tests.
  #[doc(hidden)]
  pub fn __insert_seg(&self, shard_id: u64, first_seq: u64, last_seq: u64, byte_len: usize) {
    self.insert(
      shard_id,
      CachedWalSeg {
        first_seq,
        last_seq,
        byte_len,
        record_li: Rc::from(Vec::<WalRecord>::new()),
      },
    );
  }

  /// Returns `true` while `(shard_id, first_seq)` is resident in the cache.
  #[doc(hidden)]
  #[must_use]
  pub fn __contains(&self, shard_id: u64, first_seq: u64) -> bool {
    self
      .inner
      .borrow()
      .cache
      .peek(&(shard_id, first_seq))
      .is_some()
  }

  /// Returns `true` while the per-shard index tracks `(shard_id, first_seq)`.
  #[doc(hidden)]
  #[must_use]
  pub fn __is_indexed(&self, shard_id: u64, first_seq: u64) -> bool {
    self
      .inner
      .borrow()
      .shard_seqs
      .get(&shard_id)
      .is_some_and(|seqs| seqs.contains(&first_seq))
  }

  /// Returns `true` when the indexed key set equals the resident cache key set.
  #[doc(hidden)]
  #[must_use]
  pub fn __index_matches_resident(&self) -> bool {
    let inner = self.inner.borrow();
    let mut tracked = 0_usize;
    for (&shard_id, seqs) in &inner.shard_seqs {
      for &first_seq in seqs {
        if inner.cache.peek(&(shard_id, first_seq)).is_none() {
          return false;
        }
        tracked = tracked.saturating_add(1);
      }
    }
    tracked == inner.indexed_segs && inner.indexed_segs == inner.cache.len()
  }

  /// Removes one tracked segment; exposed for cache index regression tests.
  #[doc(hidden)]
  pub fn __remove(&self, shard_id: u64, first_seq: u64) {
    self.remove(shard_id, first_seq);
  }

  /// Drops tracked segments below the retention watermark; exposed for cache index tests.
  #[doc(hidden)]
  pub fn __retain_since(&self, shard_id: u64, cur_wm: u64) {
    self.retain_since(shard_id, cur_wm);
  }

  /// Drops every tracked segment of a shard; exposed for cache index regression tests.
  #[doc(hidden)]
  pub fn __evict_shard(&self, shard_id: u64) {
    self.evict_shard(shard_id);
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
    self.inner.borrow_mut().get(shard_id, first_seq).cloned()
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
  pub sealed_seg_li: Rc<[(u64, ObjKey)]>,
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

fn sealed_index_snapshot(st: &mut LsmState) -> Rc<[(u64, ObjKey)]> {
  if let Some(snap) = st.sealed_wal_snapshot.as_ref() {
    return Rc::clone(snap);
  }
  let snap: Rc<[(u64, ObjKey)]> = if st.sealed_wal_index.is_empty() {
    Rc::from(Vec::new())
  } else {
    let mut items = Vec::with_capacity(st.sealed_wal_index.len());
    for (&seq, key) in &st.sealed_wal_index {
      items.push((seq, key.clone()));
    }
    Rc::from(items)
  };
  st.sealed_wal_snapshot = Some(Rc::clone(&snap));
  snap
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
      let mut edit = st.manifest_head.new_edit(self.inner.cfg.epoch.0)?;
      edit.low_watermark_seq = min_retained_seq;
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
      let page = checked_list_page(&self.inner.obj, &req).await?;
      for meta in page.item_li {
        let first_seq = parse_wal_seq(&prefix, meta.key.as_str())?;
        if first_seq >= wm {
          next_after_wm = Some(first_seq);
          break 'list;
        }
        candidate_li.push((first_seq, meta.key));
      }
      match page.next_cursor {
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
        if st.sealed_wal_index.remove(first_seq).is_some() {
          st.sealed_wal_snapshot = None;
        }
      }
    }
    Ok(deleted_cnt)
  }

  async fn segment_last_seq(&self, first_seq: u64, key: &ObjKey) -> LsmResult<Option<u64>> {
    // Always fetch and decode the authoritative boundary segment rather than trusting cached bounds.
    let obj_data = match self.inner.obj.get(key).await {
      Ok(d) => d,
      Err(ObjErr::NotFound) => {
        self.invalidate_missing_sealed_wal_key(first_seq);
        return Ok(None);
      }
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
      let pending = if st.pending_wal.is_empty() {
        Vec::new()
      } else {
        st.pending_wal.iter().map(|(rec, _)| rec.clone()).collect()
      };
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
    } else if wal_flushed_seq > 0
      || durable_wal_seq > 0
      || pending_li.first().is_some_and(|first| first.seq > 1)
    {
      has_prefix_gap = true;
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

  /// Derives a verified shard backup span from this live manifest and retained WAL window.
  pub(crate) async fn backup_span_meta_inner(
    &self,
    now_wall_ms: u64,
  ) -> LsmResult<ShardBackupSpanMeta> {
    let (manifest, durable_wal_seq) = {
      let st = self.inner.state.borrow();
      (
        st.manifest_head.to_manifest(st.level_view.export_sst_li()),
        st.durable_wal_seq,
      )
    };
    let replay_start = manifest.wal_replay_start_seq();
    let min_retained_seq = manifest.low_watermark_seq.max(1);
    if min_retained_seq > replay_start {
      return Err(LsmErr::Format(FormatErr::InvalidBlock(Box::from(
        "shard backup wal log gap between retained min seq and replay start",
      ))));
    }
    self
      .verify_wal_backup_coverage(replay_start, durable_wal_seq)
      .await?;
    let latest_min_retained = self
      .inner
      .state
      .borrow()
      .manifest_head
      .low_watermark_seq
      .max(1);
    Ok(manifest.backup_span_meta(min_retained_seq.max(latest_min_retained), now_wall_ms)?)
  }

  /// Verifies that live sealed WAL segments in `ObjStore` continuously cover
  /// `[replay_start, durable_wal_seq]` without missing, truncated, or gapped segments.
  pub(crate) async fn verify_wal_backup_coverage(
    &self,
    replay_start: u64,
    durable_wal_seq: u64,
  ) -> LsmResult<()> {
    let mut cursor_seq = replay_start.max(1);
    if cursor_seq > durable_wal_seq {
      return Ok(());
    }
    let prefix = wal_prefix(self.inner.cfg.shard_id);
    let mut start_after = cursor_seq
      .checked_sub(1)
      .filter(|&seq| seq > 0)
      .map(|seq| ListCursor::new(wal_key_str(self.inner.cfg.shard_id, seq)));

    loop {
      let req = ListPageReq {
        prefix: prefix.clone().into_boxed_str(),
        start_after,
        limit: WAL_LIST_PAGE_SIZE,
      };
      let page = checked_list_page(&self.inner.obj, &req).await?;
      for meta in page.item_li {
        let first_seq = parse_wal_seq(&prefix, meta.key.as_str())?;
        if first_seq > cursor_seq {
          return Err(LsmErr::Format(FormatErr::InvalidBlock(
            format!("shard backup wal gap: expected seq {cursor_seq}, found {first_seq}").into(),
          )));
        }
        let Some(rec_li) = self.read_wal_segment(first_seq, &meta.key).await? else {
          return Err(LsmErr::Format(FormatErr::InvalidBlock(
            format!("shard backup wal segment {first_seq} disappeared").into(),
          )));
        };
        let seg_last = rec_li.last().map_or(first_seq, |rec| rec.seq);
        if seg_last >= cursor_seq {
          cursor_seq = seg_last.saturating_add(1);
          if cursor_seq > durable_wal_seq {
            return Ok(());
          }
        }
      }
      match page.next_cursor {
        Some(next) => start_after = Some(next),
        None => break,
      }
    }

    Err(LsmErr::Format(FormatErr::InvalidBlock(
      format!("shard backup wal missing tail: expected seq {cursor_seq}..={durable_wal_seq}")
        .into(),
    )))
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

  async fn list_sealed_wal_keys(&self) -> LsmResult<Rc<[(u64, ObjKey)]>> {
    let mut last_discovered = Vec::new();
    for _ in 0..SEALED_WAL_SCAN_RETRY_LIMIT {
      let gen_before = {
        let mut st = self.inner.state.borrow_mut();
        if st.sealed_wal_seeded {
          return Ok(sealed_index_snapshot(&mut st));
        }
        st.wal_write_gen
      };
      let prefix = wal_prefix(self.inner.cfg.shard_id);
      let mut start_after = None;
      let mut discovered = Vec::new();
      loop {
        let req = ListPageReq {
          prefix: prefix.clone().into_boxed_str(),
          start_after,
          limit: WAL_LIST_PAGE_SIZE,
        };
        let page = checked_list_page(&self.inner.obj, &req).await?;
        for meta in page.item_li {
          let first_seq = parse_wal_seq(&prefix, meta.key.as_str())?;
          discovered.push((first_seq, meta.key));
        }
        match page.next_cursor {
          Some(next) => start_after = Some(next),
          None => break,
        }
      }

      let mut st = self.inner.state.borrow_mut();
      if st.sealed_wal_seeded {
        return Ok(sealed_index_snapshot(&mut st));
      }
      if st.wal_write_gen == gen_before {
        for (first_seq, key) in discovered {
          st.sealed_wal_index.insert(first_seq, key);
        }
        st.sealed_wal_snapshot = None;
        st.sealed_wal_seeded = true;
        return Ok(sealed_index_snapshot(&mut st));
      }
      last_discovered = discovered;
    }
    last_discovered.sort_by_key(|entry| entry.0);
    Ok(Rc::from(last_discovered))
  }

  fn invalidate_missing_sealed_wal_key(&self, first_seq: u64) {
    let mut st = self.inner.state.borrow_mut();
    if st.sealed_wal_index.remove(&first_seq).is_some() {
      st.sealed_wal_snapshot = None;
      // Force one full re-list next time so stale keys never hide later segments.
      st.sealed_wal_seeded = false;
    }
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
      Err(ObjErr::NotFound) => {
        self.invalidate_missing_sealed_wal_key(first_seq);
        return Ok(None);
      }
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
    if !st.closed && st.wal_write_gen == gen_before {
      st.wal_seg_cache.insert(shard_id, seg.clone());
    }
    Ok(Some(seg))
  }
}
