//! Persistent and in-memory WAL segment reader for CDC and retention watermark enforcement.

use std::{collections::VecDeque, rc::Rc};

use anydb_kv_format::{FormatErr, VersionEdit, WalRecord, decode_wal_stream};
use anydb_spi_cache::BlockCache;
use anydb_spi_obj::{ListCursor, ListPageReq, ObjErr, ObjKey, ObjStore};
use ihash::HashMap;

use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::{WAL_LIST_PAGE_SIZE, map_obj_err, parse_wal_seq, wal_prefix, wal_tail_key},
};

const MAX_CACHED_WAL_SEGS: usize = 64;
const MAX_CACHED_WAL_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone)]
pub(crate) struct CachedWalSeg {
  pub(crate) first_seq: u64,
  pub(crate) last_seq: u64,
  pub(crate) byte_len: usize,
  pub(crate) record_li: Rc<[WalRecord]>,
}

/// Bounded `O(1)` lookup WAL segment cache capped by both segment count and total byte budget.
#[derive(Default)]
pub(crate) struct WalSegCache {
  map: HashMap<u64, CachedWalSeg>,
  order: VecDeque<u64>,
  total_bytes: usize,
}

impl WalSegCache {
  pub(crate) fn new() -> Self {
    Self::default()
  }

  fn get(&self, first_seq: u64) -> Option<&CachedWalSeg> {
    self.map.get(&first_seq)
  }

  fn insert(&mut self, seg: CachedWalSeg) {
    self.remove(seg.first_seq);
    if seg.byte_len > MAX_CACHED_WAL_BYTES {
      return;
    }
    while (self.map.len() >= MAX_CACHED_WAL_SEGS
      || self.total_bytes.saturating_add(seg.byte_len) > MAX_CACHED_WAL_BYTES)
      && let Some(oldest_seq) = self.order.pop_front()
    {
      if let Some(removed) = self.map.remove(&oldest_seq) {
        self.total_bytes = self.total_bytes.saturating_sub(removed.byte_len);
      }
    }
    self.total_bytes = self.total_bytes.saturating_add(seg.byte_len);
    self.order.push_back(seg.first_seq);
    self.map.insert(seg.first_seq, seg);
  }

  pub(crate) fn remove(&mut self, first_seq: u64) {
    if let Some(removed) = self.map.remove(&first_seq) {
      self.total_bytes = self.total_bytes.saturating_sub(removed.byte_len);
      self.order.retain(|&s| s != first_seq);
    }
  }

  fn retain_since(&mut self, cur_wm: u64) {
    let mut kept_bytes = 0_usize;
    self.map.retain(|_, seg| {
      let keep = seg.last_seq >= cur_wm;
      if keep {
        kept_bytes = kept_bytes.saturating_add(seg.byte_len);
      }
      keep
    });
    self.total_bytes = kept_bytes;
    let map = &self.map;
    self.order.retain(|seq| map.contains_key(seq));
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
  /// Persists `Manifest.low_watermark_seq >= min_retained_seq` without deleting segments.
  pub async fn advance_low_watermark(&self, min_retained_seq: u64) -> LsmResult<u64> {
    let _flush_guard = self.inner.flush_gate.lock().await;
    let (edit, cur_wm) = {
      let st = self.inner.state.borrow();
      if min_retained_seq <= st.manifest.low_watermark_seq {
        return Ok(st.manifest.low_watermark_seq);
      }
      let edit = VersionEdit {
        shard_id: st.manifest.shard_id,
        edit_seq: st.manifest.edit_seq.saturating_add(1),
        epoch: self.inner.cfg.epoch.0,
        next_sst_id: st.manifest.next_sst_id,
        wal_flushed_seq: st.manifest.wal_flushed_seq,
        low_watermark_seq: min_retained_seq,
        add_sst_li: Vec::new(),
        del_sst_id_li: Vec::new(),
      };
      (edit, min_retained_seq)
    };
    let _ = self.commit_version_edit_locked(edit).await?;
    let mut st = self.inner.state.borrow_mut();
    st.wal_seg_cache.retain_since(cur_wm);
    st.wal_write_gen = st.wal_write_gen.saturating_add(1);
    Ok(cur_wm)
  }

  /// Advances `Manifest.low_watermark_seq` to `min_retained_seq` (flushing memtables first if
  /// needed) and deletes sealed WAL segments whose records all precede `min_retained_seq`.
  pub async fn truncate_wal_before(&self, min_retained_seq: u64) -> LsmResult<u64>
  where
    C: BlockCache,
  {
    let needs_flush = {
      let st = self.inner.state.borrow();
      min_retained_seq > st.manifest.wal_flushed_seq.saturating_add(1)
    };
    if needs_flush {
      let _ = self.flush_wal().await?;
      while self.flush().await?.is_some() {}
    }

    let effective_min = {
      let st = self.inner.state.borrow();
      min_retained_seq.min(st.manifest.wal_flushed_seq.saturating_add(1))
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
      if !page.truncated {
        break;
      }
      let Some(next) = page.next_cursor else {
        break;
      };
      start_after = Some(next);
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
      if fully_below_wm && self.inner.obj.delete(key).await.map_err(map_obj_err)? {
        deleted_cnt = deleted_cnt.saturating_add(1);
        let mut st = self.inner.state.borrow_mut();
        st.wal_seg_cache.remove(*first_seq);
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
        st.manifest.low_watermark_seq,
        st.manifest.wal_flushed_seq,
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
      if !page.truncated {
        break;
      }
      let Some(next) = page.next_cursor else {
        break;
      };
      start_after = Some(next);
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
    let gen_before = {
      let st = self.inner.state.borrow();
      if let Some(cached) = st.wal_seg_cache.get(first_seq) {
        return Ok(Some(cached.clone()));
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
    let mut st = self.inner.state.borrow_mut();
    if st.wal_write_gen == gen_before {
      st.wal_seg_cache.insert(seg.clone());
    }
    Ok(Some(seg))
  }
}
