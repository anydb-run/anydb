//! Persistent and in-memory WAL segment reader for CDC and retention watermark enforcement.

use std::{collections::VecDeque, rc::Rc};

use anydb_kv_format::{FormatErr, WalRecord, decode_wal_stream};
use anydb_spi_cache::BlockCache;
use anydb_spi_obj::{ListCursor, ListPageReq, ObjErr, ObjKey, ObjStore};

use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::{WAL_LIST_PAGE_SIZE, map_obj_err, parse_wal_seq, wal_prefix, wal_tail_key},
  persist::publish_manifest_cas,
};

pub(crate) const MAX_CACHED_WAL_SEGS: usize = 64;

#[derive(Clone)]
pub(crate) struct CachedWalSeg {
  pub(crate) first_seq: u64,
  pub(crate) last_seq: u64,
  pub(crate) record_li: Vec<WalRecord>,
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

/// Ordered snapshot of retained WAL records (persisted segments, tail, and unpersisted pending).
#[derive(Debug, Clone)]
pub struct WalReadWindow {
  /// Effective lowest sequence in the retention window (`low_watermark_seq.max(1)`).
  pub min_retained_seq: u64,
  /// Persisted `Manifest.low_watermark_seq`.
  pub low_watermark_seq: u64,
  /// Highest WAL sequence confirmed durable in `ObjStore` at read time.
  pub durable_wal_seq: u64,
  /// `true` when records before the first returned record are missing or evicted.
  pub has_prefix_gap: bool,
  /// Ordered WAL records with `seq >= min_retained_seq`.
  pub record_li: Vec<WalRecord>,
}

impl<O: ObjStore, D, C> LsmEngine<O, D, C> {
  /// Persists `Manifest.low_watermark_seq >= min_retained_seq` without deleting segments.
  pub async fn advance_low_watermark(&self, min_retained_seq: u64) -> LsmResult<u64> {
    let _flush_guard = self.inner.flush_gate.acquire().await;
    let (candidate, manifest_bytes, expected_ver, cur_wm) = {
      let st = self.inner.state.borrow();
      if min_retained_seq <= st.manifest.low_watermark_seq {
        return Ok(st.manifest.low_watermark_seq);
      }
      let mut candidate = (*st.manifest).clone();
      candidate.low_watermark_seq = min_retained_seq;
      candidate.epoch = self.inner.cfg.epoch.0;
      let bytes = anydb_kv_format::try_encode_manifest(&candidate)?;
      (candidate, bytes, st.manifest_obj_ver, min_retained_seq)
    };
    let ver = publish_manifest_cas(
      &self.inner.obj,
      &self.inner.cfg,
      candidate.next_sst_id,
      &manifest_bytes,
      expected_ver,
    )
    .await?;
    let mut st = self.inner.state.borrow_mut();
    st.manifest = Rc::new(candidate);
    st.manifest_obj_ver = Some(ver);
    st.wal_seg_cache.retain(|seg| seg.last_seq >= cur_wm);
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
    for (first_seq, key) in candidate_li {
      let last_seq = self.segment_last_seq(first_seq, &key).await?;
      if let Some(last) = last_seq
        && last < wm
        && self.inner.obj.delete(&key).await.map_err(map_obj_err)?
      {
        deleted_cnt = deleted_cnt.saturating_add(1);
      }
    }
    Ok(deleted_cnt)
  }

  async fn segment_last_seq(&self, first_seq: u64, key: &ObjKey) -> LsmResult<Option<u64>> {
    if let Some(cached) = self
      .inner
      .state
      .borrow()
      .wal_seg_cache
      .iter()
      .find(|s| s.first_seq == first_seq)
    {
      return Ok(Some(cached.last_seq));
    }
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
      let pending: Vec<WalRecord> = st
        .pending_wal
        .iter()
        .map(|(rec, _)| rec.clone())
        .collect();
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
  ) -> LsmResult<Option<Vec<WalRecord>>> {
    let Some(seg) = self.load_or_cache_wal_seg(first_seq, key).await? else {
      return Ok(None);
    };
    let mut expected_in_seg = first_seq;
    for rec in &seg.record_li {
      if rec.seq != expected_in_seg {
        return Err(LsmErr::WalSequence {
          expected: expected_in_seg,
          actual: rec.seq,
        });
      }
      expected_in_seg = expected_in_seg.saturating_add(1);
    }
    Ok(Some(seg.record_li))
  }

  /// Reads unsealed `wal_tail/{tail_seq:020}` records if present in `ObjStore`.
  pub async fn read_wal_tail(&self, tail_seq: u64) -> LsmResult<Vec<WalRecord>> {
    let tail_key = wal_tail_key(self.inner.cfg.shard_id, tail_seq)?;
    match self.inner.obj.get(&tail_key).await {
      Ok(obj_data) => {
        let recovered = decode_wal_stream(&obj_data.data)?;
        let mut expected = tail_seq;
        for rec in &recovered.record_li {
          if rec.seq != expected {
            return Err(LsmErr::WalSequence {
              expected,
              actual: rec.seq,
            });
          }
          expected = expected.saturating_add(1);
        }
        Ok(recovered.record_li)
      }
      Err(ObjErr::NotFound) => Ok(Vec::new()),
      Err(e) => Err(map_obj_err(e)),
    }
  }

  /// Reads contiguous retained WAL records starting at `max(min_from_seq, low_watermark_seq, 1)`.
  pub async fn read_wal_window(&self, min_from_seq: u64) -> LsmResult<WalReadWindow> {
    let (low_watermark_seq, wal_flushed_seq, durable_wal_seq, pending_snapshot) = {
      let st = self.inner.state.borrow();
      let pending: Vec<WalRecord> = st
        .pending_wal
        .iter()
        .map(|(rec, _)| rec.clone())
        .collect();
      (
        st.manifest.low_watermark_seq,
        st.manifest.wal_flushed_seq,
        st.durable_wal_seq,
        pending,
      )
    };
    let min_retained_seq = low_watermark_seq.max(1);
    let target_seq = min_from_seq.max(min_retained_seq);
    let seg_keys = self.list_sealed_wal_keys().await?;

    let mut has_prefix_gap = low_watermark_seq > 1;
    if let Some(&(first_seq, _)) = seg_keys.first() {
      if first_seq > 1 {
        has_prefix_gap = true;
      }
    } else if wal_flushed_seq > 0 {
      has_prefix_gap = true;
    } else if let Some(first_pending) = pending_snapshot.first()
      && first_pending.seq > 1
    {
      let tail_1 = wal_tail_key(self.inner.cfg.shard_id, 1)?;
      match self.inner.obj.head(&tail_1).await {
        Ok(_) => {}
        Err(ObjErr::NotFound) => has_prefix_gap = true,
        Err(e) => return Err(map_obj_err(e)),
      }
    }

    let mut record_li = Vec::new();
    let mut last_seen_seq: Option<u64> = None;

    if !seg_keys.is_empty() {
      let start_idx = seg_keys
        .partition_point(|(first_seq, _)| *first_seq <= target_seq)
        .saturating_sub(1);

      for &(first_seq, ref key) in &seg_keys[start_idx..] {
        let Some(seg) = self.load_or_cache_wal_seg(first_seq, key).await? else {
          has_prefix_gap = true;
          continue;
        };
        if let Some(prev) = last_seen_seq {
          let expected = prev.saturating_add(1);
          if first_seq > expected {
            let cur_wm = self.inner.state.borrow().manifest.low_watermark_seq;
            if first_seq <= cur_wm.max(1) {
              has_prefix_gap = true;
            } else {
              return Err(LsmErr::WalSequence {
                expected,
                actual: first_seq,
              });
            }
          }
        }
        let mut expected_in_seg = first_seq;
        for rec in &seg.record_li {
          if rec.seq != expected_in_seg {
            return Err(LsmErr::WalSequence {
              expected: expected_in_seg,
              actual: rec.seq,
            });
          }
          expected_in_seg = expected_in_seg.saturating_add(1);
          if rec.seq >= target_seq && last_seen_seq.is_none_or(|prev| rec.seq > prev) {
            record_li.push(rec.clone());
            last_seen_seq = Some(rec.seq);
          } else if rec.seq < target_seq {
            last_seen_seq = Some(last_seen_seq.map_or(rec.seq, |prev| prev.max(rec.seq)));
          }
        }
      }
    }

    let tail_seq = last_seen_seq.map_or(target_seq, |s| s.saturating_add(1));
    let tail_key = wal_tail_key(self.inner.cfg.shard_id, tail_seq)?;
    match self.inner.obj.get(&tail_key).await {
      Ok(obj_data) => {
        let recovered = decode_wal_stream(&obj_data.data)?;
        let mut expected = tail_seq;
        for rec in recovered.record_li {
          if rec.seq != expected {
            return Err(LsmErr::WalSequence {
              expected,
              actual: rec.seq,
            });
          }
          expected = expected.saturating_add(1);
          if rec.seq >= target_seq && last_seen_seq.is_none_or(|prev| rec.seq > prev) {
            record_li.push(rec);
            last_seen_seq = Some(expected.saturating_sub(1));
          }
        }
      }
      Err(ObjErr::NotFound) => {}
      Err(e) => return Err(map_obj_err(e)),
    }

    for rec in pending_snapshot {
      if rec.seq >= target_seq && last_seen_seq.is_none_or(|prev| rec.seq > prev) {
        last_seen_seq = Some(rec.seq);
        record_li.push(rec);
      }
    }

    Ok(WalReadWindow {
      min_retained_seq,
      low_watermark_seq,
      durable_wal_seq,
      has_prefix_gap,
      record_li,
    })
  }

  async fn list_sealed_wal_keys(&self) -> LsmResult<Vec<(u64, ObjKey)>> {
    let prefix = wal_prefix(self.inner.cfg.shard_id);
    let mut start_after: Option<ListCursor> = None;
    let mut out = Vec::new();
    loop {
      let req = ListPageReq {
        prefix: prefix.clone().into_boxed_str(),
        start_after,
        limit: WAL_LIST_PAGE_SIZE,
      };
      let page = self.inner.obj.list_page(&req).await.map_err(map_obj_err)?;
      for meta in page.item_li {
        let first_seq = parse_wal_seq(&prefix, meta.key.as_str())?;
        out.push((first_seq, meta.key));
      }
      if !page.truncated {
        break;
      }
      let Some(next) = page.next_cursor else {
        break;
      };
      start_after = Some(next);
    }
    Ok(out)
  }

  async fn load_or_cache_wal_seg(
    &self,
    first_seq: u64,
    key: &ObjKey,
  ) -> LsmResult<Option<CachedWalSeg>> {
    if let Some(cached) = self
      .inner
      .state
      .borrow()
      .wal_seg_cache
      .iter()
      .find(|s| s.first_seq == first_seq)
    {
      return Ok(Some(cached.clone()));
    }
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
    let seg = CachedWalSeg {
      first_seq,
      last_seq,
      record_li: recovered.record_li,
    };
    let mut st = self.inner.state.borrow_mut();
    push_cached_wal_seg(&mut st.wal_seg_cache, seg.clone());
    Ok(Some(seg))
  }
}

fn push_cached_wal_seg(cache: &mut VecDeque<CachedWalSeg>, seg: CachedWalSeg) {
  if cache.iter().any(|s| s.first_seq == seg.first_seq) {
    return;
  }
  while cache.len() >= MAX_CACHED_WAL_SEGS {
    cache.pop_front();
  }
  cache.push_back(seg);
}
