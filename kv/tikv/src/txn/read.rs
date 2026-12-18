//! Snapshot reads layered over the write buffer and flushed chunks.

use std::time::Instant;

use hipstr::LocalHipStr;
use ihash::HashSet;

use super::{MutOp, MutationEntry, TiKvTxn};
use crate::{
  backend::{BufferGetReq, GetReq, KvClient, ScanReq, bound_scan_byte},
  error::KvResult,
};

/// A page of scanned logical rows.
pub(super) type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

impl<C: KvClient + Clone + 'static> TiKvTxn<C> {
  /// Reads one key, layering the write buffer and flushed chunk over the snapshot.
  pub async fn get(&self, key: &[u8]) -> KvResult<Option<Vec<u8>>> {
    self.settle_flush().await?;
    // Only a value mutation short-circuits the read. A buffered lock carries no
    // value, so the snapshot value underneath it must stay visible.
    if let Some(value) = self
      .state
      .latest_buffered(key)
      .and_then(MutationEntry::read_value)
    {
      return Ok(value);
    }
    if self.state.is_flushed_key(key) {
      let mut value_li = self
        .client
        .buffer_get(BufferGetReq {
          key_li: vec![key.to_vec()],
          start_ts: self.state.start_ts,
          budget: self.budget,
          now: Instant::now(),
          request_source: self.request_source.clone(),
        })
        .await?;
      return Ok(value_li.pop().flatten());
    }
    let req = GetReq {
      key_li: vec![key.to_vec()],
      ts: self.state.start_ts,
      mode: self.state.read_mode,
      budget: self.budget,
      now: Instant::now(),
      request_source: self.request_source.clone(),
    };
    // The caller selected the read mode; an unready replica or a failed
    // `RcCheckTs` probe is reported unchanged instead of being retried on the
    // leader behind the caller's back.
    let mut value_li = self.client.get(req).await?;
    Ok(value_li.pop().flatten())
  }

  /// Reads a batch of keys, layering the write buffer and flushed chunk.
  pub async fn batch_get(&self, key_li: &[Vec<u8>]) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.settle_flush().await?;
    let mut out: Vec<Option<Vec<u8>>> = vec![None; key_li.len()];
    let mut fetch_li = Vec::with_capacity(key_li.len());
    let mut fetch_pos_li = Vec::with_capacity(key_li.len());
    let mut flushed_li = Vec::with_capacity(key_li.len());
    let mut flushed_pos_li = Vec::with_capacity(key_li.len());
    for (position, key) in key_li.iter().enumerate() {
      match self
        .state
        .latest_buffered(key)
        .and_then(MutationEntry::read_value)
      {
        Some(value) => out[position] = value,
        // A lock-only mutation stores no value; read through to the snapshot.
        None => {
          if self.state.is_flushed_key(key) {
            flushed_li.push(key.clone());
            flushed_pos_li.push(position);
          } else {
            fetch_li.push(key.clone());
            fetch_pos_li.push(position);
          }
        }
      }
    }
    if !fetch_li.is_empty() {
      let req = GetReq {
        key_li: fetch_li,
        ts: self.state.start_ts,
        mode: self.state.read_mode,
        budget: self.budget,
        now: Instant::now(),
        request_source: self.request_source.clone(),
      };
      // An unready replica stays an error: retrying on the leader here would
      // silently weaken the consistency level the caller asked for.
      let value_li = self.client.get(req).await?;
      for (position, value) in fetch_pos_li.into_iter().zip(value_li) {
        if let Some(slot) = out.get_mut(position) {
          *slot = value;
        }
      }
    }
    if !flushed_li.is_empty() {
      let value_li = self
        .client
        .buffer_get(BufferGetReq {
          key_li: flushed_li,
          start_ts: self.state.start_ts,
          budget: self.budget,
          now: Instant::now(),
          request_source: self.request_source.clone(),
        })
        .await?;
      for (position, value) in flushed_pos_li.into_iter().zip(value_li) {
        if let Some(slot) = out.get_mut(position) {
          *slot = value;
        }
      }
    }
    Ok(out)
  }

  /// Scans one logical range at the transaction snapshot.
  pub async fn scan(&self, begin: &[u8], end: &[u8], limit: u32) -> KvResult<PairLi> {
    self.scan_dir(begin, end, limit, false).await
  }

  /// Scans one logical range in descending key order at the transaction snapshot.
  pub async fn scan_reverse(&self, begin: &[u8], end: &[u8], limit: u32) -> KvResult<PairLi> {
    self.scan_dir(begin, end, limit, true).await
  }

  /// Scans one logical range whose rows carry at most `byte_max` bytes.
  ///
  /// Zero `byte_max` disables the cap.
  pub async fn scan_byte(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    byte_max: usize,
  ) -> KvResult<PairLi> {
    if byte_max == 0 {
      return self.scan_dir(begin, end, limit, false).await;
    }
    self.scan_byte_inner(begin, end, limit, byte_max).await
  }

  async fn scan_byte_inner(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    byte_max: usize,
  ) -> KvResult<PairLi> {
    if limit == 0 || (!end.is_empty() && begin >= end) {
      return Ok(Vec::new());
    }
    self.settle_flush().await?;
    let mut overlay_li: Vec<&MutationEntry> = self
      .state
      .buffer
      .iter()
      .filter(|entry| {
        entry.key.as_slice() >= begin
          && (end.is_empty() || entry.key.as_slice() < end)
          && matches!(entry.op, MutOp::Put | MutOp::Delete)
      })
      .collect();
    overlay_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    let mut flushed_li: Vec<&[u8]> = if self.state.is_flushed() {
      self
        .state
        .flushed_key_li()
        .iter()
        .filter(|key| key.as_slice() >= begin && (end.is_empty() || key.as_slice() < end))
        .map(Vec::as_slice)
        .collect()
    } else {
      Vec::new()
    };
    flushed_li.sort_unstable();
    let request_source = match self.request_source.as_ref() {
      Some(source) => source.clone(),
      None => LocalHipStr::from("external"),
    };
    let not_fill_cache = self
      .request_source
      .as_ref()
      .is_some_and(|source| source.as_str() == "internal_valkey_gc");
    let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
    let mut cursor = begin.to_vec();
    let mut overlay_pos = 0_usize;
    let mut flushed_pos = 0_usize;
    loop {
      while overlay_pos < overlay_li.len()
        && overlay_li[overlay_pos].key.as_slice() < cursor.as_slice()
      {
        overlay_pos += 1;
      }
      while flushed_pos < flushed_li.len() && flushed_li[flushed_pos] < cursor.as_slice() {
        flushed_pos += 1;
      }
      let rem_overlay = &overlay_li[overlay_pos..];
      let rem_flushed = &flushed_li[flushed_pos..];
      let fetch_limit = u32::try_from(rem_overlay.len().saturating_add(rem_flushed.len()))
        .map_or(u32::MAX, |cnt| limit.saturating_add(cnt));
      let req = ScanReq {
        begin: cursor.clone(),
        end: end.to_vec(),
        limit: fetch_limit,
        ts: self.state.start_ts,
        mode: self.state.read_mode,
        busy_threshold_ms: 0,
        not_fill_cache,
        request_source: request_source.clone(),
        budget: self.budget,
        now: Instant::now(),
      };
      let mut pair_li = self.client.scan_byte(req, byte_max).await?;
      let last_remote_key = pair_li.last().map(|(key, _)| key.clone());
      // When the backend stops before `end` due to `byte_max` or `fetch_limit`,
      // only local mutations at or below `last_remote_key` may enter this page;
      // otherwise a trailing small `Put` would advance the caller's cursor past
      // unscanned remote rows.
      let (overlay_slice, flushed_slice) = match last_remote_key.as_deref() {
        Some(last_key) => {
          let overlay_end = rem_overlay.partition_point(|entry| entry.key.as_slice() <= last_key);
          let flushed_end = rem_flushed.partition_point(|key| *key <= last_key);
          (&rem_overlay[..overlay_end], &rem_flushed[..flushed_end])
        }
        None => (rem_overlay, rem_flushed),
      };
      let overlay_touched: HashSet<&[u8]> = overlay_slice
        .iter()
        .map(|entry| entry.key.as_slice())
        .collect();
      if !flushed_slice.is_empty() {
        let flushed_touched: HashSet<&[u8]> = flushed_slice.iter().copied().collect();
        pair_li.retain(|(key, _)| {
          !flushed_touched.contains(key.as_slice()) && !overlay_touched.contains(key.as_slice())
        });
        let flushed_key_li: Vec<Vec<u8>> = flushed_slice.iter().map(|key| key.to_vec()).collect();
        let value_li = self
          .client
          .buffer_get(BufferGetReq {
            key_li: flushed_key_li,
            start_ts: self.state.start_ts,
            budget: self.budget,
            now: Instant::now(),
            request_source: self.request_source.clone(),
          })
          .await?;
        for (&key, value) in flushed_slice.iter().zip(value_li) {
          if !overlay_touched.contains(key)
            && let Some(value) = value
          {
            pair_li.push((key.to_vec(), value));
          }
        }
      } else if !overlay_touched.is_empty() {
        pair_li.retain(|(key, _)| !overlay_touched.contains(key.as_slice()));
      }
      for &entry in overlay_slice {
        if entry.op == MutOp::Put {
          pair_li.push((entry.key.clone(), entry.value.clone()));
        }
      }
      pair_li.sort_by(|left, right| left.0.cmp(&right.0));
      let keep_n = limit_usize.min(pair_li.len());
      pair_li.truncate(keep_n);
      pair_li = bound_scan_byte(pair_li, byte_max);
      if !pair_li.is_empty() {
        return Ok(pair_li);
      }
      let Some(mut next) = last_remote_key else {
        return Ok(Vec::new());
      };
      // Local deletes emptied this remote page while remote keys may remain past
      // `next`; advance past `next` so the caller does not mistake an empty page
      // for EOF.
      next.push(0);
      if !end.is_empty() && next.as_slice() >= end {
        return Ok(Vec::new());
      }
      cursor = next;
    }
  }

  async fn scan_dir(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    reverse: bool,
  ) -> KvResult<PairLi> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    self.settle_flush().await?;
    // Read-your-writes: layer the buffer; an empty `end` is unbounded.
    let overlay_li: Vec<&MutationEntry> = self
      .state
      .buffer
      .iter()
      .filter(|entry| {
        entry.key.as_slice() >= begin
          && (end.is_empty() || entry.key.as_slice() < end)
          && matches!(entry.op, MutOp::Put | MutOp::Delete)
      })
      .collect();
    // Flushed writes are invisible at `start_ts`, so their keys are replaced
    // through `buffer_get` after the snapshot scan. A flushed delete has no
    // buffered value and removes the snapshot row instead.
    let flushed_li: Vec<Vec<u8>> = if self.state.is_flushed() {
      self
        .state
        .flushed_key_li()
        .iter()
        .filter(|key| key.as_slice() >= begin && (end.is_empty() || key.as_slice() < end))
        .cloned()
        .collect()
    } else {
      Vec::new()
    };
    let fetch_limit = u32::try_from(overlay_li.len().saturating_add(flushed_li.len()))
      .map_or(u32::MAX, |cnt| limit.saturating_add(cnt));
    let req = ScanReq {
      begin: begin.to_vec(),
      end: end.to_vec(),
      limit: fetch_limit,
      ts: self.state.start_ts,
      mode: self.state.read_mode,
      busy_threshold_ms: 0,
      // A background GC sweep must not evict live user rows from the block
      // cache; every foreground scan keeps filling it.
      not_fill_cache: self
        .request_source
        .as_ref()
        .is_some_and(|source| source.as_str() == "internal_valkey_gc"),
      request_source: match self.request_source.as_ref() {
        Some(source) => source.clone(),
        None => LocalHipStr::from("external"),
      },
      budget: self.budget,
      now: Instant::now(),
    };
    // The scan keeps the requested routing mode: a replica that is not ready
    // surfaces its error instead of being replaced by a leader scan.
    let mut pair_li = if reverse {
      self.client.scan_reverse(req).await?
    } else {
      self.client.scan(req).await?
    };
    let overlay_touched: HashSet<&[u8]> = overlay_li
      .iter()
      .map(|entry| entry.key.as_slice())
      .collect();
    if !flushed_li.is_empty() {
      let flushed_touched: HashSet<&[u8]> = flushed_li.iter().map(Vec::as_slice).collect();
      pair_li.retain(|(key, _)| {
        !flushed_touched.contains(key.as_slice()) && !overlay_touched.contains(key.as_slice())
      });
      let value_li = self
        .client
        .buffer_get(BufferGetReq {
          key_li: flushed_li.clone(),
          start_ts: self.state.start_ts,
          budget: self.budget,
          now: Instant::now(),
          request_source: self.request_source.clone(),
        })
        .await?;
      for (key, value) in flushed_li.into_iter().zip(value_li) {
        if !overlay_touched.contains(key.as_slice())
          && let Some(value) = value
        {
          pair_li.push((key, value));
        }
      }
    } else {
      pair_li.retain(|(key, _)| !overlay_touched.contains(key.as_slice()));
    }
    for &entry in &overlay_li {
      if entry.op == MutOp::Put {
        pair_li.push((entry.key.clone(), entry.value.clone()));
      }
    }
    if reverse {
      pair_li.sort_by(|left, right| right.0.cmp(&left.0));
    } else {
      pair_li.sort_by(|left, right| left.0.cmp(&right.0));
    }
    let limit_usize = usize::try_from(limit).map_or(pair_li.len(), |cnt| cnt.min(pair_li.len()));
    pair_li.truncate(limit_usize);
    Ok(pair_li)
  }

  /// Reads values already flushed by this transaction.
  pub async fn buffer_batch_get(&self, key_li: &[Vec<u8>]) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.settle_flush().await?;
    self
      .client
      .buffer_get(BufferGetReq {
        key_li: key_li.to_vec(),
        start_ts: self.state.start_ts,
        budget: self.budget,
        now: Instant::now(),
        request_source: self.request_source.clone(),
      })
      .await
  }
}
