//! Snapshot reads layered over the write buffer and flushed chunks.

use std::time::Instant;

use hipstr::LocalHipStr;
use ihash::HashSet;

use super::{MutOp, MutationEntry, TiKvTxn};
use crate::{
  backend::{BufferGetReq, GetReq, KvClient, ScanReq},
  error::{KvError, KvResult},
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
    // Flushed writes are invisible at `start_ts`, so a scan would hide them.
    if self.state.is_flushed() {
      return Err(KvError::RegionError("scan after flush unsupported"));
    }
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
    let fetch_limit = limit.saturating_add(u32::try_from(overlay_li.len()).unwrap_or(0));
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
      request_source: self
        .request_source
        .clone()
        .unwrap_or_else(|| LocalHipStr::from("external")),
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
    if overlay_li.is_empty() {
      return Ok(pair_li);
    }
    let touched: HashSet<&[u8]> = overlay_li
      .iter()
      .map(|entry| entry.key.as_slice())
      .collect();
    pair_li.retain(|(key, _)| !touched.contains(key.as_slice()));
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
    pair_li.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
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
