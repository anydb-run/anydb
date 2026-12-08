//! Snapshot reads layered over the write buffer and flushed chunks.

use std::time::Instant;

use hipstr::LocalHipStr;
use ihash::HashSet;

use super::{MutOp, MutationEntry, ReadMode, TiKvTxn};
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
    if let Some(entry) = self.state.latest_buffered(key) {
      return Ok(entry.write_value());
    }
    if self.state.flushed && self.state.flushed_key_li.contains(key) {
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
    match self.client.get(req).await {
      // A follower that is not ready falls back to the leader. Rebuilding the
      // one-key request avoids cloning it on every read.
      Err(KvError::DataNotReady) if self.state.read_mode != ReadMode::Leader => {
        let leader = GetReq {
          key_li: vec![key.to_vec()],
          ts: self.state.start_ts,
          mode: ReadMode::Leader,
          budget: self.budget,
          now: Instant::now(),
          request_source: self.request_source.clone(),
        };
        let mut value_li = self.client.get(leader).await?;
        Ok(value_li.pop().flatten())
      }
      Ok(mut value_li) => Ok(value_li.pop().flatten()),
      Err(err) => Err(err),
    }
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
      if let Some(entry) = self.state.latest_buffered(key) {
        out[position] = entry.write_value();
      } else if self.state.flushed && self.state.flushed_key_li.contains(key.as_slice()) {
        flushed_li.push(key.clone());
        flushed_pos_li.push(position);
      } else {
        fetch_li.push(key.clone());
        fetch_pos_li.push(position);
      }
    }
    if !fetch_li.is_empty() {
      // Only a follower read needs the keys after the first attempt; the
      // leader fast path moves them without a defensive copy.
      let leader_fallback = (self.state.read_mode != ReadMode::Leader).then(|| fetch_li.clone());
      let req = GetReq {
        key_li: fetch_li,
        ts: self.state.start_ts,
        mode: self.state.read_mode,
        budget: self.budget,
        now: Instant::now(),
        request_source: self.request_source.clone(),
      };
      let value_li = match self.client.get(req).await {
        Err(KvError::DataNotReady) if self.state.read_mode != ReadMode::Leader => {
          self
            .client
            .get(GetReq {
              key_li: leader_fallback.unwrap_or_default(),
              ts: self.state.start_ts,
              mode: ReadMode::Leader,
              budget: self.budget,
              now: Instant::now(),
              request_source: self.request_source.clone(),
            })
            .await?
        }
        other => other?,
      };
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
    if self.state.flushed {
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
      not_fill_cache: false,
      request_source: self
        .request_source
        .clone()
        .unwrap_or_else(|| LocalHipStr::from("external")),
      budget: self.budget,
      now: Instant::now(),
    };
    // Only a follower read needs a second copy for the leader fallback.
    let fallback = (self.state.read_mode != ReadMode::Leader).then(|| req.clone());
    let result = if reverse {
      self.client.scan_reverse(req).await
    } else {
      self.client.scan(req).await
    };
    let mut pair_li = match result {
      Err(KvError::DataNotReady) if self.state.read_mode != ReadMode::Leader => {
        let Some(mut leader) = fallback else {
          return Err(KvError::DataNotReady);
        };
        leader.mode = ReadMode::Leader;
        if reverse {
          self.client.scan_reverse(leader).await?
        } else {
          self.client.scan(leader).await?
        }
      }
      other => other?,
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
