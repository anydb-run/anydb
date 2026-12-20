//! Snapshot reads layered over the write buffer and flushed chunks.

use core::cmp::Ordering;
use std::{collections::VecDeque, time::Instant};

use anydb_base::next_key;
use hipstr::LocalHipStr;

use super::{
  MutOp, MutationEntry, TiKvTxn,
  read_stream::{LocalStream, Pair, PairLi, REMOTE_PAGE_MAX, RemoteStream, ScanOut},
};
use crate::{
  backend::{BufferGetReq, GetReq, KvClient, ScanRange, ScanReq},
  error::KvResult,
};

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

  /// Scans several logical ranges at the same transaction snapshot.
  ///
  /// Snapshot reads without local writes issue bounded concurrent region
  /// scans, so partial primary-key probes stop waiting for one round trip
  /// per outer key. Ranges overlapped by buffered or flushed writes keep the
  /// sequential merge path so their local mutations stay visible.
  pub async fn scan_multi(&self, range_li: &[ScanRange], limit: u32) -> KvResult<Vec<PairLi>> {
    if range_li.is_empty() {
      return Ok(Vec::new());
    }
    if range_li.len() == 1 {
      let (begin, end) = &range_li[0];
      return Ok(vec![self.scan(begin, end, limit).await?]);
    }
    self.settle_flush().await?;
    if range_li
      .iter()
      .any(|(begin, end)| self.has_local_write(begin, end))
    {
      let mut out_li = Vec::with_capacity(range_li.len());
      for (begin, end) in range_li {
        out_li.push(self.scan_dir(begin, end, limit, false).await?);
      }
      return Ok(out_li);
    }
    let req_li = range_li
      .iter()
      .map(|(begin, end)| self.remote_scan_req(begin, end, limit))
      .collect();
    self.client.scan_multi(req_li).await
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
    if !self.has_local_write(begin, end) {
      return self.remote_byte_page(begin, end, limit, byte_max).await;
    }
    let mut out = ScanOut::new(limit, byte_max);
    let mut local = LocalStream::new(self, begin, end, false);
    let mut cursor = begin.to_vec();
    loop {
      if !out.can_offer() || (!end.is_empty() && cursor.as_slice() >= end) {
        break;
      }
      let remaining = u32::try_from(out.remaining()).unwrap_or(u32::MAX).max(1);
      let page_li = self
        .remote_byte_page(&cursor, end, remaining, byte_max)
        .await?;
      if page_li.is_empty() {
        loop {
          if !out.can_offer() {
            break;
          }
          local.ensure(out.remaining()).await?;
          if local.peek_key().is_none() {
            break;
          }
          let Some((key, value)) = local.pop() else {
            break;
          };
          if let Some(value) = value {
            out.offer(key, value);
          }
        }
        break;
      }
      let page_last_key = page_li
        .last()
        .map(|(key, _)| key.clone())
        .unwrap_or_default();
      let mut page: VecDeque<Pair> = page_li.into();
      while out.can_offer() {
        local.ensure(out.remaining()).await?;
        let cmp = match (local.peek_key(), page.front()) {
          (Some(left), Some((right, _))) => match left.cmp(right.as_slice()) {
            Ordering::Less => 0,
            Ordering::Equal => 2,
            Ordering::Greater => 1,
          },
          (Some(_), None) => 3,
          (None, Some(_)) => 1,
          (None, None) => 3,
        };
        match cmp {
          0 => {
            let Some((key, value)) = local.pop() else {
              break;
            };
            if let Some(value) = value
              && !out.offer(key, value)
            {
              break;
            }
          }
          2 => {
            let Some((key, value)) = local.pop() else {
              break;
            };
            page.pop_front();
            if let Some(value) = value
              && !out.offer(key, value)
            {
              break;
            }
          }
          1 => {
            let Some((key, value)) = page.pop_front() else {
              break;
            };
            if !out.offer(key, value) {
              break;
            }
          }
          _ => break,
        }
      }
      if !out.pair_li.is_empty() {
        return Ok(out.pair_li);
      }
      let next = next_key(&page_last_key);
      if !end.is_empty() && next.as_slice() >= end {
        return Ok(Vec::new());
      }
      cursor = next;
    }
    Ok(out.pair_li)
  }

  /// Whether the transaction holds any local put/delete inside `[begin, end)`.
  fn has_local_write(&self, begin: &[u8], end: &[u8]) -> bool {
    let state = self.state();
    let (fl_start, fl_stop) = state.flushed_sorted_range(begin, end);
    if fl_start < fl_stop {
      return true;
    }
    let (buf_start, buf_stop) = state.buffer_sorted_range(begin, end);
    (buf_start..buf_stop).any(|pos| {
      state
        .buffer_sorted_entry(pos)
        .is_some_and(|entry| matches!(entry.op, MutOp::Put | MutOp::Delete))
    })
  }

  fn remote_scan_req(&self, begin: &[u8], end: &[u8], limit: u32) -> ScanReq {
    ScanReq {
      begin: begin.to_vec(),
      end: end.to_vec(),
      limit,
      ts: self.state.start_ts,
      mode: self.state.read_mode,
      busy_threshold_ms: 0,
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
    }
  }

  pub(super) async fn remote_page(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    reverse: bool,
  ) -> KvResult<PairLi> {
    let req = self.remote_scan_req(begin, end, limit);
    if reverse {
      self.client.scan_reverse(req).await
    } else {
      self.client.scan(req).await
    }
  }

  async fn remote_byte_page(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    byte_max: usize,
  ) -> KvResult<PairLi> {
    let req = ScanReq {
      begin: begin.to_vec(),
      end: end.to_vec(),
      limit,
      ts: self.state.start_ts,
      mode: self.state.read_mode,
      busy_threshold_ms: 0,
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
    self.client.scan_byte(req, byte_max).await
  }

  async fn scan_dir(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    reverse: bool,
  ) -> KvResult<PairLi> {
    if limit == 0 || (!end.is_empty() && begin >= end) {
      return Ok(Vec::new());
    }
    self.settle_flush().await?;
    if !self.has_local_write(begin, end) {
      return self.remote_page(begin, end, limit, reverse).await;
    }
    let mut out = ScanOut::new(limit, 0);
    let mut local = LocalStream::new(self, begin, end, reverse);
    let page_cap = u32::try_from(out.remaining())
      .unwrap_or(u32::MAX)
      .clamp(1, REMOTE_PAGE_MAX);
    let mut remote = RemoteStream::new(self, begin, end, reverse, page_cap);
    loop {
      if !out.can_offer() {
        break;
      }
      local.ensure(out.remaining()).await?;
      remote.ensure().await?;
      let ord = match (local.peek_key(), remote.peek_key()) {
        (None, None) => break,
        (Some(_), None) => 0,
        (None, Some(_)) => 1,
        (Some(left), Some(right)) => {
          if left == right {
            2
          } else if (left < right) != reverse {
            0
          } else {
            1
          }
        }
      };
      match ord {
        0 => {
          let Some((key, value)) = local.pop() else {
            break;
          };
          if let Some(value) = value {
            out.offer(key, value);
          }
        }
        1 => {
          let Some((key, value)) = remote.pop() else {
            break;
          };
          out.offer(key, value);
        }
        _ => {
          let Some((key, value)) = local.pop() else {
            break;
          };
          remote.pop();
          if let Some(value) = value {
            out.offer(key, value);
          }
        }
      }
    }
    Ok(out.pair_li)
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
