//! Snapshot reads layered over the write buffer and flushed chunks.

use core::cmp::Ordering;
use std::{collections::VecDeque, time::Instant};

use anydb_base::next_key;
use anydb_grpc::sched::OLTP_GROUP;
use hipstr::LocalHipStr;
use hio::try_spawn_local_in;

use super::{MutOp, MutationEntry, TiKvTxn};
use crate::{
  backend::{BufferGetReq, GetReq, KvClient, ScanRange, ScanReq},
  error::{KvError, KvResult},
  join::JoinGuard,
};

/// One scanned key/value pair.
type Pair = (Vec<u8>, Vec<u8>);

/// One locally buffered or flushed key/value pair.
type LocalPair = (Vec<u8>, Option<Vec<u8>>);

/// A page of scanned logical rows.
pub(super) type PairLi = Vec<Pair>;

/// Largest number of local flushed keys fetched in one value batch.
const LOCAL_WINDOW_MAX: usize = 1_024;
/// Target byte size of one local flushed value batch.
const LOCAL_WINDOW_BYTE: usize = 1 << 20;
/// Largest remote row page fetched during one merge.
const REMOTE_PAGE_MAX: u32 = 1_024;
/// Concurrent region scans issued for one multi-range request wave.
const SCAN_BATCH_CONCURRENCY: usize = 32;

/// One local mutation before flushed values are resolved.
enum LocalRaw {
  /// Persisted key whose value is read from the KV write buffer.
  Flushed(Vec<u8>),
  /// Buffered write or delete that overrides flushed and snapshot rows.
  Buffered(Vec<u8>, Option<Vec<u8>>),
}

/// Traversal positions over the key-sorted flushed and buffered write sets.
struct LocalPos {
  fl_pos: usize,
  fl_end: usize,
  buf_pos: usize,
  buf_end: usize,
  reverse: bool,
  pending: Option<LocalRaw>,
}

impl LocalPos {
  fn new<C: KvClient + Clone + 'static>(
    txn: &TiKvTxn<C>,
    begin: &[u8],
    end: &[u8],
    reverse: bool,
  ) -> Self {
    let state = txn.state();
    let (fl_start, fl_stop) = state.flushed_sorted_range(begin, end);
    let (buf_start, buf_stop) = state.buffer_sorted_range(begin, end);
    let (fl_pos, fl_end, buf_pos, buf_end) = if reverse {
      (fl_stop, fl_start, buf_stop, buf_start)
    } else {
      (fl_start, fl_stop, buf_start, buf_stop)
    };
    Self {
      fl_pos,
      fl_end,
      buf_pos,
      buf_end,
      reverse,
      pending: None,
    }
  }

  fn ensure<C: KvClient + Clone + 'static>(&mut self, txn: &TiKvTxn<C>) {
    if self.pending.is_some() {
      return;
    }
    let state = txn.state();
    loop {
      let fl_key = if self.reverse {
        (self.fl_pos > self.fl_end)
          .then(|| state.flushed_sorted_key(self.fl_pos - 1))
          .flatten()
      } else {
        (self.fl_pos < self.fl_end)
          .then(|| state.flushed_sorted_key(self.fl_pos))
          .flatten()
      };
      let buf_entry = if self.reverse {
        (self.buf_pos > self.buf_end)
          .then(|| state.buffer_sorted_entry(self.buf_pos - 1))
          .flatten()
      } else {
        (self.buf_pos < self.buf_end)
          .then(|| state.buffer_sorted_entry(self.buf_pos))
          .flatten()
      };
      if let Some(entry) = buf_entry
        && !matches!(entry.op, MutOp::Put | MutOp::Delete)
      {
        self.advance_buf();
        continue;
      }
      match (buf_entry, fl_key) {
        (None, None) => return,
        (Some(entry), None) => {
          let key = entry.key.clone();
          let value = match entry.op {
            MutOp::Put => Some(entry.value.clone()),
            MutOp::Delete => None,
            MutOp::Lock | MutOp::SharedLock => None,
          };
          self.advance_buf();
          self.pending = Some(LocalRaw::Buffered(key, value));
          return;
        }
        (None, Some(key)) => {
          let key = key.to_vec();
          self.advance_fl();
          self.pending = Some(LocalRaw::Flushed(key));
          return;
        }
        (Some(entry), Some(key)) => {
          let buf_first = if self.reverse {
            entry.key.as_slice() >= key
          } else {
            entry.key.as_slice() <= key
          };
          if buf_first {
            let equal = entry.key.as_slice() == key;
            let buf_key = entry.key.clone();
            let value = match entry.op {
              MutOp::Put => Some(entry.value.clone()),
              MutOp::Delete => None,
              MutOp::Lock | MutOp::SharedLock => None,
            };
            self.advance_buf();
            if equal {
              self.advance_fl();
            }
            self.pending = Some(LocalRaw::Buffered(buf_key, value));
          } else {
            let key = key.to_vec();
            self.advance_fl();
            self.pending = Some(LocalRaw::Flushed(key));
          }
          return;
        }
      }
    }
  }

  fn advance_fl(&mut self) {
    if self.reverse {
      self.fl_pos -= 1;
    } else {
      self.fl_pos += 1;
    }
  }

  fn advance_buf(&mut self) {
    if self.reverse {
      self.buf_pos -= 1;
    } else {
      self.buf_pos += 1;
    }
  }

  fn pending_key(&self) -> Option<&[u8]> {
    self.pending.as_ref().map(|raw| match raw {
      LocalRaw::Flushed(key) | LocalRaw::Buffered(key, _) => key.as_slice(),
    })
  }

  fn take_pending(&mut self) -> Option<LocalRaw> {
    self.pending.take()
  }
}

/// Adaptive key count of one flushed-value fetch batch.
///
/// The first batch probes a single row. Later batches may at most double the
/// key count and never exceed the count that the largest row seen so far fits
/// into `LOCAL_WINDOW_BYTE`, so small leading rows cannot amplify the next
/// batch into many large rows.
struct WindowPlan {
  key_cap: usize,
  max_row_byte: usize,
}

impl WindowPlan {
  const fn new() -> Self {
    Self {
      key_cap: 1,
      max_row_byte: 0,
    }
  }

  fn observe(&mut self, row_byte: usize) {
    if row_byte > self.max_row_byte {
      self.max_row_byte = row_byte;
    }
  }

  fn advance(&mut self) {
    let fit = LOCAL_WINDOW_BYTE / self.max_row_byte.max(1);
    let probe = self.key_cap.saturating_mul(2).min(LOCAL_WINDOW_MAX);
    self.key_cap = fit.clamp(1, LOCAL_WINDOW_MAX).min(probe.max(1));
  }
}

/// Ordered local write stream with batched flushed-value reads.
struct LocalStream<'a, C: KvClient + Clone + 'static> {
  txn: &'a TiKvTxn<C>,
  pos: LocalPos,
  pending_li: VecDeque<LocalPair>,
  plan: WindowPlan,
}

impl<'a, C: KvClient + Clone + 'static> LocalStream<'a, C> {
  fn new(txn: &'a TiKvTxn<C>, begin: &[u8], end: &[u8], reverse: bool) -> Self {
    Self {
      txn,
      pos: LocalPos::new(txn, begin, end, reverse),
      pending_li: VecDeque::new(),
      plan: WindowPlan::new(),
    }
  }

  /// Refills the next batch of local writes when the buffer is empty.
  async fn ensure(&mut self, max_keys: usize) -> KvResult<()> {
    if !self.pending_li.is_empty() {
      return Ok(());
    }
    let key_cap = self.plan.key_cap.min(max_keys.max(1)).max(1);
    let mut raw_li: Vec<LocalRaw> = Vec::with_capacity(key_cap);
    let mut fetch_li: Vec<Vec<u8>> = Vec::new();
    let mut fetch_pos_li: Vec<usize> = Vec::new();
    while raw_li.len() < key_cap {
      self.pos.ensure(self.txn);
      if self.pos.pending_key().is_none() {
        break;
      }
      let Some(raw) = self.pos.take_pending() else {
        break;
      };
      match raw {
        LocalRaw::Flushed(key) => {
          fetch_pos_li.push(raw_li.len());
          fetch_li.push(key.clone());
          raw_li.push(LocalRaw::Flushed(key));
        }
        LocalRaw::Buffered(key, value) => {
          let row_byte = key.len().saturating_add(value.as_ref().map_or(0, Vec::len));
          self.plan.observe(row_byte);
          raw_li.push(LocalRaw::Buffered(key, value));
        }
      }
    }
    let value_li = if fetch_li.is_empty() {
      Vec::new()
    } else {
      self
        .txn
        .client
        .buffer_get(BufferGetReq {
          key_li: fetch_li,
          start_ts: self.txn.state.start_ts,
          budget: self.txn.budget,
          now: Instant::now(),
          request_source: self.txn.request_source.clone(),
        })
        .await?
    };
    let mut fetch_iter = value_li.into_iter();
    let mut pos_iter = fetch_pos_li.into_iter();
    let mut next_pos = pos_iter.next();
    for (index, raw) in raw_li.into_iter().enumerate() {
      match raw {
        LocalRaw::Flushed(key) => {
          debug_assert_eq!(next_pos, Some(index));
          let value = fetch_iter.next().flatten();
          let row_byte = key.len().saturating_add(value.as_ref().map_or(0, Vec::len));
          self.plan.observe(row_byte);
          self.pending_li.push_back((key, value));
          next_pos = pos_iter.next();
        }
        LocalRaw::Buffered(key, value) => self.pending_li.push_back((key, value)),
      }
    }
    self.plan.advance();
    Ok(())
  }

  fn peek_key(&self) -> Option<&[u8]> {
    self.pending_li.front().map(|(key, _)| key.as_slice())
  }

  fn pop(&mut self) -> Option<LocalPair> {
    self.pending_li.pop_front()
  }
}

/// One merged output page with optional row and byte bounds.
struct ScanOut {
  pair_li: PairLi,
  cap: usize,
  byte_max: usize,
  byte_cnt: usize,
  stop: bool,
}

impl ScanOut {
  fn new(limit: u32, byte_max: usize) -> Self {
    Self {
      pair_li: Vec::new(),
      cap: usize::try_from(limit).unwrap_or(usize::MAX),
      byte_max,
      byte_cnt: 0,
      stop: false,
    }
  }

  fn can_offer(&self) -> bool {
    !self.stop
      && self.pair_li.len() < self.cap
      && (self.byte_max == 0 || self.byte_cnt < self.byte_max)
  }

  fn remaining(&self) -> usize {
    self.cap.saturating_sub(self.pair_li.len())
  }

  fn offer(&mut self, key: Vec<u8>, value: Vec<u8>) -> bool {
    if !self.can_offer() {
      self.stop = true;
      return false;
    }
    let row_byte = key.len().saturating_add(value.len());
    if self.byte_max > 0
      && !self.pair_li.is_empty()
      && self.byte_cnt.saturating_add(row_byte) > self.byte_max
    {
      self.stop = true;
      return false;
    }
    self.byte_cnt = self.byte_cnt.saturating_add(row_byte);
    self.pair_li.push((key, value));
    if self.pair_li.len() >= self.cap || (self.byte_max > 0 && self.byte_cnt >= self.byte_max) {
      self.stop = true;
    }
    !self.stop
  }
}

/// Lazily paged remote snapshot stream for one scan direction.
struct RemoteStream<'a, C: KvClient + Clone + 'static> {
  txn: &'a TiKvTxn<C>,
  begin: Vec<u8>,
  end: Vec<u8>,
  reverse: bool,
  cursor: Vec<u8>,
  page: VecDeque<Pair>,
  page_cap: u32,
  done: bool,
}

impl<'a, C: KvClient + Clone + 'static> RemoteStream<'a, C> {
  fn new(txn: &'a TiKvTxn<C>, begin: &[u8], end: &[u8], reverse: bool, page_cap: u32) -> Self {
    Self {
      txn,
      begin: begin.to_vec(),
      end: end.to_vec(),
      reverse,
      cursor: if reverse {
        end.to_vec()
      } else {
        begin.to_vec()
      },
      page: VecDeque::new(),
      page_cap: page_cap.clamp(1, REMOTE_PAGE_MAX),
      done: false,
    }
  }

  async fn ensure(&mut self) -> KvResult<()> {
    if !self.page.is_empty() || self.done {
      return Ok(());
    }
    let pair_li = if self.reverse {
      self
        .txn
        .remote_page(&self.begin, &self.cursor, self.page_cap, true)
        .await?
    } else {
      self
        .txn
        .remote_page(&self.cursor, &self.end, self.page_cap, false)
        .await?
    };
    if pair_li.is_empty() {
      self.done = true;
      return Ok(());
    }
    let full = pair_li.len() >= self.page_cap as usize;
    if let Some((last_key, _)) = pair_li.last() {
      if self.reverse {
        self.cursor = last_key.clone();
      } else {
        self.cursor = next_key(last_key);
      }
    }
    if !full {
      self.done = true;
    } else if self.page_cap < REMOTE_PAGE_MAX {
      self.page_cap = self.page_cap.saturating_mul(2).min(REMOTE_PAGE_MAX);
    }
    self.page.extend(pair_li);
    Ok(())
  }

  fn peek_key(&self) -> Option<&[u8]> {
    self.page.front().map(|(key, _)| key.as_slice())
  }

  fn pop(&mut self) -> Option<Pair> {
    self.page.pop_front()
  }
}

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
  pub async fn scan_multi(
    &self,
    range_li: &[ScanRange],
    limit: u32,
  ) -> KvResult<Vec<PairLi>> {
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
    let mut out_li: Vec<PairLi> = vec![Vec::new(); range_li.len()];
    for (wave_idx, wave) in range_li.chunks(SCAN_BATCH_CONCURRENCY).enumerate() {
      let mut result_li = Vec::with_capacity(wave.len());
      let mut handle_li = JoinGuard::<(usize, KvResult<PairLi>)>::new();
      for (offset, (begin, end)) in wave.iter().enumerate() {
        let position = wave_idx
          .saturating_mul(SCAN_BATCH_CONCURRENCY)
          .saturating_add(offset);
        let req = self.remote_scan_req(begin, end, limit);
        let spawn_req = req.clone();
        let client = self.client.clone();
        match try_spawn_local_in(OLTP_GROUP, async move {
          (position, client.scan(spawn_req).await)
        }) {
          Ok(handle) => handle_li.push(handle),
          Err(_) => result_li.push((position, self.client.scan(req).await)),
        }
      }
      while let Some(joined) = handle_li.join_next().await {
        match joined {
          Ok(completed) => result_li.push(completed),
          Err(_) => return Err(KvError::RegionError("scan batch task failed")),
        }
      }
      for (position, result) in result_li {
        out_li[position] = result?;
      }
    }
    Ok(out_li)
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

  async fn remote_page(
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
