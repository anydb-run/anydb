//! Streaming merge cursors for transaction snapshot scans.

use std::{collections::VecDeque, time::Instant};

use anydb_base::next_key;

use super::{MutOp, TiKvTxn};
use crate::{
  backend::{BufferGetReq, KvClient},
  error::KvResult,
};

/// One scanned key/value pair.
pub(super) type Pair = (Vec<u8>, Vec<u8>);

/// One locally buffered or flushed key/value pair.
pub(super) type LocalPair = (Vec<u8>, Option<Vec<u8>>);

/// A page of scanned logical rows.
pub(super) type PairLi = Vec<Pair>;

/// Largest number of local flushed keys fetched in one value batch.
const LOCAL_WINDOW_MAX: usize = 1_024;
/// Target byte size of one local flushed value batch.
const LOCAL_WINDOW_BYTE: usize = 1 << 20;
/// Largest remote row page fetched during one merge.
pub(super) const REMOTE_PAGE_MAX: u32 = 1_024;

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
            MutOp::Delete | MutOp::Lock | MutOp::SharedLock => None,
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
              MutOp::Delete | MutOp::Lock | MutOp::SharedLock => None,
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
pub(super) struct LocalStream<'a, C: KvClient + Clone + 'static> {
  txn: &'a TiKvTxn<C>,
  pos: LocalPos,
  pending_li: VecDeque<LocalPair>,
  plan: WindowPlan,
}

impl<'a, C: KvClient + Clone + 'static> LocalStream<'a, C> {
  pub(super) fn new(txn: &'a TiKvTxn<C>, begin: &[u8], end: &[u8], reverse: bool) -> Self {
    Self {
      txn,
      pos: LocalPos::new(txn, begin, end, reverse),
      pending_li: VecDeque::new(),
      plan: WindowPlan::new(),
    }
  }

  /// Refills the next batch of local writes when the buffer is empty.
  pub(super) async fn ensure(&mut self, max_keys: usize) -> KvResult<()> {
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

  pub(super) fn peek_key(&self) -> Option<&[u8]> {
    self.pending_li.front().map(|(key, _)| key.as_slice())
  }

  pub(super) fn pop(&mut self) -> Option<LocalPair> {
    self.pending_li.pop_front()
  }
}

/// One merged output page with optional row and byte bounds.
pub(super) struct ScanOut {
  pub(super) pair_li: PairLi,
  cap: usize,
  byte_max: usize,
  byte_cnt: usize,
  stop: bool,
}

impl ScanOut {
  pub(super) fn new(limit: u32, byte_max: usize) -> Self {
    Self {
      pair_li: Vec::new(),
      cap: usize::try_from(limit).unwrap_or(usize::MAX),
      byte_max,
      byte_cnt: 0,
      stop: false,
    }
  }

  pub(super) fn can_offer(&self) -> bool {
    !self.stop
      && self.pair_li.len() < self.cap
      && (self.byte_max == 0 || self.byte_cnt < self.byte_max)
  }

  pub(super) fn remaining(&self) -> usize {
    self.cap.saturating_sub(self.pair_li.len())
  }

  pub(super) fn offer(&mut self, key: Vec<u8>, value: Vec<u8>) -> bool {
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
pub(super) struct RemoteStream<'a, C: KvClient + Clone + 'static> {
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
  pub(super) fn new(
    txn: &'a TiKvTxn<C>,
    begin: &[u8],
    end: &[u8],
    reverse: bool,
    page_cap: u32,
  ) -> Self {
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

  pub(super) async fn ensure(&mut self) -> KvResult<()> {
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

  pub(super) fn peek_key(&self) -> Option<&[u8]> {
    self.page.front().map(|(key, _)| key.as_slice())
  }

  pub(super) fn pop(&mut self) -> Option<Pair> {
    self.page.pop_front()
  }
}
