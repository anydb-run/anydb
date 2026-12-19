//! Stateful byte-bounded ascending scan stream over one snapshot range.

use std::collections::VecDeque;

use anydb_base::next_key;

use super::{KvClient, PairLi, SCAN_REQ_ROW_MAX, ScanReq};
use crate::error::KvResult;

/// One key/value row buffered by a scan stream.
type Pair = (Vec<u8>, Vec<u8>);

/// A byte-bounded ascending scan stream over one fixed snapshot range.
///
/// The stream retains the unconsumed tail of each fetched chunk and the true
/// continuation cursor after the last fetched row, so a byte page never
/// refetches rows that a previous page already received but did not deliver.
pub struct ScanStream {
  /// Base request carrying snapshot, range end, routing and page row cap.
  req: ScanReq,
  /// Maximum key and value bytes delivered by one page.
  byte_max: usize,
  /// Fetched rows not delivered yet.
  pending: VecDeque<Pair>,
  /// Continuation cursor after the last fetched row.
  fetch_cursor: Vec<u8>,
  /// Largest row byte width observed so far, used to bound the next chunk.
  max_row_byte: usize,
  /// Whether the backend range has ended.
  done: bool,
}

/// Key and value bytes of one buffered row.
#[inline]
fn row_byte(pair: &Pair) -> usize {
  pair.0.len().saturating_add(pair.1.len())
}

impl ScanStream {
  /// Creates a stream positioned at `req.begin`.
  pub(super) fn new(req: ScanReq, byte_max: usize) -> Self {
    let fetch_cursor = req.begin.clone();
    Self {
      req,
      byte_max,
      pending: VecDeque::new(),
      fetch_cursor,
      max_row_byte: 0,
      done: false,
    }
  }

  /// Computes the next chunk row limit within the remaining page bytes.
  fn chunk_limit(&self, remaining_rows: u32, remaining_byte: usize) -> u32 {
    let row_cap = if self.max_row_byte == 0 || self.byte_max == 0 {
      SCAN_REQ_ROW_MAX
    } else {
      let fit = remaining_byte / self.max_row_byte.max(1);
      u32::try_from(fit).map_or(SCAN_REQ_ROW_MAX, |cnt| cnt.min(SCAN_REQ_ROW_MAX))
    };
    remaining_rows.min(row_cap).max(1)
  }

  /// Returns the next page of rows within the stream's row and byte caps.
  ///
  /// Delivered rows leave the pending queue before any fetch, but a failed
  /// fetch restores them ahead of the remaining tail so a retry resumes from
  /// the last safe continuation point without dropping or duplicating rows.
  pub(super) async fn next_page<B: KvClient>(&mut self, backend: &B) -> KvResult<PairLi> {
    let page_limit = self.req.limit;
    if page_limit == 0 || (self.done && self.pending.is_empty()) {
      return Ok(Vec::new());
    }
    let limit_usize = usize::try_from(page_limit).unwrap_or(usize::MAX);
    let mut out = Vec::new();
    let mut out_byte = 0_usize;
    let mut stopped = false;
    loop {
      while out.len() < limit_usize {
        let Some(pair) = self.pending.front() else {
          break;
        };
        let next_byte = row_byte(pair);
        if !out.is_empty()
          && self.byte_max > 0
          && out_byte.saturating_add(next_byte) > self.byte_max
        {
          stopped = true;
          break;
        }
        let Some(pair) = self.pending.pop_front() else {
          break;
        };
        out_byte = out_byte.saturating_add(next_byte);
        out.push(pair);
      }
      if stopped || out.len() >= limit_usize {
        break;
      }
      if !self.pending.is_empty() || self.done {
        break;
      }
      if !out.is_empty() && self.byte_max > 0 && out_byte >= self.byte_max {
        break;
      }
      let taken = u32::try_from(out.len()).map_or(0, |cnt| page_limit.saturating_sub(cnt));
      let remaining_byte = self.byte_max.saturating_sub(out_byte);
      let chunk_limit = self.chunk_limit(taken, remaining_byte);
      let mut chunk_req = self.req.clone();
      chunk_req.begin = self.fetch_cursor.clone();
      chunk_req.limit = chunk_limit;
      let pair_li = match backend.scan(chunk_req).await {
        Ok(pair_li) => pair_li,
        Err(error) => {
          while let Some(pair) = out.pop() {
            self.pending.push_front(pair);
          }
          return Err(error);
        }
      };
      if pair_li.is_empty() {
        self.done = true;
        break;
      }
      let fetched_cnt = pair_li.len();
      let last_key = pair_li
        .last()
        .map_or_else(Vec::new, |pair| pair.0.clone());
      self.fetch_cursor = next_key(&last_key);
      if fetched_cnt < usize::try_from(chunk_limit).unwrap_or(usize::MAX) {
        self.done = true;
      }
      for pair in pair_li {
        let width = row_byte(&pair);
        if width > self.max_row_byte {
          self.max_row_byte = width;
        }
        self.pending.push_back(pair);
      }
    }
    Ok(out)
  }
}
