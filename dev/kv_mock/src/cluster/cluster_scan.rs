use std::{collections::BTreeMap, ops::Bound};

use super::ScanRangeReq;
use crate::{MockCluster, PairLi, visible_value_at};

impl MockCluster {
  /// Scans physical keys in `[start, end)` at `ts`.
  pub fn scan_range(&self, start: &[u8], end: &[u8], ts: u64, limit: u32) -> PairLi {
    self
      .scan_range_dir(ScanRangeReq {
        start,
        end,
        ts,
        limit,
        reverse: false,
        byte_max: 0,
        key_only: false,
      })
      .0
  }

  /// Scans physical keys in `[start, end)` in descending order at `ts`.
  pub fn scan_range_reverse(&self, start: &[u8], end: &[u8], ts: u64, limit: u32) -> PairLi {
    self
      .scan_range_dir(ScanRangeReq {
        start,
        end,
        ts,
        limit,
        reverse: true,
        byte_max: 0,
        key_only: false,
      })
      .0
  }

  /// Scans physical keys in `[start, end)` stopping at a byte budget.
  pub fn scan_range_byte(
    &self,
    start: &[u8],
    end: &[u8],
    ts: u64,
    limit: u32,
    byte_max: usize,
  ) -> PairLi {
    self
      .scan_range_dir(ScanRangeReq {
        start,
        end,
        ts,
        limit,
        reverse: false,
        byte_max,
        key_only: false,
      })
      .0
  }

  /// Scans physical keys in `[start, end)` descending while stopping at a byte
  /// budget.
  pub fn scan_range_byte_reverse(
    &self,
    start: &[u8],
    end: &[u8],
    ts: u64,
    limit: u32,
    byte_max: usize,
  ) -> PairLi {
    self
      .scan_range_dir(ScanRangeReq {
        start,
        end,
        ts,
        limit,
        reverse: true,
        byte_max,
        key_only: false,
      })
      .0
  }

  pub(crate) fn scan_range_page(&self, req: ScanRangeReq<'_>) -> (PairLi, bool) {
    self.scan_range_dir(req)
  }

  fn scan_range_dir(&self, req: ScanRangeReq<'_>) -> (PairLi, bool) {
    let ScanRangeReq {
      start,
      end,
      ts,
      limit,
      reverse,
      byte_max,
      key_only,
    } = req;
    let state = self.state.borrow();
    let mut out = Vec::new();
    let mut byte_cnt = 0_usize;
    let mut has_more = false;
    let row_byte = |key: &[u8], value: &[u8]| -> usize {
      if key_only {
        key.len()
      } else {
        key.len().saturating_add(value.len())
      }
    };
    let fits = |out_len: usize, byte_cnt: usize, key: &[u8], value: &[u8]| -> bool {
      if out_len >= limit as usize {
        return false;
      }
      byte_max == 0 || out_len == 0 || byte_cnt.saturating_add(row_byte(key, value)) <= byte_max
    };
    // Pending async commits are rare and short-lived; keep the common path a
    // plain committed-version scan.
    let async_key_li: Vec<&[u8]> = state
      .lock
      .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
      .filter(|(_, holder_li)| {
        holder_li
          .iter()
          .any(|lock| lock.async_commit_ts().is_some())
      })
      .map(|(key, _)| key.as_slice())
      .collect();
    if async_key_li.is_empty() {
      let range = state
        .data
        .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)));
      if reverse {
        for (key, version_li) in range.rev() {
          if let Some(value) = version_li.latest_at(ts) {
            if !fits(out.len(), byte_cnt, key, value) {
              has_more = true;
              break;
            }
            byte_cnt = byte_cnt.saturating_add(row_byte(key, value));
            let value = if key_only { Vec::new() } else { value.clone() };
            out.push((key.clone(), value));
          }
        }
      } else {
        for (key, version_li) in range {
          if let Some(value) = version_li.latest_at(ts) {
            if !fits(out.len(), byte_cnt, key, value) {
              has_more = true;
              break;
            }
            byte_cnt = byte_cnt.saturating_add(row_byte(key, value));
            let value = if key_only { Vec::new() } else { value.clone() };
            out.push((key.clone(), value));
          }
        }
      }
      return (out, has_more);
    }
    // Async-commit mutations may still be locks, so the visible key set is the
    // union of committed versions and decided async-commit holders.
    let mut key_li: BTreeMap<&[u8], ()> = BTreeMap::new();
    for (key, _) in state
      .data
      .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
    {
      key_li.insert(key.as_slice(), ());
    }
    for key in async_key_li {
      key_li.insert(key, ());
    }
    if reverse {
      for key in key_li.keys().rev() {
        if let Some(value) = visible_value_at(&state, key, ts) {
          if !fits(out.len(), byte_cnt, key, &value) {
            has_more = true;
            break;
          }
          byte_cnt = byte_cnt.saturating_add(row_byte(key, &value));
          let value = if key_only { Vec::new() } else { value };
          out.push((key.to_vec(), value));
        }
      }
    } else {
      for key in key_li.keys() {
        if let Some(value) = visible_value_at(&state, key, ts) {
          if !fits(out.len(), byte_cnt, key, &value) {
            has_more = true;
            break;
          }
          byte_cnt = byte_cnt.saturating_add(row_byte(key, &value));
          let value = if key_only { Vec::new() } else { value };
          out.push((key.to_vec(), value));
        }
      }
    }
    (out, has_more)
  }
}
