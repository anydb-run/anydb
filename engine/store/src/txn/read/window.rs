//! Bounded window overlay merging for `READ COMMITTED` scans.

use core::{mem, ops::Bound};
use std::time::Instant;

use anydb_base::next_key;
use anydb_kv::{KvClient, ScanReq};
use anydb_tuple::KeyBuf;
use hipstr::LocalHipStr;

use super::super::{
  SqlTxn,
  merge::{self, FLUSHED_WINDOW_BYTE, MergeOut, PairLi, WindowPlan},
  types::{MutationOverlay, OverlayEntry},
};
use crate::error::{Error, Result};

impl<B: KvClient> SqlTxn<B> {
  fn flushed_bound(&self, low: &[u8], high: &[u8], cap: usize, reverse: bool) -> Option<Vec<u8>> {
    let state = self.txn.state();
    let (start, stop) = state.flushed_sorted_range(low, high);
    if stop.saturating_sub(start) <= cap {
      return None;
    }
    if reverse {
      let pos = stop.saturating_sub(cap);
      state.flushed_sorted_key(pos).map(<[u8]>::to_vec)
    } else {
      let pos = start.saturating_add(cap).saturating_sub(1);
      state.flushed_sorted_key(pos).map(next_key)
    }
  }
  fn local_bound(&self, low: &[u8], high: &[u8], cap: usize, reverse: bool) -> Option<Vec<u8>> {
    let overlay = self.overlay()?;
    let stop = if high.is_empty() {
      Bound::Unbounded
    } else {
      Bound::Excluded(high)
    };
    let mut kth = None;
    let range = overlay.range::<[u8], _>((Bound::Included(low), stop));
    if reverse {
      for (index, (key, _)) in range.rev().enumerate() {
        if index == cap {
          return kth.map(|value: &[u8]| value.to_vec());
        }
        kth = Some(key.as_slice());
      }
    } else {
      for (index, (key, _)) in range.enumerate() {
        if index == cap {
          return kth.map(next_key);
        }
        kth = Some(key.as_slice());
      }
    }
    None
  }
  fn local_overlay_window(&self, low: &[u8], high: Option<&[u8]>) -> MutationOverlay {
    let mut out = MutationOverlay::new();
    let Some(overlay) = self.overlay() else {
      return out;
    };
    let stop = high.map_or(Bound::Unbounded, Bound::Excluded);
    for (key, stack) in overlay.range::<[u8], _>((Bound::Included(low), stop)) {
      if let Some(last) = stack.last() {
        out.insert(
          key.clone(),
          vec![OverlayEntry {
            depth: last.depth,
            value: last.value.clone(),
            assertion: last.assertion,
          }],
        );
      }
    }
    out
  }
  /// Builds the overlay of one bounded window and returns the key where a
  /// cumulative byte cut stopped the window short, if any.
  async fn window_overlay(
    &mut self,
    low: &[u8],
    high: Option<&[u8]>,
    reverse: bool,
    plan: &mut WindowPlan,
  ) -> Result<(MutationOverlay, Option<Vec<u8>>)> {
    let local_window = self.local_overlay_window(low, high);
    let flushed_key_li: Vec<KeyBuf> = {
      let state = self.txn.state();
      let (start, stop) = state.flushed_sorted_range(low, high.unwrap_or(&[]));
      let mut pos_li: Vec<usize> = (start..stop).collect();
      if reverse {
        pos_li.reverse();
      }
      pos_li
        .into_iter()
        .filter_map(|pos| state.flushed_sorted_key(pos))
        .filter(|key| !local_window.contains_key(*key))
        .map(KeyBuf::from_slice)
        .collect()
    };
    let mut local_li: Vec<(KeyBuf, Vec<OverlayEntry>)> = local_window.into_iter().collect();
    if reverse {
      local_li.reverse();
    }
    let fetch_li: Vec<Vec<u8>> = flushed_key_li
      .iter()
      .map(|key| key.as_slice().to_vec())
      .collect();
    let value_li = if fetch_li.is_empty() {
      Vec::new()
    } else {
      let result = self
        .txn
        .buffer_batch_get(&fetch_li)
        .await
        .map_err(Error::from);
      self.settle(result)?
    };
    let mut value_iter = value_li.into_iter();
    let mut overlay = MutationOverlay::new();
    let mut row_cnt = 0_usize;
    let mut byte_cnt = 0_usize;
    let mut local_pos = 0_usize;
    let mut flushed_pos = 0_usize;
    let mut cut = None;
    while local_pos < local_li.len() || flushed_pos < flushed_key_li.len() {
      let take_local = match (local_li.get(local_pos), flushed_key_li.get(flushed_pos)) {
        (None, None) => break,
        (Some(_), None) => true,
        (None, Some(_)) => false,
        (Some((local_key, _)), Some(flushed_key)) => {
          if reverse {
            local_key.as_slice() > flushed_key.as_slice()
          } else {
            local_key.as_slice() < flushed_key.as_slice()
          }
        }
      };
      if take_local {
        let row_byte = {
          let (key, stack) = &local_li[local_pos];
          stack
            .last()
            .and_then(|entry| entry.value.as_ref())
            .map_or(key.len(), |value| key.len().saturating_add(value.len()))
        };
        plan.observe(row_byte);
        if row_cnt > 0 && byte_cnt.saturating_add(row_byte) > FLUSHED_WINDOW_BYTE {
          cut = Some(local_li[local_pos].0.to_vec());
          break;
        }
        byte_cnt = byte_cnt.saturating_add(row_byte);
        row_cnt += 1;
        let (key, stack) = &mut local_li[local_pos];
        overlay.insert(key.clone(), mem::take(stack));
        local_pos += 1;
      } else {
        let key = flushed_key_li[flushed_pos].clone();
        let value = value_iter.next().flatten();
        let row_byte = key.len().saturating_add(value.as_ref().map_or(0, Vec::len));
        plan.observe(row_byte);
        if row_cnt > 0 && byte_cnt.saturating_add(row_byte) > FLUSHED_WINDOW_BYTE {
          cut = Some(key.to_vec());
          break;
        }
        byte_cnt = byte_cnt.saturating_add(row_byte);
        row_cnt += 1;
        overlay.insert(
          key,
          vec![OverlayEntry {
            depth: 0,
            value,
            assertion: None,
          }],
        );
        flushed_pos += 1;
      }
    }
    Ok((overlay, cut))
  }
  pub(super) async fn scan_forward_window(
    &mut self,
    begin: &[u8],
    end: &[u8],
    cap_page: (usize, u32),
    ts: u64,
  ) -> Result<PairLi> {
    let (cap, page) = cap_page;
    let mut out = MergeOut::new(cap);
    let mut plan = WindowPlan::new();
    let mut start = begin.to_vec();
    loop {
      let key_cap = plan.key_cap();
      let flushed_bound = self.flushed_bound(&start, end, key_cap, false);
      let local_bound = self.local_bound(&start, end, key_cap, false);
      let candidate_end = [
        flushed_bound,
        local_bound,
        (!end.is_empty()).then(|| end.to_vec()),
      ]
      .into_iter()
      .flatten()
      .min();
      let (overlay, cut) = self
        .window_overlay(&start, candidate_end.as_deref(), false, &mut plan)
        .await?;
      let window_end = cut.or(candidate_end);
      let bound = match window_end.as_deref() {
        Some(bound) => bound,
        None => end,
      };
      let overlay_opt = (!overlay.is_empty()).then_some(&overlay);
      let mut overlay_cursor = None;
      let mut cursor = start.clone();
      loop {
        let base = self
          .base_scan(&cursor, bound, page, Some(ts), false)
          .await?;
        let exhausted = base.len() < page as usize;
        let last = base.last().map(|(key, _)| key.clone());
        let full = merge::merge_forward(
          overlay_opt,
          &mut out,
          base,
          &start,
          &mut overlay_cursor,
          bound,
        );
        if full {
          return Ok(out.finish());
        }
        if exhausted {
          break;
        }
        let Some(last) = last else {
          break;
        };
        let next = next_key(&last);
        if (!bound.is_empty() && next.as_slice() >= bound) || next <= cursor {
          break;
        }
        cursor = next;
      }
      merge::drain_forward(overlay_opt, &mut out, &start, &overlay_cursor, bound);
      if out.is_full() {
        return Ok(out.finish());
      }
      let Some(end_key) = window_end else {
        break;
      };
      plan.advance();
      start = end_key;
      if !end.is_empty() && start.as_slice() >= end {
        break;
      }
    }
    Ok(out.finish())
  }
  pub(super) async fn scan_reverse_window(
    &mut self,
    begin: &[u8],
    end: &[u8],
    cap_page: (usize, u32),
    ts: u64,
  ) -> Result<PairLi> {
    let (cap, page) = cap_page;
    let mut out = MergeOut::new(cap);
    let mut plan = WindowPlan::new();
    let mut high = end.to_vec();
    loop {
      let key_cap = plan.key_cap();
      let flushed_bound = self.flushed_bound(begin, &high, key_cap, true);
      let local_bound = self.local_bound(begin, &high, key_cap, true);
      let candidate_low = match [flushed_bound, local_bound].into_iter().flatten().max() {
        Some(low) if low.as_slice() > begin => low,
        _ => begin.to_vec(),
      };
      let (overlay, cut) = self
        .window_overlay(&candidate_low, Some(&high), true, &mut plan)
        .await?;
      let window_low = match cut {
        Some(key) => next_key(&key),
        None => candidate_low,
      };
      let overlay_opt = (!overlay.is_empty()).then_some(&overlay);
      let mut overlay_cursor = None;
      let mut cursor = high.clone();
      loop {
        let base = self
          .base_scan(&window_low, &cursor, page, Some(ts), true)
          .await?;
        let exhausted = base.len() < page as usize;
        let last = base.last().map(|(key, _)| key.clone());
        let full = merge::merge_reverse(
          overlay_opt,
          &mut out,
          base,
          &window_low,
          &mut overlay_cursor,
          &high,
        );
        if full {
          return Ok(out.finish());
        }
        if exhausted {
          break;
        }
        let Some(last) = last else {
          break;
        };
        if last.as_slice() <= window_low.as_slice() || last.as_slice() >= cursor.as_slice() {
          break;
        }
        cursor = last;
      }
      merge::drain_reverse(overlay_opt, &mut out, &window_low, &overlay_cursor, &high);
      if out.is_full() {
        return Ok(out.finish());
      }
      plan.advance();
      if window_low.as_slice() <= begin {
        break;
      }
      high = window_low;
    }
    Ok(out.finish())
  }
  pub(super) async fn base_scan(
    &mut self,
    begin: &[u8],
    end: &[u8],
    page: u32,
    base_ts: Option<u64>,
    reverse: bool,
  ) -> Result<PairLi> {
    if let Some(ts) = base_ts {
      let req = ScanReq {
        begin: begin.to_vec(),
        end: end.to_vec(),
        limit: page,
        ts,
        mode: self.scan_read_mode(begin, end),
        busy_threshold_ms: 0,
        not_fill_cache: false,
        request_source: self
          .request_source
          .clone()
          .unwrap_or_else(|| LocalHipStr::from("internal_sql")),
        budget: self.budget,
        now: Instant::now(),
      };
      Ok(if reverse {
        self.backend.scan_reverse(req).await?
      } else {
        self.backend.scan(req).await?
      })
    } else {
      let result = if reverse {
        self.txn.scan_reverse(begin, end, page).await
      } else {
        self.txn.scan(begin, end, page).await
      }
      .map_err(Error::from);
      self.settle(result)
    }
  }
}
