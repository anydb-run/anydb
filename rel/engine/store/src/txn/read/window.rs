//! Bounded window overlay merging for `READ COMMITTED` scans.

use core::{mem, ops::Bound};

use anydb_base::tso_to_hlc_u64;
use anydb_spi_kv::{KeyRange, KvStore, KvTxn, WriteCond};
use anydb_tuple::KeyBuf;
use ordkey::next_key;

use super::super::{
  SqlTxn,
  merge::{self, FLUSHED_WINDOW_BYTE, MergeOut, PairLi, WindowPlan},
  types::{MutationOverlay, OverlayEntry},
};
use crate::error::{Error, Result};

type FlushedPair = (KeyBuf, Option<Vec<u8>>);

impl<B: KvStore> SqlTxn<B> {
  fn flushed_bound(&self, low: &[u8], high: &[u8], cap: usize, reverse: bool) -> Option<Vec<u8>> {
    let flushed = &self.write_ref()?.flushed;
    let stop = if high.is_empty() {
      Bound::Unbounded
    } else {
      Bound::Excluded(high)
    };
    let mut kth = None;
    let range = flushed.range::<[u8], _>((Bound::Included(low), stop));
    if reverse {
      for (index, (key, _)) in range.rev().enumerate() {
        if index == cap {
          return kth.map(<[u8]>::to_vec);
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
            cond: last.cond,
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
    let mut flushed_li: Vec<FlushedPair> = match self.write_ref() {
      Some(state) => {
        let stop = high.map_or(Bound::Unbounded, Bound::Excluded);
        state
          .flushed
          .range::<[u8], _>((Bound::Included(low), stop))
          .filter(|(key, _)| !local_window.contains_key(key.as_slice()))
          .map(|(key, (value, _))| (key.clone(), value.clone()))
          .collect()
      }
      None => Vec::new(),
    };
    if reverse {
      flushed_li.reverse();
    }
    let mut local_li: Vec<(KeyBuf, Vec<OverlayEntry>)> = local_window.into_iter().collect();
    if reverse {
      local_li.reverse();
    }
    let mut overlay = MutationOverlay::new();
    let mut row_cnt = 0_usize;
    let mut byte_cnt = 0_usize;
    let mut local_pos = 0_usize;
    let mut flushed_pos = 0_usize;
    let mut cut = None;
    while local_pos < local_li.len() || flushed_pos < flushed_li.len() {
      let take_local = match (local_li.get(local_pos), flushed_li.get(flushed_pos)) {
        (None, None) => break,
        (Some(_), None) => true,
        (None, Some(_)) => false,
        (Some((local_key, _)), Some((flushed_key, _))) => {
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
        let (key, value) = &mut flushed_li[flushed_pos];
        let value = mem::take(value);
        let row_byte = key.len().saturating_add(value.as_ref().map_or(0, Vec::len));
        plan.observe(row_byte);
        if row_cnt > 0 && byte_cnt.saturating_add(row_byte) > FLUSHED_WINDOW_BYTE {
          cut = Some(key.to_vec());
          break;
        }
        byte_cnt = byte_cnt.saturating_add(row_byte);
        row_cnt += 1;
        overlay.insert(
          key.clone(),
          vec![OverlayEntry {
            depth: 0,
            value,
            cond: WriteCond::None,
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
    let deadline = self.budget.effective_deadline_checked()?;
    let range = if reverse {
      KeyRange::reverse(begin, end, page as usize)
    } else {
      KeyRange::forward(begin, end, page as usize)
    };
    let pair_li: PairLi = if let Some(ts) = base_ts {
      let pair_li = if let Some(tx) = self.snapshot_reader_txn(ts) {
        tx.scan(&range, deadline).await?
      } else {
        self
          .backend
          .scan(&range, Some(tso_to_hlc_u64(ts)), deadline)
          .await?
      };
      pair_li
        .into_iter()
        .map(|pair| (pair.key, pair.val))
        .collect()
    } else if let Some(hlc) = self.read_hlc {
      let pair_li = self.backend.scan(&range, Some(hlc), deadline).await?;
      pair_li
        .into_iter()
        .map(|pair| (pair.key, pair.val))
        .collect()
    } else {
      let result = self
        .active_txn()?
        .scan(&range, deadline)
        .await
        .map(|pair_li| {
          pair_li
            .into_iter()
            .map(|pair| (pair.key, pair.val))
            .collect()
        })
        .map_err(Error::from);
      self.settle(result)?
    };
    for (key, _) in &pair_li {
      if let Err(err) = self.observe_key_fence(key) {
        return self.settle(Err(err));
      }
    }
    Ok(pair_li)
  }
}
