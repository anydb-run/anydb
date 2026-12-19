//! Snapshot reads and the bounded `READ COMMITTED` retry loop.
//!
//! Conflicting reads retry at a fresh timestamp within a bounded count; a
//! paged scan restarts from its begin key so one statement keeps one snapshot.

use core::{mem, ops::Bound};
use std::time::Instant;

use anydb_base::next_key;
use anydb_kv::{GetReq, KvClient, KvError, ReadMode, ScanRange, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_tuple::KeyBuf;
use hipstr::LocalHipStr;

use super::{
  SqlTxn,
  merge::{
    self, FLUSHED_WINDOW_BYTE, MergeOut, PairLi, WindowPlan, fill_value_li, key_sub_li,
    pick_key_li, scan_limit,
  },
  types::{MutationOverlay, OverlayEntry, RC_RETRY_MAX, TxnLifecycle},
};
use crate::error::{Error, Result};

impl<B: KvClient> SqlTxn<B> {
  /// Whether a pipelined flush already persisted `key` in the KV write buffer.
  #[inline]
  pub fn is_flushed_key(&self, key: &[u8]) -> bool {
    self.txn.state().is_flushed_key(key)
  }

  /// Begins the snapshot of one statement.
  pub async fn begin_stmt_snapshot(&mut self) -> Result<()> {
    if !self.isolation.is_read_committed() {
      return Ok(());
    }
    self.guard()?;
    let ts = self.backend.tso().await?.max(self.start_ts());
    self.observe_clock_ts(ts);
    self.stmt_ts = Some(ts);
    Ok(())
  }
  /// Ends the snapshot pinned by [`Self::begin_stmt_snapshot`].
  #[inline]
  pub fn end_stmt_snapshot(&mut self) {
    self.stmt_ts = None;
  }
  /// Snapshot timestamp pinned for the current statement.
  #[inline]
  pub fn stmt_read_ts(&self) -> u64 {
    self.stmt_ts.unwrap_or_else(|| self.start_ts())
  }
  /// Pins the snapshot of an autocommit statement to its transaction start.
  pub fn pin_autocommit_snapshot(&mut self) -> Result<()> {
    if !self.isolation.is_read_committed() {
      return Ok(());
    }
    self.guard()?;
    self.stmt_ts = Some(self.start_ts());
    Ok(())
  }
  /// Whether an autocommit statement left no storage state to finish.
  pub fn is_autocommit_read_pristine(&self) -> bool {
    self.lifecycle == TxnLifecycle::Active
      && self.isolation.is_read_committed()
      && self
        .write_ref()
        .is_none_or(|state| state.overlay.is_empty() && state.lock_mode.is_empty())
      && !self.txn.state().is_flushed()
      && self.notice_li.is_empty()
  }
  async fn read_ts(&self) -> Result<u64> {
    if !self.isolation.is_read_committed() {
      return Ok(self.start_ts());
    }
    match self.stmt_ts {
      Some(ts) => Ok(ts),
      None => Ok(self.backend.tso().await?.max(self.start_ts())),
    }
  }
  async fn refresh_read_ts(&mut self) -> Result<u64> {
    let ts = self.backend.tso().await?.max(self.start_ts());
    self.observe_clock_ts(ts);
    if self.stmt_ts.is_some() {
      self.stmt_ts = Some(ts);
    }
    Ok(ts)
  }
  #[inline]
  const fn stmt_read_mode(&self) -> ReadMode {
    if self.enable_rc_check_ts {
      ReadMode::RcCheckTs
    } else {
      ReadMode::Leader
    }
  }
  #[inline]
  fn key_read_mode(&self, key: &[u8]) -> ReadMode {
    if self
      .write_ref()
      .is_some_and(|state| state.lock_mode.contains_key(key))
    {
      ReadMode::Leader
    } else {
      self.stmt_read_mode()
    }
  }
  fn scan_read_mode(&self, begin: &[u8], end: &[u8]) -> ReadMode {
    if self.stmt_read_mode() != ReadMode::RcCheckTs {
      return self.stmt_read_mode();
    }
    let locked = self.write_ref().is_some_and(|state| {
      state.lock_mode.keys().any(|key| {
        let key = key.as_slice();
        key >= begin && (end.is_empty() || key < end)
      })
    });
    if locked {
      ReadMode::Leader
    } else {
      ReadMode::RcCheckTs
    }
  }
  fn split_locked_pos(&self, key_li: &[Vec<u8>]) -> (Vec<usize>, Vec<usize>) {
    let mut locked_pos_li = Vec::new();
    let mut free_pos_li = Vec::new();
    for (position, key) in key_li.iter().enumerate() {
      if self
        .write_ref()
        .is_some_and(|state| state.lock_mode.contains_key(key.as_slice()))
      {
        locked_pos_li.push(position);
      } else {
        free_pos_li.push(position);
      }
    }
    (locked_pos_li, free_pos_li)
  }
  fn check_retry_budget(&self) -> Result<()> {
    self
      .budget
      .expired_kind(Instant::now())
      .map_or(Ok(()), |kind| Err(Error::Timeout(kind)))
  }
  #[inline]
  fn can_rc_retry(&self, attempt: u32) -> bool {
    self.enable_rc_check_ts && attempt < RC_RETRY_MAX
  }
  async fn snapshot_get(&self, key: &[u8], ts: u64, mode: ReadMode) -> Result<Option<Vec<u8>>> {
    let value_li = self
      .backend
      .get(GetReq {
        key_li: vec![key.to_vec()],
        ts,
        mode,
        budget: self.budget,
        now: Instant::now(),
        request_source: self.request_source.clone(),
      })
      .await?;
    Ok(value_li.into_iter().next().flatten())
  }
  /// Reads a key batch directly from storage at a statement snapshot.
  pub(super) async fn snapshot_batch_get(
    &self,
    key_li: &[Vec<u8>],
    ts: u64,
    mode: ReadMode,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    Ok(
      self
        .backend
        .get(GetReq {
          key_li: key_li.to_vec(),
          ts,
          mode,
          budget: self.budget,
          now: Instant::now(),
          request_source: self.request_source.clone(),
        })
        .await?,
    )
  }
  /// Reads one key through the overlay and the transaction snapshot.
  pub async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    self.guard()?;
    if let Some(stack) = self.write_ref().and_then(|state| state.overlay.get(key))
      && let Some(last) = stack.last()
    {
      return Ok(last.value.clone());
    }
    let flushed_key = self.txn.state().is_flushed_key(key);
    let value = if self.isolation.is_read_committed() && !flushed_key {
      let result = self.rc_get(key).await;
      self.settle(result)?
    } else {
      let result = self.txn.get(key).await.map_err(Error::from);
      self.settle(result)?
    };
    if self.isolation.is_serializable() {
      self.write().read_key_li.insert(KeyBuf::from_slice(key));
    }
    Ok(value)
  }
  /// Verifies every pending `NotExist`/`Exist` assertion against committed
  /// storage at the current statement snapshot.
  pub async fn verify_pending_assertion(&mut self) -> Result<()> {
    self.guard()?;
    let mut key_li = Vec::new();
    let mut not_exist_flag_li = Vec::new();
    if let Some(state) = self.write_ref() {
      for (key, stack) in &state.overlay {
        let Some(last) = stack.last() else {
          continue;
        };
        let assertion = state
          .base_assertion
          .get(key)
          .and_then(|(_, assertion)| *assertion)
          .or(last.assertion);
        let Some(assertion @ (Assertion::NotExist | Assertion::Exist)) = assertion else {
          continue;
        };
        key_li.push(key.as_slice().to_vec());
        not_exist_flag_li.push(assertion == Assertion::NotExist);
      }
    }
    if key_li.is_empty() {
      return Ok(());
    }
    let rc = self.isolation.is_read_committed();
    let (mut ts, mode) = if rc {
      (self.read_ts().await?, self.stmt_read_mode())
    } else {
      (self.start_ts(), self.kv_cfg.read_mode)
    };
    let mut attempt = 0;
    let value_li = loop {
      match self.snapshot_batch_get(&key_li, ts, mode).await {
        Err(Error::Kv(KvError::Conflict)) if rc && self.can_rc_retry(attempt) => {
          self.check_retry_budget()?;
          attempt += 1;
          ts = self.refresh_read_ts().await?;
        }
        other => break self.settle(other)?,
      }
    };
    for (flag, value) in not_exist_flag_li.into_iter().zip(value_li) {
      if flag == value.is_some() {
        let err = if flag {
          KvError::AlreadyExist
        } else {
          KvError::Conflict
        };
        return Err(Error::Kv(err));
      }
    }
    Ok(())
  }
  async fn rc_get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    let mode = self.key_read_mode(key);
    let mut ts = self.read_ts().await?;
    let mut attempt = 0;
    loop {
      match self.snapshot_get(key, ts, mode).await {
        Err(Error::Kv(KvError::Conflict)) if self.can_rc_retry(attempt) => {
          self.check_retry_budget()?;
          attempt += 1;
          ts = self.refresh_read_ts().await?;
        }
        other => return other,
      }
    }
  }
  /// Reads a batch of keys through the overlay and the transaction snapshot.
  pub async fn batch_get(&mut self, key_li: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
    self.guard()?;
    let mut out: Vec<Option<Vec<u8>>> = Vec::with_capacity(key_li.len());
    let mut missing_pos_li = Vec::with_capacity(key_li.len());
    for (position, key) in key_li.iter().enumerate() {
      match self
        .write_ref()
        .and_then(|state| state.overlay.get(key.as_slice()))
      {
        Some(stack) => out.push(stack.last().and_then(|entry| entry.value.clone())),
        None => {
          out.push(None);
          missing_pos_li.push(position);
        }
      }
    }
    if missing_pos_li.is_empty() {
      return Ok(out);
    }
    let value_li = if self.isolation.is_read_committed() {
      // Flushed keys stay on the transaction snapshot while the rest of a
      // `READ COMMITTED` statement reads at its own timestamp.
      let mut rc_idx_li = Vec::new();
      let mut txn_idx_li = Vec::new();
      for (index, &position) in missing_pos_li.iter().enumerate() {
        if self.txn.state().is_flushed_key(&key_li[position]) {
          txn_idx_li.push(index);
        } else {
          rc_idx_li.push(index);
        }
      }
      let mut value_li = vec![None; missing_pos_li.len()];
      if !txn_idx_li.is_empty() {
        let sub_li = key_sub_li(key_li, &missing_pos_li, &txn_idx_li);
        let result = self.txn.batch_get(&sub_li).await.map_err(Error::from);
        let fetched = self.settle(result)?;
        fill_value_li(&mut value_li, &txn_idx_li, fetched);
      }
      if !rc_idx_li.is_empty() {
        let sub_li = key_sub_li(key_li, &missing_pos_li, &rc_idx_li);
        let result = self.rc_batch_get(sub_li).await;
        fill_value_li(&mut value_li, &rc_idx_li, self.settle(result)?);
      }
      value_li
    } else {
      let sub_li: Vec<Vec<u8>> = missing_pos_li
        .iter()
        .map(|&position| key_li[position].clone())
        .collect();
      let result = self.txn.batch_get(&sub_li).await.map_err(Error::from);
      self.settle(result)?
    };
    fill_value_li(&mut out, &missing_pos_li, value_li);
    if self.isolation.is_serializable() {
      for &position in &missing_pos_li {
        self
          .write()
          .read_key_li
          .insert(KeyBuf::from_slice(&key_li[position]));
      }
    }
    Ok(out)
  }
  async fn rc_batch_get(&mut self, key_li: Vec<Vec<u8>>) -> Result<Vec<Option<Vec<u8>>>> {
    let (locked_pos_li, free_pos_li) = self.split_locked_pos(&key_li);
    let mut ts = self.read_ts().await?;
    let mut attempt = 0;
    loop {
      let mut value_li = vec![None; key_li.len()];
      if !locked_pos_li.is_empty() {
        let sub_li = pick_key_li(&key_li, &locked_pos_li);
        let result = self.snapshot_batch_get(&sub_li, ts, ReadMode::Leader).await;
        fill_value_li(&mut value_li, &locked_pos_li, self.settle(result)?);
      }
      if free_pos_li.is_empty() {
        return Ok(value_li);
      }
      let sub_li = pick_key_li(&key_li, &free_pos_li);
      let result = self
        .snapshot_batch_get(&sub_li, ts, self.stmt_read_mode())
        .await;
      match result {
        Err(Error::Kv(KvError::Conflict)) if self.can_rc_retry(attempt) => {
          self.check_retry_budget()?;
          attempt += 1;
          ts = self.refresh_read_ts().await?;
        }
        other => {
          fill_value_li(&mut value_li, &free_pos_li, self.settle(other)?);
          return Ok(value_li);
        }
      }
    }
  }
  /// Scans a logical range, merging the local overlay over the snapshot.
  pub async fn scan(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    self.scan_dir(begin, end, limit, false).await
  }
  /// Scans a logical range in descending key order, merging the local overlay
  pub async fn scan_reverse(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    self.scan_dir(begin, end, limit, true).await
  }
  async fn scan_dir(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    reverse: bool,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let pair_li = self.scan_untracked(begin, end, limit, reverse).await?;
    if !end.is_empty() && begin >= end {
      return Ok(pair_li);
    }
    if self.isolation.is_serializable() {
      let (eff_begin, eff_end) =
        super::ssi::effective_scan_bounds(begin, end, limit, reverse, &pair_li);
      let tracked = self.track_scan_epoch(&eff_begin, &eff_end).await;
      self.settle(tracked)?;
    }
    Ok(pair_li)
  }

  /// Executes a snapshot scan without registering SSI predicate ranges.
  pub(super) async fn scan_untracked(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    reverse: bool,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    self.guard()?;
    if reverse && end.is_empty() {
      return self.settle(Err(Error::Unsupported("unbounded reverse scan")));
    }
    if !end.is_empty() && begin >= end {
      return Ok(Vec::new());
    }
    let (cap, page) = scan_limit(limit);
    let result = self.scan_retry(begin, end, cap, page, reverse).await;
    self.settle(result)
  }

  /// Scans one bounded page from several ranges at one snapshot.
  ///
  /// Each range returns its rows and whether another page may follow. Every
  /// page is bounded by `limit` rows per range and by `byte_max` key/value
  /// bytes shared across all ranges. The first row of each non-empty range is
  /// always kept so an oversized row still makes progress. Local overlays and
  /// `READ COMMITTED` snapshots keep the sequential merge path.
  pub(super) async fn scan_untracked_multi_page(
    &mut self,
    range_li: &[ScanRange],
    limit: u32,
    byte_max: usize,
  ) -> Result<Vec<(PairLi, bool)>> {
    self.guard()?;
    let pair_li_li = if self.isolation.is_read_committed()
      || self.overlay().is_some_and(|overlay| !overlay.is_empty())
    {
      let mut out_li = Vec::with_capacity(range_li.len());
      for (begin, end) in range_li {
        out_li.push(self.scan_untracked(begin, end, limit, false).await?);
      }
      out_li
    } else {
      let (cap, _) = scan_limit(limit);
      let txn_limit = u32::try_from(cap).unwrap_or(u32::MAX);
      let result = self.txn.scan_multi(range_li, txn_limit).await.map_err(Error::from);
      self.settle(result)?
    };
    let range_cnt = range_li.len();
    let mut remaining = byte_max;
    let mut out_li = Vec::with_capacity(range_cnt);
    for (index, (pair_li, (_, end))) in pair_li_li.into_iter().zip(range_li).enumerate() {
      let left = range_cnt.saturating_sub(index).max(1);
      let quota = if byte_max == 0 {
        0
      } else {
        remaining.div_ceil(left).max(1)
      };
      let (kept, has_more) = trim_page(pair_li, limit, quota, end);
      if byte_max != 0 {
        let used = kept.iter().fold(0usize, |sum, (key, raw)| {
          sum
            .saturating_add(key.len())
            .saturating_add(raw.len())
        });
        remaining = remaining.saturating_sub(used);
      }
      out_li.push((kept, has_more));
    }
    Ok(out_li)
  }
  async fn scan_retry(
    &mut self,
    begin: &[u8],
    end: &[u8],
    cap: usize,
    page: u32,
    reverse: bool,
  ) -> Result<PairLi> {
    let mut ts = if self.isolation.is_read_committed() {
      Some(self.read_ts().await?)
    } else {
      None
    };
    let mut attempt = 0;
    loop {
      let result = match ts {
        None => self.scan_plain(begin, end, (cap, page), reverse).await,
        Some(stmt_ts) => {
          if reverse {
            self
              .scan_reverse_window(begin, end, (cap, page), stmt_ts)
              .await
          } else {
            self
              .scan_forward_window(begin, end, (cap, page), stmt_ts)
              .await
          }
        }
      };
      match result {
        Err(Error::Kv(KvError::Conflict)) if ts.is_some() && self.can_rc_retry(attempt) => {
          self.check_retry_budget()?;
          attempt += 1;
          ts = Some(self.refresh_read_ts().await?);
        }
        other => return other,
      }
    }
  }

  /// Streams snapshot pages and merges the local overlay without partitioning
  /// flushed keys: the KV transaction already merges its flushed write set.
  async fn scan_plain(
    &mut self,
    begin: &[u8],
    end: &[u8],
    cap_page: (usize, u32),
    reverse: bool,
  ) -> Result<PairLi> {
    let (cap, page) = cap_page;
    let mut out = MergeOut::new(cap);
    let mut overlay_cursor = None;
    let mut cursor = if reverse {
      end.to_vec()
    } else {
      begin.to_vec()
    };
    loop {
      if out.is_full() {
        return Ok(out.finish());
      }
      let base = if reverse {
        self.base_scan(begin, &cursor, page, None, true).await?
      } else {
        self.base_scan(&cursor, end, page, None, false).await?
      };
      let exhausted = base.len() < page as usize;
      let last = base.last().map(|(key, _)| key.clone());
      let overlay_opt = self.overlay().filter(|overlay| !overlay.is_empty());
      let full = if reverse {
        merge::merge_reverse(
          overlay_opt,
          &mut out,
          base,
          begin,
          &mut overlay_cursor,
          &cursor,
        )
      } else {
        merge::merge_forward(
          overlay_opt,
          &mut out,
          base,
          &cursor,
          &mut overlay_cursor,
          end,
        )
      };
      if full {
        return Ok(out.finish());
      }
      if exhausted {
        let overlay_opt = self.overlay().filter(|overlay| !overlay.is_empty());
        if reverse {
          merge::drain_reverse(overlay_opt, &mut out, begin, &overlay_cursor, &cursor);
        } else {
          merge::drain_forward(overlay_opt, &mut out, &cursor, &overlay_cursor, end);
        }
        return Ok(out.finish());
      }
      let Some(last) = last else {
        break;
      };
      if reverse {
        if last.as_slice() <= begin || last.as_slice() >= cursor.as_slice() {
          break;
        }
        cursor = last;
      } else {
        let next = next_key(&last);
        if (!end.is_empty() && next.as_slice() >= end) || next <= cursor {
          break;
        }
        cursor = next;
      }
    }
    let overlay_opt = self.overlay().filter(|overlay| !overlay.is_empty());
    if reverse {
      merge::drain_reverse(overlay_opt, &mut out, begin, &overlay_cursor, &cursor);
    } else {
      merge::drain_forward(overlay_opt, &mut out, &cursor, &overlay_cursor, end);
    }
    Ok(out.finish())
  }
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
  async fn scan_forward_window(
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
  async fn scan_reverse_window(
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
  async fn base_scan(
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

/// Trims one fetched range page to the row, byte and range-end bounds.
///
/// Returns the kept rows and whether the range may continue past the last kept
/// key. The first row is always kept so a bounded page still advances.
fn trim_page(mut pair_li: PairLi, limit: u32, byte_max: usize, end: &[u8]) -> (PairLi, bool) {
  let fetched = pair_li.len();
  if fetched == 0 {
    return (pair_li, false);
  }
  let mut keep = 0usize;
  let mut byte_cnt = 0usize;
  for (key, raw) in &pair_li {
    let row_byte = key.len().saturating_add(raw.len());
    if keep > 0 && byte_max > 0 && byte_cnt.saturating_add(row_byte) > byte_max {
      break;
    }
    byte_cnt = byte_cnt.saturating_add(row_byte);
    keep += 1;
  }
  let byte_stopped = keep < fetched;
  let last_key = pair_li
    .get(keep.saturating_sub(1))
    .map(|(key, _)| key.clone());
  pair_li.truncate(keep);
  let limit_cap = usize::try_from(limit).unwrap_or(usize::MAX);
  let row_stopped = limit_cap > 0 && fetched >= limit_cap;
  let mut has_more = byte_stopped || row_stopped;
  if has_more {
    if let Some(last) = last_key {
      let next = next_key(&last);
      if !end.is_empty() && next.as_slice() >= end {
        has_more = false;
      }
    } else {
      has_more = false;
    }
  }
  (pair_li, has_more)
}
