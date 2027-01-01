//! Snapshot reads and the bounded `READ COMMITTED` retry loop.
//!
//! Conflicting reads retry at a fresh timestamp within a bounded count; a
//! paged scan restarts from its begin key so one statement keeps one snapshot.

mod window;

use anydb_base::tso_to_hlc_u64;
use anydb_spi_kv::{KvErr, KvStore, KvTxn, WriteCond};
use anydb_tuple::KeyBuf;
use ordkey::next_key;

use super::{
  SqlTxn,
  batch_lock::{dedup_key_slices, expand_out},
  merge::{self, MergeOut, PairLi, fill_value_li, scan_limit},
  types::{RC_RETRY_MAX, ScanScope, SsiRange, TxnLifecycle},
};
use crate::error::{Error, Result};

impl<B: KvStore> SqlTxn<B> {
  /// Whether a pipelined flush already persisted `key` in the KV write buffer.
  #[inline]
  pub fn is_flushed_key(&self, key: &[u8]) -> bool {
    self
      .write_ref()
      .is_some_and(|state| state.flushed.contains_key(key))
  }

  /// Begins the snapshot of one statement.
  pub async fn begin_stmt_snapshot(&mut self) -> Result<()> {
    if !self.isolation.is_read_committed() {
      return Ok(());
    }
    self.guard()?;
    let _ = self.pin_fresh_stmt_txn().await?;
    Ok(())
  }
  /// Pins a fresh statement snapshot transaction, rolling back any stale handle.
  async fn pin_fresh_stmt_txn(&mut self) -> Result<u64> {
    let (ts, probe) = self.fresh_ts_txn().await?;
    let prev = self.stmt_txn.take();
    let resolved_ts = if ts >= self.start_ts() {
      self.stmt_txn = Some(probe);
      ts
    } else {
      let _ = probe.rollback().await;
      self.start_ts()
    };
    if let Some(old) = prev {
      let _ = old.rollback().await;
    }
    self.observe_clock_ts(resolved_ts);
    self.stmt_ts = Some(resolved_ts);
    Ok(resolved_ts)
  }
  /// Ends the snapshot pinned by [`Self::begin_stmt_snapshot`] and rolls back
  /// any pinned probe transactions.
  pub async fn end_stmt_snapshot(&mut self) {
    let pair = self.detach_stmt_snapshot();
    Self::rollback_stmt_txn_pair(pair).await;
  }
  /// Clears statement snapshot timestamps and detaches both primary and system
  /// probe transactions so callers holding a borrow can drop it before rollback.
  #[inline]
  #[must_use]
  pub fn detach_stmt_snapshot(&mut self) -> (Option<B::Txn>, Option<B::Txn>) {
    self.stmt_ts = None;
    let primary = self.stmt_txn.take();
    let system = self.system.as_mut().and_then(|sys| {
      sys.stmt_ts = None;
      sys.stmt_txn.take()
    });
    (primary, system)
  }
  /// Explicitly rolls back detached primary and system statement probe transactions.
  pub async fn rollback_stmt_txn_pair(pair: (Option<B::Txn>, Option<B::Txn>)) {
    if let Some(tx) = pair.0 {
      let _ = tx.rollback().await;
    }
    if let Some(tx) = pair.1 {
      let _ = tx.rollback().await;
    }
  }
  /// Snapshot timestamp pinned for the current statement.
  #[inline]
  pub fn stmt_read_ts(&self) -> u64 {
    self.stmt_ts.unwrap_or_else(|| self.start_ts())
  }
  /// Whether a statement snapshot is currently pinned on this transaction.
  #[inline]
  pub const fn has_stmt_snapshot(&self) -> bool {
    self.stmt_ts.is_some()
  }
  /// Pins the snapshot of an autocommit statement to its transaction start,
  /// rolling back any previously pinned probe transaction first.
  pub async fn pin_autocommit_snapshot(&mut self) -> Result<()> {
    if !self.isolation.is_read_committed() {
      return Ok(());
    }
    self.guard()?;
    if let Some(old) = self.stmt_txn.take() {
      let _ = old.rollback().await;
    }
    self.stmt_ts = Some(self.start_ts());
    Ok(())
  }
  /// Whether an autocommit statement left no storage state to finish.
  pub fn is_autocommit_read_pristine(&self) -> bool {
    self.lifecycle == TxnLifecycle::Active
      && self.system.is_none()
      && self.isolation.is_read_committed()
      && self
        .write_ref()
        .is_none_or(|state| state.overlay.is_empty() && state.lock_mode.is_empty())
      && !self.is_flushed()
      && self.notice_li.is_empty()
  }
  async fn read_ts(&self) -> Result<u64> {
    if !self.isolation.is_read_committed() {
      return Ok(self.start_ts());
    }
    match self.stmt_ts {
      Some(ts) => Ok(ts),
      None => Ok(self.fresh_ts().await?.max(self.start_ts())),
    }
  }
  async fn refresh_read_ts(&mut self) -> Result<u64> {
    if self.stmt_ts.is_some() {
      return self.pin_fresh_stmt_txn().await;
    }
    let ts = self.fresh_ts().await?.max(self.start_ts());
    self.observe_clock_ts(ts);
    Ok(ts)
  }
  /// Returns a live KV transaction pinned to `ts` when reading through it
  /// cannot observe local writes already applied to `self.txn`.
  pub(crate) fn snapshot_reader_txn(&self, ts: u64) -> Option<&B::Txn> {
    let target = tso_to_hlc_u64(ts);
    if let Some(tx) = self
      .stmt_txn
      .as_ref()
      .filter(|tx| self.stmt_ts == Some(ts) && tx.start_ts() == target)
    {
      return Some(tx);
    }
    if self.read_hlc.is_none()
      && self.lifecycle == TxnLifecycle::Active
      && !self.is_flushed()
      && self.write_ref().is_none_or(|w| !w.has_kv_write)
    {
      return self.txn.as_ref().filter(|tx| tx.start_ts() == target);
    }
    None
  }
  fn check_retry_budget(&self) -> Result<()> {
    self
      .budget
      .expired_kind_now()
      .map_or(Ok(()), |kind| Err(Error::Timeout(kind)))
  }
  #[inline]
  fn can_rc_retry(&self, attempt: u32) -> bool {
    self.enable_rc_check_ts && attempt < RC_RETRY_MAX
  }
  async fn snapshot_get(&self, key: &[u8], ts: u64) -> Result<Option<Vec<u8>>> {
    let deadline = self.budget.effective_deadline_checked()?;
    if let Some(tx) = self.snapshot_reader_txn(ts) {
      return Ok(tx.get(key, deadline).await?);
    }
    Ok(
      self
        .backend
        .get(key, Some(tso_to_hlc_u64(ts)), deadline)
        .await?,
    )
  }
  /// Reads a key batch directly from storage at a statement snapshot.
  pub(super) async fn snapshot_batch_get(
    &self,
    key_li: &[&[u8]],
    ts: u64,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    let deadline = self.budget.effective_deadline_checked()?;
    if let Some(tx) = self.snapshot_reader_txn(ts) {
      return Ok(tx.batch_get(key_li, deadline).await?);
    }
    Ok(
      self
        .backend
        .batch_get(key_li, Some(tso_to_hlc_u64(ts)), deadline)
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
    if let Some((value, _)) = self.write_ref().and_then(|state| state.flushed.get(key)) {
      let value = value.clone();
      if self.isolation.is_serializable() {
        self.write().read_key_li.insert(KeyBuf::from_slice(key));
      }
      return Ok(value);
    }
    if let Err(err) = self.observe_key_fence(key) {
      return self.settle(Err(err));
    }
    let value = if self.isolation.is_read_committed() {
      let result = self.rc_get(key).await;
      self.settle(result)?
    } else if let Some(hlc) = self.read_hlc {
      let deadline = self.budget.effective_deadline_checked()?;
      let result = self
        .backend
        .get(key, Some(hlc), deadline)
        .await
        .map_err(Error::from);
      self.settle(result)?
    } else {
      let deadline = self.budget.effective_deadline_checked()?;
      let result = self
        .active_txn()?
        .get(key, deadline)
        .await
        .map_err(Error::from);
      self.settle(result)?
    };
    if self.isolation.is_serializable() {
      self.write().read_key_li.insert(KeyBuf::from_slice(key));
    }
    self.record_read(value.as_deref().into_iter().map(|raw| (key, raw)));
    Ok(value)
  }
  /// Verifies every pending `IfAbsent`/`IfPresent` precondition against committed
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
        let cond = match state.base_cond.get(key).map(|(_, cond)| *cond) {
          Some(cond) if cond != WriteCond::None => cond,
          _ => last.cond,
        };
        let not_exist = match cond {
          WriteCond::IfAbsent => true,
          WriteCond::IfPresent => false,
          WriteCond::None | WriteCond::IfVersion(_) => continue,
        };
        key_li.push(key.as_slice().to_vec());
        not_exist_flag_li.push(not_exist);
      }
    }
    if key_li.is_empty() {
      return Ok(());
    }
    let rc = self.isolation.is_read_committed();
    let mut ts = if rc {
      self.read_ts().await?
    } else {
      self.start_ts()
    };
    let ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    let mut attempt = 0;
    let value_li = loop {
      match self.snapshot_batch_get(&ref_li, ts).await {
        Err(Error::Kv(KvErr::Conflict)) if rc && self.can_rc_retry(attempt) => {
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
          KvErr::AlreadyExists
        } else {
          KvErr::KeyNotFound
        };
        return Err(Error::Kv(err));
      }
    }
    Ok(())
  }
  async fn rc_get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    let mut ts = self.read_ts().await?;
    let mut attempt = 0;
    loop {
      match self.snapshot_get(key, ts).await {
        Err(Error::Kv(KvErr::Conflict)) if self.can_rc_retry(attempt) => {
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
    let ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    self.batch_get_slices(&ref_li).await
  }
  /// Reads a batch of key slices through the overlay and the transaction snapshot.
  pub async fn batch_get_slices(&mut self, key_li: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>> {
    self.guard()?;
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    let (unique_key_li, input_slot_li) = dedup_key_slices(key_li);
    let mut unique_out: Vec<Option<Vec<u8>>> = Vec::with_capacity(unique_key_li.len());
    let mut missing_slot_li = Vec::with_capacity(unique_key_li.len());
    for (slot, &key) in unique_key_li.iter().enumerate() {
      if let Some(stack) = self.write_ref().and_then(|state| state.overlay.get(key)) {
        unique_out.push(stack.last().and_then(|entry| entry.value.clone()));
      } else if let Some((value, _)) = self.write_ref().and_then(|state| state.flushed.get(key)) {
        unique_out.push(value.clone());
      } else {
        unique_out.push(None);
        missing_slot_li.push(slot);
      }
    }
    if missing_slot_li.is_empty() {
      return Ok(if unique_key_li.len() == key_li.len() {
        unique_out
      } else {
        expand_out(&unique_out, &input_slot_li)
      });
    }
    let mut sub_li: Vec<&[u8]> = Vec::with_capacity(missing_slot_li.len());
    for &slot in &missing_slot_li {
      if let Some(&key) = unique_key_li.get(slot) {
        if let Err(err) = self.observe_key_fence(key) {
          return self.settle(Err(err));
        }
        sub_li.push(key);
      }
    }
    let value_li = if self.isolation.is_read_committed() {
      let result = self.rc_batch_get(&sub_li).await;
      self.settle(result)?
    } else if let Some(hlc) = self.read_hlc {
      let deadline = self.budget.effective_deadline_checked()?;
      let result = self
        .backend
        .batch_get(&sub_li, Some(hlc), deadline)
        .await
        .map_err(Error::from);
      self.settle(result)?
    } else {
      let deadline = self.budget.effective_deadline_checked()?;
      let result = self
        .active_txn()?
        .batch_get(&sub_li, deadline)
        .await
        .map_err(Error::from);
      self.settle(result)?
    };
    self.record_read(
      sub_li
        .iter()
        .zip(&value_li)
        .filter_map(|(&key, value)| Some((key, value.as_deref()?))),
    );
    fill_value_li(&mut unique_out, &missing_slot_li, value_li);
    if self.isolation.is_serializable() {
      for &key in &sub_li {
        self.write().read_key_li.insert(KeyBuf::from_slice(key));
      }
    }
    Ok(if unique_key_li.len() == key_li.len() {
      unique_out
    } else {
      expand_out(&unique_out, &input_slot_li)
    })
  }
  async fn rc_batch_get(&mut self, key_li: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>> {
    let mut ts = self.read_ts().await?;
    let mut attempt = 0;
    loop {
      match self.snapshot_batch_get(key_li, ts).await {
        Err(Error::Kv(KvErr::Conflict)) if self.can_rc_retry(attempt) => {
          self.check_retry_budget()?;
          attempt += 1;
          ts = self.refresh_read_ts().await?;
        }
        other => return other,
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
    self.guard()?;
    if !end.is_empty() && begin >= end {
      return Ok(Vec::new());
    }
    if self.isolation.is_serializable() {
      let checked = self.validate_scan_scope(ScanScope::System, begin, end);
      self.settle(checked)?;
    }
    self.scan_untracked(begin, end, limit, reverse).await
  }

  /// Executes a snapshot scan without registering SSI predicate ranges.
  pub(super) async fn scan_untracked(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    reverse: bool,
  ) -> Result<PairLi> {
    let pair_li = self.scan_merged(begin, end, limit, reverse).await?;
    self.record_scan(pair_li.iter());
    Ok(pair_li)
  }

  /// Do not meter intermediate attempts or base rows displaced by local writes.
  async fn scan_merged(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    reverse: bool,
  ) -> Result<PairLi> {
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
    range_li: &[SsiRange],
    limit: u32,
    byte_max: usize,
  ) -> Result<Vec<(PairLi, bool)>> {
    self.guard()?;
    let range_cnt = range_li.len();
    let mut remaining = byte_max;
    let mut out_li = Vec::with_capacity(range_cnt);
    for (index, (begin, end)) in range_li.iter().enumerate() {
      let pair_li = self.scan_merged(begin, end, limit, false).await?;
      let left = range_cnt.saturating_sub(index).max(1);
      let quota = if byte_max == 0 {
        0
      } else {
        remaining.div_ceil(left).max(1)
      };
      let (kept, has_more, used) = trim_page(pair_li, limit, quota, end);
      remaining = remaining.saturating_sub(used);
      out_li.push((kept, has_more));
    }
    // Charge only complete, byte-trimmed pages. Their tails belong to the next call.
    self.record_scan(out_li.iter().flat_map(|(page, _)| page));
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
        Err(Error::Kv(KvErr::Conflict)) if ts.is_some() && self.can_rc_retry(attempt) => {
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
}

/// Trims one fetched range page to the row, byte and range-end bounds.
///
/// Returns retained rows, continuation flag and consumed bytes. The first row
/// is always kept so a bounded page still advances.
fn trim_page(
  mut pair_li: PairLi,
  limit: u32,
  byte_max: usize,
  end: &[u8],
) -> (PairLi, bool, usize) {
  let fetched = pair_li.len();
  if fetched == 0 {
    return (pair_li, false, 0);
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
  pair_li.truncate(keep);
  let limit_cap = usize::try_from(limit).unwrap_or(usize::MAX);
  let row_stopped = limit_cap > 0 && fetched >= limit_cap;
  let mut has_more = byte_stopped || row_stopped;
  if has_more {
    if let Some((last, _)) = pair_li.last() {
      let next = next_key(last);
      if !end.is_empty() && next.as_slice() >= end {
        has_more = false;
      }
    } else {
      has_more = false;
    }
  }
  (pair_li, has_more, byte_cnt)
}
