//! Snapshot reads and the bounded `READ COMMITTED` retry loop.
//!
//! A `READ COMMITTED` statement may observe a newer commit than its pinned
//! snapshot; TiKV reports that through `KvError::Conflict`. Each read retries a
//! bounded number of times at a fresh timestamp. A paged scan restarts from its
//! original begin key after a refresh, so every page of one statement reads the
//! same snapshot instead of tearing at a page boundary.

use core::ops::Bound;
use std::time::Instant;

use anydb_base::TimeoutBudget;
use anydb_kv::{GetReq, KvClient, KvError, ReadMode, ScanReq};
use anydb_tuple::KeyBuf;
use hipstr::LocalHipStr;

use super::{
  SqlTxn,
  types::{MutationOverlay, RC_RETRY_MAX, SCAN_PAGE_MAX, TxnStateTag},
};
use crate::error::{Error, Result};

/// One logical key/value pair returned by a snapshot scan.
pub(super) type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

/// One overlay entry as seen by a merge cursor.
type OverlayPair<'a> = (&'a [u8], Option<&'a [u8]>);

/// Borrowed overlay range bound.
type OverlayBound<'a> = (Bound<&'a [u8]>, Bound<&'a [u8]>);

/// One snapshot scan request issued by a statement-level read.
struct ScanArg<'a> {
  begin: &'a [u8],
  end: &'a [u8],
  limit: u32,
  ts: u64,
  mode: ReadMode,
  budget: TimeoutBudget,
}

impl<B: KvClient> SqlTxn<B> {
  /// Begins the snapshot of one statement.
  ///
  /// `READ COMMITTED` statements read the latest committed data: this pins one
  /// timestamp for the whole statement, which subsequent [`Self::get`],
  /// [`Self::batch_get`], [`Self::scan`] and [`Self::scan_reverse`] calls
  /// reuse. Repeatable-read and serializable transactions keep the transaction
  /// snapshot.
  pub async fn begin_stmt_snapshot(&mut self) -> Result<()> {
    if !self.isolation.is_read_committed() {
      return Ok(());
    }
    self.guard()?;
    self.stmt_ts = Some(self.backend.tso().await?.max(self.start_ts()));
    Ok(())
  }

  /// Ends the snapshot pinned by [`Self::begin_stmt_snapshot`].
  #[inline]
  pub fn end_stmt_snapshot(&mut self) {
    self.stmt_ts = None;
  }

  /// Pins the snapshot of an autocommit statement to its transaction start.
  ///
  /// An autocommit statement opens its transaction immediately before it runs,
  /// so the start timestamp already denotes the latest committed data and a
  /// second PD TSO round-trip would only double the per-statement RPC count.
  /// Explicit transactions keep using [`Self::begin_stmt_snapshot`], which
  /// refreshes the statement snapshot to the latest commit.
  pub fn pin_autocommit_snapshot(&mut self) -> Result<()> {
    if !self.isolation.is_read_committed() {
      return Ok(());
    }
    self.guard()?;
    self.stmt_ts = Some(self.start_ts());
    Ok(())
  }

  /// Whether an autocommit statement left no storage state to finish.
  ///
  /// A read-only `READ COMMITTED` statement holds no overlay, lock, pipelined
  /// chunk or notice, so ending it needs neither a commit nor a rollback RPC.
  /// Serializable reads are excluded because their read set still has to be
  /// validated before the transaction can end.
  pub fn is_autocommit_read_pristine(&self) -> bool {
    self.state == TxnStateTag::Active
      && self.isolation.is_read_committed()
      && self
        .write_ref()
        .is_none_or(|state| state.overlay.is_empty() && state.lock_mode.is_empty())
      && !self.txn.state().flushed
      && self.notice_li.is_empty()
  }

  /// Snapshot timestamp the next read uses.
  async fn read_ts(&self) -> Result<u64> {
    if !self.isolation.is_read_committed() {
      return Ok(self.start_ts());
    }
    match self.stmt_ts {
      Some(ts) => Ok(ts),
      None => Ok(self.backend.tso().await?.max(self.start_ts())),
    }
  }

  /// Refreshes the statement snapshot after a `RcCheckTs` conflict.
  async fn refresh_read_ts(&mut self) -> Result<u64> {
    let ts = self.backend.tso().await?.max(self.start_ts());
    if self.stmt_ts.is_some() {
      self.stmt_ts = Some(ts);
    }
    Ok(ts)
  }

  /// Read routing mode of a statement-level snapshot.
  #[inline]
  const fn stmt_read_mode(&self) -> ReadMode {
    if self.enable_rc_check_ts {
      ReadMode::RcCheckTs
    } else {
      ReadMode::Leader
    }
  }

  /// Read routing mode of one statement key.
  ///
  /// A pessimistic lock this transaction already holds must not pass through
  /// `RcCheckTs`: the statement snapshot is never older than the transaction
  /// start timestamp, so the checker would report the transaction's own lock
  /// as `KeyLocked`. The lock keeps every other writer out, so no newer commit
  /// can race the key and a leader read is exact.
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

  /// Splits one key batch into locally locked and free positions.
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

  /// Fails when the bounded retry loop can no longer fit in the budget.
  fn check_retry_budget(&self) -> Result<()> {
    match self.budget.expired_kind(Instant::now()) {
      Some(kind) => Err(Error::Timeout(kind)),
      None => Ok(()),
    }
  }

  /// Whether another `RcCheckTs` retry is allowed.
  #[inline]
  fn can_rc_retry(&self, attempt: u32) -> bool {
    self.enable_rc_check_ts && attempt < RC_RETRY_MAX
  }

  /// Reads one key directly from storage at a statement snapshot.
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

  /// Scans one range directly from storage at a statement snapshot.
  async fn snapshot_scan(&self, arg: ScanArg<'_>, reverse: bool) -> Result<PairLi> {
    let req = ScanReq {
      begin: arg.begin.to_vec(),
      end: arg.end.to_vec(),
      limit: arg.limit,
      ts: arg.ts,
      mode: arg.mode,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: self
        .request_source
        .clone()
        .unwrap_or_else(|| LocalHipStr::from("internal_sql")),
      budget: arg.budget,
      now: Instant::now(),
    };
    Ok(if reverse {
      self.backend.scan_reverse(req).await?
    } else {
      self.backend.scan(req).await?
    })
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

  /// Reads one key at a `READ COMMITTED` snapshot with a bounded conflict retry.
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
  ///
  /// Keys already covered by the local overlay never reach storage, and the
  /// remaining keys are fetched in one snapshot round so multi-region
  /// `BatchPointGet` and `IndexLookUp` handle probes stay concurrent.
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
      // A `READ COMMITTED` statement reads at its own timestamp except for
      // keys this transaction already flushed, which must stay on the
      // transaction snapshot. Splitting the batch keeps both guarantees; a
      // whole-batch fallback to the transaction snapshot after one flush would
      // hide every concurrent commit from the statement.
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
        let key_sub_li = key_sub_li(key_li, &missing_pos_li, &txn_idx_li);
        let result = self.txn.batch_get(&key_sub_li).await.map_err(Error::from);
        for (index, value) in txn_idx_li.into_iter().zip(self.settle(result)?) {
          if let Some(slot) = value_li.get_mut(index) {
            *slot = value;
          }
        }
      }
      if !rc_idx_li.is_empty() {
        let key_sub_li = key_sub_li(key_li, &missing_pos_li, &rc_idx_li);
        let result = self.rc_batch_get(key_sub_li).await;
        for (index, value) in rc_idx_li.into_iter().zip(self.settle(result)?) {
          if let Some(slot) = value_li.get_mut(index) {
            *slot = value;
          }
        }
      }
      value_li
    } else {
      let key_sub_li: Vec<Vec<u8>> = missing_pos_li
        .iter()
        .map(|&position| key_li[position].clone())
        .collect();
      let result = self.txn.batch_get(&key_sub_li).await.map_err(Error::from);
      self.settle(result)?
    };
    for (&position, value) in missing_pos_li.iter().zip(value_li) {
      if let Some(slot) = out.get_mut(position) {
        *slot = value;
      }
    }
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

  /// Reads a batch at a `READ COMMITTED` snapshot with a bounded conflict retry.
  ///
  /// Keys this transaction already locked are read through the leader so their
  /// own pessimistic lock never surfaces as a conflict; the remaining keys keep
  /// the statement snapshot validation. A retry re-reads both halves at the
  /// refreshed timestamp, which keeps the batch on one consistent snapshot.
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
    self.guard()?;
    if !end.is_empty() && begin >= end {
      return Ok(Vec::new());
    }
    // A pipelined chunk already reached TiKV, where a snapshot scan cannot see
    // it; refusing is safer than silently returning a partial relation.
    if self.txn.state().flushed {
      return self.settle(Err(Error::Unsupported(
        "range scan after a pipelined flush",
      )));
    }
    let tracked = self.track_scan_epoch(begin, end).await;
    self.settle(tracked)?;
    let cap = scan_cap(limit);
    let page = scan_page(cap);
    let overlay = self.take_overlay();
    let result = self.scan_forward(&overlay, begin, end, cap, page).await;
    if let Some(state) = self.write.as_mut() {
      state.overlay = overlay;
    }
    self.settle(result)
  }

  /// Scans a logical range in descending key order, merging the local overlay
  /// over the snapshot.
  pub async fn scan_reverse(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    self.guard()?;
    if end.is_empty() {
      return self.settle(Err(Error::Unsupported("unbounded reverse scan")));
    }
    if begin >= end {
      return Ok(Vec::new());
    }
    if self.txn.state().flushed {
      return self.settle(Err(Error::Unsupported(
        "range scan after a pipelined flush",
      )));
    }
    let tracked = self.track_scan_epoch(begin, end).await;
    self.settle(tracked)?;
    let cap = scan_cap(limit);
    let page = scan_page(cap);
    let overlay = self.take_overlay();
    let result = self
      .scan_reverse_inner(&overlay, begin, end, cap, page)
      .await;
    if let Some(state) = self.write.as_mut() {
      state.overlay = overlay;
    }
    self.settle(result)
  }

  /// Scans pages of one forward statement snapshot.
  async fn scan_forward(
    &mut self,
    overlay: &MutationOverlay,
    begin: &[u8],
    end: &[u8],
    cap: usize,
    page: u32,
  ) -> Result<PairLi> {
    let mut attempt = 0;
    let mut base_ts = if self.isolation.is_read_committed() {
      Some(self.read_ts().await?)
    } else {
      None
    };
    loop {
      let mut out = Vec::new();
      let mut iter = overlay_iter(overlay, begin, end);
      let mut pending = iter.next();
      let mut cursor = begin.to_vec();
      let mut retry = false;
      loop {
        let base = match self.base_scan_once(&cursor, end, page, base_ts).await {
          Ok(base) => base,
          Err(Error::Kv(KvError::Conflict)) if base_ts.is_some() && self.can_rc_retry(attempt) => {
            retry = true;
            break;
          }
          Err(err) => return Err(err),
        };
        let exhausted = base.len() < page as usize;
        let last = base.last().map(|(key, _)| key.clone());
        let mut full = false;
        for (key, value) in base {
          while let Some((overlay_key, overlay_value)) = pending {
            if overlay_key >= key.as_slice() {
              break;
            }
            if !push_pair(&mut out, cap, overlay_key, overlay_value) {
              full = true;
              break;
            }
            pending = iter.next();
          }
          if full {
            break;
          }
          if let Some((overlay_key, overlay_value)) = pending
            && overlay_key == key.as_slice()
          {
            if !push_pair(&mut out, cap, overlay_key, overlay_value) {
              full = true;
            }
            pending = iter.next();
          } else if !push_pair(&mut out, cap, &key, Some(&value)) {
            full = true;
          }
          if full {
            break;
          }
        }
        if full || exhausted {
          break;
        }
        let Some(last) = last else {
          break;
        };
        let mut next = last;
        next.push(0);
        if (!end.is_empty() && next.as_slice() >= end) || next <= cursor {
          break;
        }
        cursor = next;
      }
      if retry {
        self.check_retry_budget()?;
        attempt += 1;
        base_ts = Some(self.refresh_read_ts().await?);
        continue;
      }
      while let Some((overlay_key, overlay_value)) = pending {
        if !push_pair(&mut out, cap, overlay_key, overlay_value) {
          break;
        }
        pending = iter.next();
      }
      if out.len() < cap {
        for (overlay_key, overlay_value) in iter {
          if !push_pair(&mut out, cap, overlay_key, overlay_value) {
            break;
          }
        }
      }
      out.truncate(cap);
      return Ok(out);
    }
  }

  /// Scans pages of one descending statement snapshot.
  async fn scan_reverse_inner(
    &mut self,
    overlay: &MutationOverlay,
    begin: &[u8],
    end: &[u8],
    cap: usize,
    page: u32,
  ) -> Result<PairLi> {
    let mut attempt = 0;
    let mut base_ts = if self.isolation.is_read_committed() {
      Some(self.read_ts().await?)
    } else {
      None
    };
    loop {
      let mut out = Vec::new();
      let mut iter = overlay_iter(overlay, begin, end).rev();
      let mut pending = iter.next();
      let mut cursor = end.to_vec();
      let mut retry = false;
      loop {
        let base = match self
          .base_scan_reverse_once(begin, &cursor, page, base_ts)
          .await
        {
          Ok(base) => base,
          Err(Error::Kv(KvError::Conflict)) if base_ts.is_some() && self.can_rc_retry(attempt) => {
            retry = true;
            break;
          }
          Err(err) => return Err(err),
        };
        let exhausted = base.len() < page as usize;
        let last = base.last().map(|(key, _)| key.clone());
        let prev_cursor = cursor.clone();
        let mut full = false;
        for (key, value) in base {
          while let Some((overlay_key, overlay_value)) = pending {
            if overlay_key <= key.as_slice() {
              break;
            }
            if !push_pair(&mut out, cap, overlay_key, overlay_value) {
              full = true;
              break;
            }
            pending = iter.next();
          }
          if full {
            break;
          }
          if let Some((overlay_key, overlay_value)) = pending
            && overlay_key == key.as_slice()
          {
            if !push_pair(&mut out, cap, overlay_key, overlay_value) {
              full = true;
            }
            pending = iter.next();
          } else if !push_pair(&mut out, cap, &key, Some(&value)) {
            full = true;
          }
          if full {
            break;
          }
        }
        if full || exhausted {
          break;
        }
        let Some(last) = last else {
          break;
        };
        if last.as_slice() <= begin || last.as_slice() >= prev_cursor.as_slice() {
          break;
        }
        cursor = last;
      }
      if retry {
        self.check_retry_budget()?;
        attempt += 1;
        base_ts = Some(self.refresh_read_ts().await?);
        continue;
      }
      while let Some((overlay_key, overlay_value)) = pending {
        if !push_pair(&mut out, cap, overlay_key, overlay_value) {
          break;
        }
        pending = iter.next();
      }
      if out.len() < cap {
        for (overlay_key, overlay_value) in iter {
          if !push_pair(&mut out, cap, overlay_key, overlay_value) {
            break;
          }
        }
      }
      out.truncate(cap);
      return Ok(out);
    }
  }

  /// Snapshot pairs of one forward page.
  async fn base_scan_once(
    &mut self,
    begin: &[u8],
    end: &[u8],
    page: u32,
    base_ts: Option<u64>,
  ) -> Result<PairLi> {
    if let Some(ts) = base_ts {
      self
        .snapshot_scan(
          ScanArg {
            begin,
            end,
            limit: page,
            ts,
            mode: self.stmt_read_mode(),
            budget: self.budget,
          },
          false,
        )
        .await
    } else {
      let result = self.txn.scan(begin, end, page).await.map_err(Error::from);
      self.settle(result)
    }
  }

  /// Snapshot pairs of one descending page.
  async fn base_scan_reverse_once(
    &mut self,
    begin: &[u8],
    end: &[u8],
    page: u32,
    base_ts: Option<u64>,
  ) -> Result<PairLi> {
    if let Some(ts) = base_ts {
      self
        .snapshot_scan(
          ScanArg {
            begin,
            end,
            limit: page,
            ts,
            mode: self.stmt_read_mode(),
            budget: self.budget,
          },
          true,
        )
        .await
    } else {
      let result = self
        .txn
        .scan_reverse(begin, end, page)
        .await
        .map_err(Error::from);
      self.settle(result)
    }
  }
}

/// Builds the key list of one request from a position list.
fn pick_key_li(key_li: &[Vec<u8>], pos_li: &[usize]) -> Vec<Vec<u8>> {
  pos_li.iter().map(|&pos| key_li[pos].clone()).collect()
}

/// Writes one fetched batch back into its original positions.
fn fill_value_li(out_li: &mut [Option<Vec<u8>>], pos_li: &[usize], value_li: Vec<Option<Vec<u8>>>) {
  for (&pos, value) in pos_li.iter().zip(value_li) {
    if let Some(slot) = out_li.get_mut(pos) {
      *slot = value;
    }
  }
}

/// Builds the key list of one request from a missing-position list.
fn key_sub_li(key_li: &[Vec<u8>], pos_li: &[usize], idx_li: &[usize]) -> Vec<Vec<u8>> {
  idx_li
    .iter()
    .map(|&index| key_li[pos_li[index]].clone())
    .collect()
}

/// Lazily merges overlay entries inside `[begin, end)`.
fn overlay_iter<'a>(
  overlay: &'a MutationOverlay,
  begin: &'a [u8],
  end: &'a [u8],
) -> impl DoubleEndedIterator<Item = OverlayPair<'a>> + 'a {
  let bound: OverlayBound<'a> = if end.is_empty() {
    (Bound::Included(begin), Bound::Unbounded)
  } else {
    (Bound::Included(begin), Bound::Excluded(end))
  };
  overlay.range::<[u8], _>(bound).filter_map(|(key, stack)| {
    stack
      .last()
      .map(|last| (key.as_slice(), last.value.as_deref()))
  })
}

/// Inclusive/exclusive scan capacity.
#[inline]
fn scan_cap(limit: u32) -> usize {
  if limit == 0 {
    u32::MAX as usize
  } else {
    limit as usize
  }
}

/// Forward/reverse page size.
#[inline]
fn scan_page(cap: usize) -> u32 {
  cap.min(SCAN_PAGE_MAX as usize).max(1) as u32
}

/// Appends one visible pair while the result still has room.
fn push_pair(out: &mut PairLi, cap: usize, key: &[u8], value: Option<&[u8]>) -> bool {
  if out.len() >= cap {
    return false;
  }
  if let Some(value) = value {
    out.push((key.to_vec(), value.to_vec()));
  }
  true
}
