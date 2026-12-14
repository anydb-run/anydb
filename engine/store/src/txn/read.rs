//! Snapshot reads and the bounded `READ COMMITTED` retry loop.
//!
//! A `READ COMMITTED` statement may observe a newer commit than its pinned
//! snapshot; TiKV reports that through `KvError::Conflict`. Each read retries a
//! bounded number of times at a fresh timestamp. A paged scan restarts from its
//! original begin key after a refresh, so every page of one statement reads the
//! same snapshot instead of tearing at a page boundary.

use std::time::Instant;

use anydb_base::{TimeoutBudget, next_key};
use anydb_kv::{GetReq, KvClient, KvError, ReadMode, ScanReq};
use anydb_tuple::KeyBuf;
use hipstr::LocalHipStr;

use super::{
  SqlTxn,
  merge::{self, MergeOut, PairLi},
  types::{RC_RETRY_MAX, SCAN_PAGE_MAX, TxnLifecycle},
};
use crate::error::{Error, Result};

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
  ///
  /// `READ COMMITTED` returns the statement snapshot once
  /// [`Self::begin_stmt_snapshot`] (or [`Self::pin_autocommit_snapshot`])
  /// pinned one. Repeatable-read and serializable transactions keep the
  /// transaction snapshot. Callers that route a read outside [`Self::read_ts`],
  /// such as a pushed DAG, use this value so every part of one statement shares
  /// a view.
  #[inline]
  pub fn stmt_read_ts(&self) -> u64 {
    self.stmt_ts.unwrap_or_else(|| self.start_ts())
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
    self.lifecycle == TxnLifecycle::Active
      && self.isolation.is_read_committed()
      && self
        .write_ref()
        .is_none_or(|state| state.overlay.is_empty() && state.lock_mode.is_empty())
      && !self.txn.state().is_flushed()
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
    self.observe_clock_ts(ts);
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

  /// Read routing mode of one scanned range.
  ///
  /// A `RcCheckTs` scan must not run over a key this transaction already
  /// locked: the lock table would report the transaction's own lock as
  /// `KeyLocked`, which the retry loop cannot resolve. The held lock keeps
  /// every competing writer out of that key, so a leader scan stays exact.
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
    if self.txn.state().is_flushed() {
      return self.settle(Err(Error::Unsupported(
        "range scan after a pipelined flush",
      )));
    }
    let tracked = self.track_scan_epoch(begin, end).await;
    self.settle(tracked)?;
    let cap = scan_cap(limit);
    let page = scan_page(cap);
    let result = self.scan_forward(begin, end, cap, page).await;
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
    if self.txn.state().is_flushed() {
      return self.settle(Err(Error::Unsupported(
        "range scan after a pipelined flush",
      )));
    }
    let tracked = self.track_scan_epoch(begin, end).await;
    self.settle(tracked)?;
    let cap = scan_cap(limit);
    let page = scan_page(cap);
    let result = self.scan_reverse_inner(begin, end, cap, page).await;
    self.settle(result)
  }

  /// Scans pages of one forward statement snapshot.
  ///
  /// The overlay stays inside the transaction: every page fetch is awaited
  /// before the synchronous merge borrows it, so cancelling a scan future can
  /// never drop buffered local writes.
  async fn scan_forward(
    &mut self,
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
      let mut out = MergeOut::new(cap);
      let mut overlay_cursor: Option<Vec<u8>> = None;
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
        let full = merge::merge_forward(
          self.overlay(),
          &mut out,
          base,
          begin,
          &mut overlay_cursor,
          end,
        );
        if full || exhausted {
          break;
        }
        let Some(last) = last else {
          break;
        };
        let next = next_key(&last);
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
      merge::drain_forward(self.overlay(), &mut out, begin, &overlay_cursor, end);
      return Ok(out.finish());
    }
  }

  /// Scans pages of one descending statement snapshot.
  async fn scan_reverse_inner(
    &mut self,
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
      let mut out = MergeOut::new(cap);
      let mut overlay_cursor: Option<Vec<u8>> = None;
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
        let full = merge::merge_reverse(
          self.overlay(),
          &mut out,
          base,
          begin,
          &mut overlay_cursor,
          end,
        );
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
      merge::drain_reverse(self.overlay(), &mut out, begin, &overlay_cursor, end);
      return Ok(out.finish());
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
            mode: self.scan_read_mode(begin, end),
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
            mode: self.scan_read_mode(begin, end),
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
