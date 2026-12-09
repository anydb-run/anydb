//! Pessimistic locks and the `SAVEPOINT` stack.
//!
//! Every depth keeps an undo log of the keys whose lock mode it changed, so a
//! `ROLLBACK TO` releases only the locks acquired inside the subtransaction in
//! O(K). A shared lock upgraded to exclusive inside the subtransaction is
//! restored to shared instead of being dropped with it.

use core::slice::from_ref;
use std::{
  mem::take,
  time::{Duration, Instant},
};

use anydb_base::{LockStrength, LockWait, TimeoutBudget};
use anydb_kv::{KvBackend, KvError, TiKvTxn};
use anydb_tuple::KeyBuf;
use hipstr::LocalHipStr;
use ihash::{HashSet, HashSetExt};

use super::{
  SqlTxn,
  types::{HeldLockMode, RollbackReport, Savepoint, TxnStateTag},
};
use crate::error::{Error, Result};

impl SqlTxn {
  /// Acquires `FOR UPDATE` / `FOR SHARE` locks.
  ///
  /// `FOR UPDATE` and `FOR NO KEY UPDATE` take TiKV exclusive pessimistic
  /// locks; `FOR SHARE` and `FOR KEY SHARE` take TiKV 9 shared locks, which
  /// coexist with other shared holders and exclude exclusive writers.
  pub async fn lock_key_li(
    &mut self,
    key_li: &[Vec<u8>],
    strength: LockStrength,
    policy: LockWait,
  ) -> Result<Vec<Vec<u8>>> {
    let shared = is_shared(strength);
    self.guard()?;
    let Some(first) = key_li.first() else {
      return Ok(Vec::new());
    };
    self.txn.ensure_primary(first);
    let before = self.txn.state().for_update_ts;
    match policy {
      LockWait::Block => {
        let lock_guard = LockBudgetGuard::arm(&mut self.txn, self.budget, self.lock_wait_ms);
        let result = if shared {
          lock_guard.txn.lock_shared(key_li, false).await
        } else {
          lock_guard.txn.lock(key_li, false).await
        }
        .map_err(lock_error);
        drop(lock_guard);
        if let Err(err) = result {
          self.txn.refresh_primary();
          self.note_lock_failure(key_li, true);
          self.state = TxnStateTag::Failed;
          return Err(err);
        }
        self.mark_locked(key_li, shared);
        self.reject_force_conflict(before)?;
        Ok(key_li.to_vec())
      }
      LockWait::NoWait => {
        let result = if shared {
          self.txn.lock_shared(key_li, true).await
        } else {
          self.txn.lock(key_li, true).await
        }
        .map_err(lock_error);
        if let Err(err) = result {
          self.txn.refresh_primary();
          self.note_lock_failure(key_li, false);
          self.state = TxnStateTag::Failed;
          return Err(err);
        }
        self.mark_locked(key_li, shared);
        self.reject_force_conflict(before)?;
        Ok(key_li.to_vec())
      }
      LockWait::SkipLocked => {
        // Lock as many keys per round trip as the batch allows, splitting a
        // conflicting batch until the locked keys are isolated. A skipped key
        // must never shadow the key that is actually locked, so the probe key
        // becomes primary only while its own batch is attempted.
        let mut keep_li = vec![false; key_li.len()];
        let mut work_li: Vec<(usize, usize)> = vec![(0, key_li.len())];
        while let Some((begin, end)) = work_li.pop() {
          let Some(slice) = key_li.get(begin..end) else {
            continue;
          };
          let Some(first) = slice.first() else {
            continue;
          };
          self.txn.ensure_primary(first);
          let result = if shared {
            self.txn.lock_shared(slice, true).await
          } else {
            self.txn.lock(slice, true).await
          };
          match result {
            Ok(()) => {
              self.mark_locked(slice, shared);
              self.txn.refresh_primary();
              for slot in keep_li.get_mut(begin..end).unwrap_or_default() {
                *slot = true;
              }
            }
            Err(KvError::KeyLocked(_)) if slice.len() > 1 => {
              self.txn.refresh_primary();
              let mid = begin + slice.len() / 2;
              work_li.push((begin, mid));
              work_li.push((mid, end));
            }
            Err(KvError::KeyLocked(_)) => self.txn.refresh_primary(),
            Err(err) => {
              self.txn.refresh_primary();
              self.note_lock_failure(slice, false);
              self.state = TxnStateTag::Failed;
              return Err(lock_error(err));
            }
          }
        }
        self.reject_force_conflict(before)?;
        Ok(
          key_li
            .iter()
            .zip(keep_li)
            .filter(|(_, keep)| *keep)
            .map(|(key, _)| key.clone())
            .collect(),
        )
      }
    }
  }

  /// Locks one key and returns its value, or `None` when `SKIP LOCKED` skipped it.
  ///
  /// `FOR SHARE` / `FOR KEY SHARE` use TiKV 9 shared locks; the update
  /// strengths keep exclusive pessimistic locks.
  pub async fn get_for_update(
    &mut self,
    key: &[u8],
    strength: LockStrength,
    policy: LockWait,
  ) -> Result<Option<Vec<u8>>> {
    let shared = is_shared(strength);
    let key_buf = KeyBuf::from_slice(key);
    if self.overlay.contains_key(key) {
      let key_li = [key.to_vec()];
      let acquired = self.lock_key_li(&key_li, strength, policy).await?;
      if acquired.is_empty() {
        return Ok(None);
      }
      return Ok(
        self
          .overlay
          .get(key)
          .and_then(|stack| stack.last())
          .and_then(|entry| entry.value.clone()),
      );
    }
    self.guard()?;
    let key_vec = key.to_vec();
    let single = from_ref(&key_vec);
    self.txn.ensure_primary(key);
    let before = self.txn.state().for_update_ts;
    let mut val_li = match policy {
      LockWait::Block => {
        let lock_guard = LockBudgetGuard::arm(&mut self.txn, self.budget, self.lock_wait_ms);
        let result = lock_guard
          .txn
          .lock_and_fetch_li(single, false, shared)
          .await
          .map_err(lock_error);
        drop(lock_guard);
        match result {
          Ok(val_li) => val_li,
          Err(err) => {
            self.txn.refresh_primary();
            self.note_lock_failure(single, true);
            self.state = TxnStateTag::Failed;
            return Err(err);
          }
        }
      }
      LockWait::NoWait => match self.txn.lock_and_fetch_li(single, true, shared).await {
        Ok(val_li) => val_li,
        Err(err) => {
          self.txn.refresh_primary();
          self.note_lock_failure(single, false);
          self.state = TxnStateTag::Failed;
          return Err(lock_error(err));
        }
      },
      LockWait::SkipLocked => match self.txn.lock_and_fetch_li(single, true, shared).await {
        Ok(val_li) => val_li,
        Err(KvError::KeyLocked(_)) => {
          self.txn.refresh_primary();
          self.reject_force_conflict(before)?;
          return Ok(None);
        }
        Err(err) => {
          self.txn.refresh_primary();
          self.note_lock_failure(single, false);
          self.state = TxnStateTag::Failed;
          return Err(lock_error(err));
        }
      },
    };
    self.mark_locked(single, shared);
    self.txn.refresh_primary();
    self.reject_force_conflict(before)?;
    if self.isolation.is_serializable() {
      self.read_key_li.insert(key_buf);
    }
    Ok(val_li.pop().flatten())
  }

  /// Locks several keys and returns their latest committed values.
  ///
  /// The overlay wins over the snapshot for every key, and the remaining keys
  /// are fetched in one batched lock round, so a conflict probe that must
  /// inspect a primary key plus every maintained unique key pays one round
  /// trip. `SKIP LOCKED` falls back to one probe per key because a skipped key
  /// has no value while its neighbours in the same batch still lock normally.
  pub async fn batch_get_for_update(
    &mut self,
    key_li: &[Vec<u8>],
    strength: LockStrength,
    policy: LockWait,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    let shared = is_shared(strength);
    self.guard()?;
    let mut out: Vec<Option<Vec<u8>>> = vec![None; key_li.len()];
    let mut fetch_idx_li = Vec::with_capacity(key_li.len());
    let mut fetch_key_li = Vec::with_capacity(key_li.len());
    for (idx, key) in key_li.iter().enumerate() {
      if self.overlay.contains_key(key.as_slice()) {
        let single = [key.clone()];
        let acquired = self.lock_key_li(&single, strength, policy).await?;
        if !acquired.is_empty() {
          out[idx] = self
            .overlay
            .get(key.as_slice())
            .and_then(|stack| stack.last())
            .and_then(|entry| entry.value.clone());
        }
        continue;
      }
      fetch_idx_li.push(idx);
      fetch_key_li.push(key.clone());
    }
    if fetch_key_li.is_empty() {
      return Ok(out);
    }
    let Some(first) = fetch_key_li.first() else {
      return Ok(out);
    };
    self.txn.ensure_primary(first);
    let before = self.txn.state().for_update_ts;
    let value_li = match policy {
      LockWait::Block => {
        let lock_guard = LockBudgetGuard::arm(&mut self.txn, self.budget, self.lock_wait_ms);
        let result = lock_guard
          .txn
          .lock_and_fetch_li(&fetch_key_li, false, shared)
          .await
          .map_err(lock_error);
        drop(lock_guard);
        match result {
          Ok(value_li) => value_li,
          Err(err) => {
            self.txn.refresh_primary();
            self.note_lock_failure(&fetch_key_li, true);
            self.state = TxnStateTag::Failed;
            return Err(err);
          }
        }
      }
      LockWait::NoWait => match self
        .txn
        .lock_and_fetch_li(&fetch_key_li, true, shared)
        .await
      {
        Ok(value_li) => value_li,
        Err(err) => {
          self.txn.refresh_primary();
          self.note_lock_failure(&fetch_key_li, false);
          self.state = TxnStateTag::Failed;
          return Err(lock_error(err));
        }
      },
      LockWait::SkipLocked => {
        let mut value_li = Vec::with_capacity(fetch_key_li.len());
        for key in &fetch_key_li {
          let single = from_ref(key);
          self.txn.ensure_primary(key);
          match self.txn.lock_and_fetch_li(single, true, shared).await {
            Ok(value) => {
              self.mark_locked(single, shared);
              value_li.push(value.into_iter().next().flatten());
            }
            Err(KvError::KeyLocked(_)) => {
              self.txn.refresh_primary();
              value_li.push(None);
            }
            Err(err) => {
              self.txn.refresh_primary();
              self.note_lock_failure(single, false);
              self.state = TxnStateTag::Failed;
              return Err(lock_error(err));
            }
          }
        }
        self.reject_force_conflict(before)?;
        for ((idx, value), key) in fetch_idx_li.into_iter().zip(value_li).zip(fetch_key_li) {
          if self.isolation.is_serializable() {
            self.read_key_li.insert(KeyBuf::from_slice(&key));
          }
          out[idx] = value;
        }
        return Ok(out);
      }
    };
    self.mark_locked(&fetch_key_li, shared);
    self.txn.refresh_primary();
    self.reject_force_conflict(before)?;
    for ((idx, value), key) in fetch_idx_li.into_iter().zip(value_li).zip(fetch_key_li) {
      if self.isolation.is_serializable() {
        self.read_key_li.insert(KeyBuf::from_slice(&key));
      }
      out[idx] = value;
    }
    Ok(out)
  }

  /// Opens a savepoint at a new depth.
  pub fn savepoint(&mut self, name: &str) -> Result<u16> {
    self.guard()?;
    if self.depth == u16::MAX {
      self.state = TxnStateTag::Failed;
      return Err(Error::Unsupported("savepoint depth limit"));
    }
    self.depth += 1;
    self.ensure_depth_log(self.depth);
    self.savepoint_li.push(Savepoint {
      name: LocalHipStr::from(name),
      depth: self.depth,
    });
    Ok(self.depth)
  }

  /// Releases a savepoint and merges its writes into the parent depth.
  pub fn release_savepoint(&mut self, name: &str) -> Result<()> {
    self.guard()?;
    let depth = match self.find_savepoint(name) {
      Ok(depth) => depth,
      Err(err) => {
        self.state = TxnStateTag::Failed;
        return Err(err);
      }
    };
    let parent = depth.saturating_sub(1);
    let top = self.depth;
    for current in depth..=top {
      // Move the subtransaction's undo sets out of the stack instead of
      // cloning every key, then merge them into the parent depth.
      let overlay_key_li = self
        .overlay_log
        .get_mut(current as usize)
        .map(take)
        .unwrap_or_default();
      for key in overlay_key_li {
        if let Some(stack) = self.overlay.get_mut(&key) {
          for entry in stack.iter_mut() {
            if entry.depth >= depth {
              entry.depth = parent;
            }
          }
        }
        if let Some(parent_log) = self.overlay_log.get_mut(parent as usize) {
          parent_log.insert(key);
        }
      }
      let mode_li = self
        .lock_mode_log
        .get_mut(current as usize)
        .map(take)
        .unwrap_or_default();
      for (key, mode) in mode_li {
        if let Some(locked) = self.first_locked_depth.get_mut(&key)
          && *locked >= depth
        {
          *locked = parent;
        }
        if let Some(parent_log) = self.lock_mode_log.get_mut(parent as usize) {
          // Merging an inner shared re-lock must never downgrade the parent
          // depth's exclusive entry, or a later rollback would release the
          // outer exclusive lock.
          let merged = match parent_log.get(&key) {
            Some(HeldLockMode::Exclusive) => HeldLockMode::Exclusive,
            _ => mode,
          };
          parent_log.insert(key, merged);
        }
      }
    }
    for written_depth in self.epoch_write_li.values_mut() {
      if *written_depth >= depth {
        *written_depth = parent;
      }
    }
    for notice in &mut self.notice_li {
      if notice.depth >= depth {
        notice.depth = parent;
      }
    }
    self.usage.release_to(depth, parent);
    self
      .savepoint_li
      .retain(|savepoint| savepoint.depth < depth);
    self.depth = parent;
    Ok(())
  }

  /// Rolls back to a savepoint, releasing only locks acquired at or below it.
  ///
  /// No RPC is issued when the subtransaction acquired no new pessimistic lock,
  /// and outer locks always survive. A failed blocking lock can make TiKV drop
  /// every lock of the transaction; in that case every `ROLLBACK TO` refuses to
  /// restore `Active`, including a rollback of the innermost savepoint, so the
  /// caller cannot keep writing without its outer locks.
  pub async fn rollback_to_savepoint(&mut self, name: &str) -> Result<RollbackReport> {
    if self.state == TxnStateTag::Idle {
      return Err(Error::NotActive);
    }
    if self.txn.state().flushed {
      self.state = TxnStateTag::Failed;
      return Err(Error::Unsupported(
        "ROLLBACK TO SAVEPOINT after a pipelined flush",
      ));
    }
    let depth = match self.find_savepoint(name) {
      Ok(depth) => depth,
      Err(err) => {
        self.state = TxnStateTag::Failed;
        return Err(err);
      }
    };
    let has_outer_lock = self
      .first_locked_depth
      .values()
      .any(|locked| *locked < depth);
    if self.outer_lock_lost && has_outer_lock {
      self.state = TxnStateTag::Failed;
      return Err(Error::Serialization(
        "outer pessimistic lock was released by a failed subtransaction",
      ));
    }
    let top = self.depth;
    // Collect every key whose lock mode changed inside the subtransaction.
    // The borrowed set makes deduplication O(K) and allocation-free.
    let mut seen: HashSet<&[u8]> = HashSet::new();
    let mut affected_li: Vec<KeyBuf> = Vec::new();
    let mut release_li: Vec<Vec<u8>> = Vec::new();
    let mut relock_shared_li: Vec<Vec<u8>> = Vec::new();
    for current in depth..=top {
      let Some(log) = self.lock_mode_log.get(current as usize) else {
        continue;
      };
      for key in log.keys() {
        if !seen.insert(key.as_slice()) {
          continue;
        }
        affected_li.push(key.clone());
        match (
          self.surviving_mode(key.as_slice(), depth),
          self.current_mode(key.as_slice()),
        ) {
          (Some(HeldLockMode::Shared), Some(HeldLockMode::Exclusive)) => {
            release_li.push(key.as_slice().to_vec());
            relock_shared_li.push(key.as_slice().to_vec());
          }
          (None, Some(_)) => release_li.push(key.as_slice().to_vec()),
          _ => {}
        }
      }
    }
    // Release the TiKV locks before touching local state; a failed RPC leaves
    // the undo log intact so the caller can retry the release.
    if !release_li.is_empty()
      && let Err(err) = self.txn.pessimistic_rollback(&release_li).await
    {
      self.state = TxnStateTag::Failed;
      return Err(err.into());
    }
    // An exclusive upgrade of an outer shared lock is downgraded, not dropped:
    // release the exclusive lock and re-acquire the shared strength in one
    // batched lock request.
    if let Some(first) = relock_shared_li.first() {
      self.txn.ensure_primary(first);
      if let Err(err) = self.txn.lock_shared(&relock_shared_li, false).await {
        // The exclusive lock of this outer key was already released above, so
        // failing to restore its shared strength loses the outer lock.
        self.outer_lock_lost = true;
        self.state = TxnStateTag::Failed;
        return Err(lock_error(err));
      }
    }
    let mut removed_write_n = 0;
    for current in depth..=top {
      let overlay_key_li = self
        .overlay_log
        .get_mut(current as usize)
        .map(take)
        .unwrap_or_default();
      for key in overlay_key_li {
        if let Some(stack) = self.overlay.get_mut(&key) {
          let before = stack.len();
          stack.retain(|entry| entry.depth < depth);
          removed_write_n += before - stack.len();
          if stack.is_empty() {
            self.overlay.remove(&key);
          }
        }
      }
      if let Some(log) = self.lock_mode_log.get_mut(current as usize) {
        log.clear();
      }
    }
    for key in affected_li {
      match self.surviving_mode(key.as_slice(), depth) {
        Some(mode) => {
          self.lock_mode.insert(key, mode);
        }
        None => {
          self.first_locked_depth.remove(&key);
          self.lock_mode.remove(&key);
        }
      }
    }
    let before = self.notice_li.len();
    self.notice_li.retain(|notice| notice.depth < depth);
    let removed_notice_n = before - self.notice_li.len();
    self.usage.discard_from(depth);
    self
      .epoch_write_li
      .retain(|_, written_depth| *written_depth < depth);
    self
      .savepoint_li
      .retain(|savepoint| savepoint.depth <= depth);
    self.depth = depth;
    // Every key locked outside the rolled-back range was released above, so a
    // lock loss recorded by a failed inner lock no longer applies.
    self.outer_lock_lost = false;
    self.state = TxnStateTag::Active;
    Ok(RollbackReport {
      released_lock_n: release_li.len(),
      removed_write_n,
      removed_notice_n,
    })
  }

  /// Lock mode the outer depths still hold on `key`.
  fn surviving_mode(&self, key: &[u8], depth: u16) -> Option<HeldLockMode> {
    for current in (0..depth).rev() {
      if let Some(mode) = self
        .lock_mode_log
        .get(current as usize)
        .and_then(|log| log.get(key))
      {
        return Some(*mode);
      }
    }
    None
  }

  /// Current effective lock mode of `key`.
  #[inline]
  fn current_mode(&self, key: &[u8]) -> Option<HeldLockMode> {
    self.lock_mode.get(key).copied()
  }

  /// Records the locks acquired at the current depth and their strength.
  ///
  /// TiKV never downgrades an exclusive lock to shared, so re-locking an
  /// exclusively held key with a shared strength keeps the stronger mode in
  /// both the effective map and the per-depth undo log.
  fn mark_locked(&mut self, key_li: &[Vec<u8>], shared: bool) {
    let depth = self.depth;
    let mode = if shared {
      HeldLockMode::Shared
    } else {
      HeldLockMode::Exclusive
    };
    self.ensure_depth_log(depth);
    for key in key_li {
      let buf = KeyBuf::from_slice(key);
      self.first_locked_depth.entry(buf.clone()).or_insert(depth);
      let effective = match self.lock_mode.get(&buf) {
        Some(HeldLockMode::Exclusive) => HeldLockMode::Exclusive,
        _ => mode,
      };
      self.lock_mode.insert(buf.clone(), effective);
      if let Some(log) = self.lock_mode_log.get_mut(depth as usize) {
        let log_mode = match log.get(&buf) {
          Some(HeldLockMode::Exclusive) => HeldLockMode::Exclusive,
          _ => effective,
        };
        log.insert(buf, log_mode);
      }
    }
  }

  /// Marks outer locks lost when a failed lock may have released them.
  ///
  /// `TiKvTxn` never removes a key from its local `lock_set` after a failed
  /// request, so a local `has_lock` probe cannot detect the loss. A blocking
  /// wait that fails may abort the server-side transaction and drop every lock
  /// it holds, and a request that re-locks an outer key may release that key in
  /// its own per-request rollback. The mock server's lock table is also
  /// consulted to catch any divergence from the local state.
  fn note_lock_failure(&mut self, key_li: &[Vec<u8>], blocking: bool) {
    if self.depth == 0 {
      return;
    }
    if !self
      .first_locked_depth
      .values()
      .any(|&locked| locked < self.depth)
    {
      return;
    }
    let overlaps_outer = key_li.iter().any(|key| {
      self
        .first_locked_depth
        .get(key.as_slice())
        .is_some_and(|&locked| locked < self.depth)
    });
    if blocking || overlaps_outer || self.server_outer_lock_lost() {
      self.outer_lock_lost = true;
    }
  }

  /// Whether the mock server no longer holds an outer pessimistic lock.
  #[cfg(feature = "mock")]
  fn server_outer_lock_lost(&self) -> bool {
    let KvBackend::Mock(client) = &self.backend else {
      return false;
    };
    let start_ts = self.txn.start_ts();
    self.first_locked_depth.iter().any(|(key, &locked)| {
      locked < self.depth
        && !client
          .cluster()
          .holds_lock(&self.keyspace.pack_key(key.as_slice()), start_ts)
    })
  }

  /// A real backend reports lock loss through the transaction state instead.
  #[cfg(not(feature = "mock"))]
  const fn server_outer_lock_lost(&self) -> bool {
    false
  }

  /// Aborts when a force-lock observed a commit newer than the attempt start.
  fn reject_force_conflict(&mut self, before: u64) -> Result<()> {
    if self.isolation.rejects_write_conflict() && self.txn.state().for_update_ts > before {
      self.state = TxnStateTag::Failed;
      return Err(Error::Serialization(
        "pessimistic lock observed a newer commit",
      ));
    }
    Ok(())
  }

  /// Finds a savepoint by name, preferring the most recent one.
  fn find_savepoint(&self, name: &str) -> Result<u16> {
    self
      .savepoint_li
      .iter()
      .rev()
      .find(|savepoint| savepoint.name.as_str() == name)
      .map(|savepoint| savepoint.depth)
      .ok_or(Error::MissingSavepoint)
  }
}

/// Whether a lock strength uses a TiKV 9 shared lock.
#[inline]
fn is_shared(strength: LockStrength) -> bool {
  matches!(strength, LockStrength::Share | LockStrength::KeyShare)
}

/// Restores the base transaction budget even if an awaited lock wait is cancelled.
struct LockBudgetGuard<'a> {
  txn: &'a mut TiKvTxn<KvBackend>,
  saved: TimeoutBudget,
  armed: bool,
}

impl<'a> LockBudgetGuard<'a> {
  fn arm(txn: &'a mut TiKvTxn<KvBackend>, saved: TimeoutBudget, lock_wait_ms: u64) -> Self {
    let armed = if saved.lock_deadline.is_none() && lock_wait_ms != 0 {
      let wait_deadline = Instant::now().checked_add(Duration::from_millis(lock_wait_ms));
      txn.set_budget(saved.with_lock_deadline(wait_deadline));
      true
    } else {
      false
    };
    Self { txn, saved, armed }
  }
}

impl Drop for LockBudgetGuard<'_> {
  fn drop(&mut self) {
    if self.armed {
      self.txn.set_budget(self.saved);
    }
  }
}

/// Maps a failed lock acquisition onto its SQLSTATE-bearing error.
fn lock_error(err: KvError) -> Error {
  match err {
    KvError::KeyLocked(_) => Error::LockUnavailable("row is locked by another transaction"),
    other => Error::from(other),
  }
}
