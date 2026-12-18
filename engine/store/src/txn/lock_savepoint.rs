//! Pessimistic locks and the `SAVEPOINT` stack.
//!
//! Every depth keeps an undo log of the keys whose lock mode it changed, so a
//! `ROLLBACK TO` releases only the locks acquired inside the subtransaction in
//! O(K). A shared lock upgraded to exclusive inside the subtransaction is
//! restored to shared instead of being dropped with it.

use core::slice::from_ref;
use std::mem::take;

use anydb_base::{LockStrength, LockWait};
use anydb_kv::{KvClient, KvError};
use anydb_tuple::KeyBuf;
use hipstr::LocalHipStr;
use ihash::{HashSet, HashSetExt};

use super::{
  SqlTxn,
  lock_util::{LockBudgetGuard, PrimaryGuard, is_shared, lock_error},
  overlay::{SavepointLog, TxnWriteState},
  types::{HeldLockMode, RollbackReport, Savepoint, TxnLifecycle, UNDETERMINED_COMMIT_MSG},
};
use crate::error::{Error, Result};

impl<B: KvClient> SqlTxn<B> {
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
    let before = self.txn.state().for_update_ts;
    match policy {
      LockWait::Block => {
        let mut primary = PrimaryGuard::arm(&mut self.txn, first);
        let lock_guard = LockBudgetGuard::arm(primary.txn, self.budget, self.lock_wait_ms);
        let result = if shared {
          lock_guard.txn.lock_shared(key_li, false).await
        } else {
          lock_guard.txn.lock(key_li, false).await
        }
        .map_err(lock_error);
        drop(lock_guard);
        if let Err(err) = result {
          drop(primary);
          self.txn.refresh_primary();
          self.note_lock_failure(key_li, true);
          self.lifecycle = TxnLifecycle::Failed;
          return Err(err);
        }
        primary.disarm();
        drop(primary);
        self.mark_locked(key_li, shared);
        self.reject_force_conflict(before)?;
        Ok(key_li.to_vec())
      }
      LockWait::NoWait => {
        let mut primary = PrimaryGuard::arm(&mut self.txn, first);
        let result = if shared {
          primary.txn.lock_shared(key_li, true).await
        } else {
          primary.txn.lock(key_li, true).await
        }
        .map_err(lock_error);
        if let Err(err) = result {
          drop(primary);
          self.txn.refresh_primary();
          self.note_lock_failure(key_li, false);
          self.lifecycle = TxnLifecycle::Failed;
          return Err(err);
        }
        primary.disarm();
        drop(primary);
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
          let mut primary = PrimaryGuard::arm(&mut self.txn, first);
          let result = if shared {
            primary.txn.lock_shared(slice, true).await
          } else {
            primary.txn.lock(slice, true).await
          };
          match result {
            Ok(()) => {
              primary.disarm();
              drop(primary);
              self.mark_locked(slice, shared);
              self.txn.refresh_primary();
              for slot in keep_li.get_mut(begin..end).unwrap_or_default() {
                *slot = true;
              }
            }
            Err(KvError::KeyLocked(_)) if slice.len() > 1 => {
              drop(primary);
              self.txn.refresh_primary();
              let mid = begin + slice.len() / 2;
              work_li.push((begin, mid));
              work_li.push((mid, end));
            }
            Err(KvError::KeyLocked(_)) => {
              drop(primary);
              self.txn.refresh_primary();
            }
            Err(err) => {
              drop(primary);
              self.txn.refresh_primary();
              self.note_lock_failure(slice, false);
              self.lifecycle = TxnLifecycle::Failed;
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
    if self
      .write_ref()
      .is_some_and(|state| state.overlay.contains_key(key))
    {
      let key_li = [key.to_vec()];
      let acquired = self.lock_key_li(&key_li, strength, policy).await?;
      if acquired.is_empty() {
        return Ok(None);
      }
      return Ok(
        self
          .write_ref()
          .and_then(|state| state.overlay.get(key))
          .and_then(|stack| stack.last())
          .and_then(|entry| entry.value.clone()),
      );
    }
    self.guard()?;
    let key_vec = key.to_vec();
    let single = from_ref(&key_vec);
    let before = self.txn.state().for_update_ts;
    let mut val_li = match policy {
      LockWait::Block => {
        let mut primary = PrimaryGuard::arm(&mut self.txn, key);
        let lock_guard = LockBudgetGuard::arm(primary.txn, self.budget, self.lock_wait_ms);
        let result = lock_guard
          .txn
          .lock_and_fetch_li(single, false, shared)
          .await
          .map_err(lock_error);
        drop(lock_guard);
        match result {
          Ok(val_li) => {
            primary.disarm();
            val_li
          }
          Err(err) => {
            drop(primary);
            self.txn.refresh_primary();
            self.note_lock_failure(single, true);
            self.lifecycle = TxnLifecycle::Failed;
            return Err(err);
          }
        }
      }
      LockWait::NoWait => {
        let mut primary = PrimaryGuard::arm(&mut self.txn, key);
        match primary.txn.lock_and_fetch_li(single, true, shared).await {
          Ok(val_li) => {
            primary.disarm();
            val_li
          }
          Err(err) => {
            drop(primary);
            self.txn.refresh_primary();
            self.note_lock_failure(single, false);
            self.lifecycle = TxnLifecycle::Failed;
            return Err(lock_error(err));
          }
        }
      }
      LockWait::SkipLocked => {
        let mut primary = PrimaryGuard::arm(&mut self.txn, key);
        match primary.txn.lock_and_fetch_li(single, true, shared).await {
          Ok(val_li) => {
            primary.disarm();
            val_li
          }
          Err(KvError::KeyLocked(_)) => {
            drop(primary);
            self.txn.refresh_primary();
            self.reject_force_conflict(before)?;
            return Ok(None);
          }
          Err(err) => {
            drop(primary);
            self.txn.refresh_primary();
            self.note_lock_failure(single, false);
            self.lifecycle = TxnLifecycle::Failed;
            return Err(lock_error(err));
          }
        }
      }
    };
    self.mark_locked(single, shared);
    self.txn.refresh_primary();
    self.reject_force_conflict(before)?;
    if self.isolation.is_serializable() {
      self.write().read_key_li.insert(key_buf);
    }
    Ok(val_li.pop().flatten())
  }

  /// Opens a savepoint at a new depth.
  pub fn savepoint(&mut self, name: &str) -> Result<u16> {
    self.guard()?;
    if self.depth == u16::MAX {
      self.lifecycle = TxnLifecycle::Failed;
      return Err(Error::Unsupported("savepoint depth limit"));
    }
    // Depth zero keeps no per-depth lock log. The first savepoint snapshots
    // the modes already held so `ROLLBACK TO` can restore them.
    if self.depth == 0 {
      let Self {
        write,
        savepoint_log,
        ..
      } = self;
      if let Some(write) = write.as_deref()
        && !write.lock_mode.is_empty()
      {
        let log = savepoint_log.get_or_insert_with(|| Box::new(SavepointLog::new()));
        if let Some(slot) = log.lock_mode_log.first_mut() {
          slot.clone_from(&write.lock_mode);
        }
      }
    }
    self.depth += 1;
    let depth = self.depth;
    self.ensure_depth_log(depth);
    self.savepoint_log().savepoint_li.push(Savepoint {
      name: LocalHipStr::from(name),
      depth,
    });
    Ok(depth)
  }

  /// Releases a savepoint and merges its writes into the parent depth.
  pub fn release_savepoint(&mut self, name: &str) -> Result<()> {
    self.guard()?;
    let depth = match self.find_savepoint(name) {
      Ok(depth) => depth,
      Err(err) => {
        self.lifecycle = TxnLifecycle::Failed;
        return Err(err);
      }
    };
    let parent = depth.saturating_sub(1);
    let top = self.depth;
    // A read-only subtransaction never allocated a write state, so there is
    // nothing to merge and no empty overlay to create.
    if let (Some(write), Some(savepoint_log)) =
      (self.write.as_deref_mut(), self.savepoint_log.as_deref_mut())
    {
      for current in depth..=top {
        // Move the subtransaction's undo sets out of the stack instead of
        // cloning every key, then merge them into the parent depth.
        let overlay_key_li = savepoint_log
          .overlay_log
          .get_mut(current as usize)
          .map(take)
          .unwrap_or_default();
        for key in overlay_key_li {
          if let Some(stack) = write.overlay.get_mut(&key) {
            for entry in stack.iter_mut() {
              if entry.depth >= depth {
                entry.depth = parent;
              }
            }
          }
          // The first change of the key is now owned by the parent depth, so a
          // later rollback of that depth must drop the recorded assertion.
          if let Some((entry_depth, _)) = write.base_assertion.get_mut(&key)
            && *entry_depth >= depth
          {
            *entry_depth = parent;
          }
          if let Some(parent_log) = savepoint_log.overlay_log.get_mut(parent as usize) {
            parent_log.insert(key);
          }
        }
        let mode_li = savepoint_log
          .lock_mode_log
          .get_mut(current as usize)
          .map(take)
          .unwrap_or_default();
        for (key, mode) in mode_li {
          if let Some(locked) = write.first_locked_depth.get_mut(&key)
            && *locked >= depth
          {
            *locked = parent;
          }
          if let Some(parent_log) = savepoint_log.lock_mode_log.get_mut(parent as usize) {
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
      for written_depth in write.epoch_write_li.values_mut() {
        if *written_depth >= depth {
          *written_depth = parent;
        }
      }
    }
    for notice in &mut self.notice_li {
      if notice.depth >= depth {
        notice.depth = parent;
      }
    }
    self.usage.release_to(depth, parent);
    if let Some(savepoint_log) = self.savepoint_log.as_deref_mut() {
      savepoint_log
        .savepoint_li
        .retain(|savepoint| savepoint.depth < depth);
    }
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
    self.sync_undetermined();
    match self.lifecycle {
      TxnLifecycle::Idle => return Err(Error::NotActive),
      TxnLifecycle::Staged { .. } => {
        return Err(Error::Unsupported(
          "ROLLBACK TO SAVEPOINT after commit staging",
        ));
      }
      TxnLifecycle::Undetermined => {
        return Err(Error::Kv(KvError::RegionError(UNDETERMINED_COMMIT_MSG)));
      }
      TxnLifecycle::Active | TxnLifecycle::Failed => {}
    }
    if self.txn.state().is_flushed() {
      self.lifecycle = TxnLifecycle::Failed;
      return Err(Error::Unsupported(
        "ROLLBACK TO SAVEPOINT after a pipelined flush",
      ));
    }
    let depth = match self.find_savepoint(name) {
      Ok(depth) => depth,
      Err(err) => {
        self.lifecycle = TxnLifecycle::Failed;
        return Err(err);
      }
    };
    let has_outer_lock = self.write_ref().is_some_and(|state| {
      state
        .first_locked_depth
        .values()
        .any(|locked| *locked < depth)
    });
    if self.outer_lock_lost && has_outer_lock {
      self.lifecycle = TxnLifecycle::Failed;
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
      let Some(log) = self
        .savepoint_log
        .as_deref()
        .and_then(|state| state.lock_mode_log.get(current as usize))
      else {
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
      self.lifecycle = TxnLifecycle::Failed;
      return Err(err.into());
    }
    // An exclusive upgrade of an outer shared lock is downgraded, not dropped:
    // release the exclusive lock and re-acquire the shared strength in one
    // batched lock request.
    if let Some(first) = relock_shared_li.first() {
      let before = self.txn.state().for_update_ts;
      let mut primary = PrimaryGuard::arm(&mut self.txn, first);
      let lock_guard = LockBudgetGuard::arm(primary.txn, self.budget, self.lock_wait_ms);
      let result = lock_guard
        .txn
        .lock_shared(&relock_shared_li, false)
        .await
        .map_err(lock_error);
      drop(lock_guard);
      if let Err(err) = result {
        drop(primary);
        self.txn.refresh_primary();
        // The exclusive lock of this outer key was already released above, so
        // failing to restore its shared strength loses the outer lock.
        self.note_lock_failure(&relock_shared_li, true);
        self.outer_lock_lost = true;
        self.lifecycle = TxnLifecycle::Failed;
        return Err(err);
      }
      primary.disarm();
      drop(primary);
      if let Err(err) = self.reject_force_conflict(before) {
        // The shared strength is already restored in TiKV, so the outer lock
        // is intact; only the local savepoint state still sits at the inner
        // depth. Settle it before reporting the conflict, otherwise a retry of
        // this `ROLLBACK TO` would release a lock that no longer exists and
        // trim the wrong depth.
        self.settle_rollback_local(depth, &affected_li);
        return Err(err);
      }
    }
    let (removed_write_n, removed_notice_n) = self.settle_rollback_local(depth, &affected_li);
    self.lifecycle = TxnLifecycle::Active;
    Ok(RollbackReport {
      released_lock_n: release_li.len(),
      removed_write_n,
      removed_notice_n,
    })
  }

  /// Rolls the local savepoint state back to `depth`.
  ///
  /// The TiKV locks already hold their target strength when this runs, so the
  /// work is local: trim the subtransaction's undo log, restore the surviving
  /// lock modes, and drop the notices, usage records, first-change assertions
  /// and epoch writes of that depth. Returns the number of discarded writes and
  /// notices.
  fn settle_rollback_local(&mut self, depth: u16, affected_li: &[KeyBuf]) -> (usize, usize) {
    let top = self.depth;
    let mut removed_write_n = 0;
    // A read-only subtransaction never allocated a write state, so there is
    // nothing to trim and no empty overlay to create.
    if let (Some(write), Some(savepoint_log)) =
      (self.write.as_deref_mut(), self.savepoint_log.as_deref_mut())
    {
      for current in depth..=top {
        let overlay_key_li = savepoint_log
          .overlay_log
          .get_mut(current as usize)
          .map(take)
          .unwrap_or_default();
        for key in overlay_key_li {
          if let Some(stack) = write.overlay.get_mut(&key) {
            let before = stack.len();
            stack.retain(|entry| entry.depth < depth);
            removed_write_n += before - stack.len();
            if stack.is_empty() {
              write.overlay.remove(&key);
            }
          }
        }
        if let Some(log) = savepoint_log.lock_mode_log.get_mut(current as usize) {
          log.clear();
        }
      }
      write
        .base_assertion
        .retain(|_, (entry_depth, _)| *entry_depth < depth);
      // A rolled-back savepoint may have released a locked owner record, so
      // every cached owner value must be re-fetched under its next lock.
      write.usage_owner_record.clear();
    }
    for key in affected_li {
      let mode = self.surviving_mode(key.as_slice(), depth);
      let Some(write) = self.write.as_deref_mut() else {
        continue;
      };
      match mode {
        Some(mode) => {
          write.lock_mode.insert(key.clone(), mode);
        }
        None => {
          write.first_locked_depth.remove(key.as_slice());
          write.lock_mode.remove(key.as_slice());
        }
      }
    }
    let before = self.notice_li.len();
    self.notice_li.retain(|notice| notice.depth < depth);
    let removed_notice_n = before - self.notice_li.len();
    self.usage.discard_from(depth);
    if let Some(write) = self.write.as_deref_mut() {
      write
        .epoch_write_li
        .retain(|_, written_depth| *written_depth < depth);
    }
    if let Some(savepoint_log) = self.savepoint_log.as_deref_mut() {
      savepoint_log
        .savepoint_li
        .retain(|savepoint| savepoint.depth <= depth);
    }
    self.depth = depth;
    // Every lock outside the rolled-back range is alive again, so a lock loss
    // recorded by a failed inner lock no longer applies.
    self.outer_lock_lost = false;
    (removed_write_n, removed_notice_n)
  }

  /// Lock mode the outer depths still hold on `key`.
  fn surviving_mode(&self, key: &[u8], depth: u16) -> Option<HeldLockMode> {
    let savepoint_log = self.savepoint_log.as_deref()?;
    for current in (0..depth).rev() {
      if let Some(mode) = savepoint_log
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
    self
      .write_ref()
      .and_then(|state| state.lock_mode.get(key).copied())
  }

  /// Whether the lock currently held on `key` is shared, or `None` if unlocked.
  ///
  /// A `ROLLBACK TO` that downgrades an inner exclusive upgrade must restore
  /// the outer shared strength rather than drop the lock, which this reports.
  #[inline]
  pub fn held_lock_shared(&self, key: &[u8]) -> Option<bool> {
    self
      .current_mode(key)
      .map(|mode| mode == HeldLockMode::Shared)
  }

  /// Records the locks acquired at the current depth and their strength.
  ///
  /// TiKV never downgrades an exclusive lock to shared, so re-locking an
  /// exclusively held key with a shared strength keeps the stronger mode in
  /// both the effective map and the per-depth undo log.
  pub(super) fn mark_locked(&mut self, key_li: &[Vec<u8>], shared: bool) {
    let depth = self.depth;
    // A successful lock may advance `for_update_ts`; folding it into the lease
    // projection keeps the commit-time clock at or ahead of that timestamp.
    let observed_ts = self.txn.state().for_update_ts;
    self.observe_clock_ts(observed_ts);
    let mode = if shared {
      HeldLockMode::Shared
    } else {
      HeldLockMode::Exclusive
    };
    // Only an open savepoint stack keeps per-depth undo logs; a depth-zero
    // lock acquired before any savepoint records just the effective state.
    if depth > 0 || self.savepoint_log.is_some() {
      self.ensure_depth_log(depth);
    }
    let Self {
      write,
      savepoint_log,
      ..
    } = self;
    let write = write.get_or_insert_with(|| Box::new(TxnWriteState::new()));
    for key in key_li {
      let buf = KeyBuf::from_slice(key);
      write.first_locked_depth.entry(buf.clone()).or_insert(depth);
      let effective = match write.lock_mode.get(&buf) {
        Some(HeldLockMode::Exclusive) => HeldLockMode::Exclusive,
        _ => mode,
      };
      write.lock_mode.insert(buf.clone(), effective);
      if let Some(log) = savepoint_log
        .as_deref_mut()
        .and_then(|state| state.lock_mode_log.get_mut(depth as usize))
      {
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
  /// failure may abort the server-side transaction and drop every lock it
  /// holds, while a `NOWAIT`/`SKIP LOCKED` failure only touches the keys in its
  /// own request. Only a blocking failure or one that re-locks a key held by an
  /// outer depth therefore invalidates the outer locks.
  pub(super) fn note_lock_failure(&mut self, key_li: &[Vec<u8>], blocking: bool) {
    if self.depth == 0 {
      return;
    }
    let depth = self.depth;
    let overlaps_outer = key_li.iter().any(|key| {
      self
        .write_ref()
        .and_then(|state| state.first_locked_depth.get(key.as_slice()))
        .is_some_and(|&locked| locked < depth)
    });
    if blocking || overlaps_outer {
      self.outer_lock_lost = true;
    }
  }

  /// Aborts when a force-lock observed a commit newer than the attempt start.
  pub(super) fn reject_force_conflict(&mut self, before: u64) -> Result<()> {
    if self.isolation.rejects_write_conflict() && self.txn.state().for_update_ts > before {
      self.lifecycle = TxnLifecycle::Failed;
      return Err(Error::Serialization(
        "pessimistic lock observed a newer commit",
      ));
    }
    Ok(())
  }

  /// Finds a savepoint by name, preferring the most recent one.
  fn find_savepoint(&self, name: &str) -> Result<u16> {
    self
      .savepoint_log
      .as_deref()
      .into_iter()
      .flat_map(|state| state.savepoint_li.iter().rev())
      .find(|savepoint| savepoint.name.as_str() == name)
      .map(|savepoint| savepoint.depth)
      .ok_or(Error::MissingSavepoint)
  }
}
