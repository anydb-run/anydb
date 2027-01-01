//! Pessimistic locks and the `SAVEPOINT` stack.
//!
//! Every depth keeps an undo log of the keys whose lock mode it changed, so a
//! `ROLLBACK TO` releases only the locks acquired inside the subtransaction in
//! O(K). A shared lock upgraded to exclusive inside the subtransaction is
//! restored to shared instead of being dropped with it.

use std::mem::take;

use anydb_base::{LockStrength, LockWait};
use anydb_spi_kv::{KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy};
use anydb_spi_type::DeadlineMs;
use anydb_tuple::KeyBuf;
use hipstr::LocalHipStr;
use ihash::{HashSet, HashSetExt};

use super::{
  SqlTxn,
  lock_util::{is_shared, lock_deadline, lock_error, lock_mode},
  overlay::{SavepointLog, TxnWriteState},
  types::{HeldLockMode, RollbackReport, Savepoint, TxnLifecycle},
};
use crate::error::{Error, Result, undetermined_err};

impl<B: KvStore> SqlTxn<B> {
  /// Acquires `FOR UPDATE` / `FOR SHARE` locks.
  ///
  /// `FOR UPDATE` and `FOR NO KEY UPDATE` take exclusive pessimistic locks;
  /// `FOR SHARE` and `FOR KEY SHARE` take shared locks, which coexist with
  /// other shared holders and exclude exclusive writers.
  pub async fn lock_key_li(
    &mut self,
    key_li: &[Vec<u8>],
    strength: LockStrength,
    policy: LockWait,
  ) -> Result<Vec<Vec<u8>>> {
    let ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    match self.lock_key_slices(&ref_li, strength, policy).await? {
      None => Ok(key_li.to_vec()),
      Some(keep_li) => Ok(
        key_li
          .iter()
          .zip(keep_li)
          .filter(|(_, keep)| *keep)
          .map(|(key, _)| key.clone())
          .collect(),
      ),
    }
  }

  /// Acquires `FOR UPDATE` / `FOR SHARE` locks on borrowed key slices.
  ///
  /// Returns `None` when every input key was locked, or `Some(keep_li)` when
  /// `SKIP LOCKED` skipped one or more conflicting keys.
  pub(super) async fn lock_key_slices(
    &mut self,
    key_li: &[&[u8]],
    strength: LockStrength,
    policy: LockWait,
  ) -> Result<Option<Vec<bool>>> {
    let shared = is_shared(strength);
    let mode = lock_mode(strength);
    self.guard()?;
    if key_li.is_empty() {
      return Ok(None);
    }
    match policy {
      LockWait::Block => {
        let deadline = lock_deadline(self.budget, self.lock_wait_ms)?;
        let result = self
          .active_txn_mut()?
          .lock_keys(key_li, mode, LockWaitPolicy::Block, deadline)
          .await
          .map_err(lock_error);
        if let Err(err) = result {
          self.note_lock_failure(key_li, true);
          self.lifecycle = TxnLifecycle::Failed;
          return Err(err);
        }
        self.mark_locked(key_li, shared)?;
        self.validate_lock_li(key_li, deadline).await?;
        Ok(None)
      }
      LockWait::NoWait => {
        let deadline = lock_deadline(self.budget, 0)?;
        let result = self
          .active_txn_mut()?
          .lock_keys(key_li, mode, LockWaitPolicy::NoWait, deadline)
          .await
          .map_err(lock_error);
        if let Err(err) = result {
          self.note_lock_failure(key_li, false);
          self.lifecycle = TxnLifecycle::Failed;
          return Err(err);
        }
        self.mark_locked(key_li, shared)?;
        self.validate_lock_li(key_li, deadline).await?;
        Ok(None)
      }
      LockWait::SkipLocked => {
        // Lock as many keys per round trip as the batch allows, splitting a
        // conflicting batch until the locked keys are isolated.
        let deadline = lock_deadline(self.budget, 0)?;
        let mut keep_li = vec![false; key_li.len()];
        let mut work_li: Vec<(usize, usize)> = vec![(0, key_li.len())];
        while let Some((begin, end)) = work_li.pop() {
          let Some(slice) = key_li.get(begin..end) else {
            continue;
          };
          if slice.is_empty() {
            continue;
          }
          let result = self
            .active_txn_mut()?
            .lock_keys(slice, mode, LockWaitPolicy::NoWait, deadline)
            .await;
          match result {
            Ok(()) => {
              self.mark_locked(slice, shared)?;
              for slot in keep_li.get_mut(begin..end).unwrap_or_default() {
                *slot = true;
              }
            }
            Err(KvErr::KeyLocked) if slice.len() > 1 => {
              let mid = begin + slice.len() / 2;
              work_li.push((begin, mid));
              work_li.push((mid, end));
            }
            Err(KvErr::KeyLocked) => {}
            Err(err) => {
              self.note_lock_failure(slice, false);
              self.lifecycle = TxnLifecycle::Failed;
              return Err(lock_error(err));
            }
          }
        }
        let acquired: Vec<&[u8]> = key_li
          .iter()
          .zip(&keep_li)
          .filter(|(_, keep)| **keep)
          .map(|(&key, _)| key)
          .collect();
        self.validate_lock_li(&acquired, deadline).await?;
        Ok(Some(keep_li))
      }
    }
  }

  /// Locks one key and returns its value, or `None` when `SKIP LOCKED` skipped it.
  ///
  /// `FOR SHARE` / `FOR KEY SHARE` use shared locks; the update strengths
  /// keep exclusive pessimistic locks.
  pub async fn get_for_update(
    &mut self,
    key: &[u8],
    strength: LockStrength,
    policy: LockWait,
  ) -> Result<Option<Vec<u8>>> {
    let shared = is_shared(strength);
    let mode = lock_mode(strength);
    let key_buf = KeyBuf::from_slice(key);
    let ref_li = [key];
    if self
      .write_ref()
      .is_some_and(|state| state.overlay.contains_key(key))
    {
      if let Some(keep_li) = self.lock_key_slices(&ref_li, strength, policy).await?
        && !keep_li.first().copied().unwrap_or(false)
      {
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
    let deadline = match policy {
      LockWait::Block => {
        let deadline = lock_deadline(self.budget, self.lock_wait_ms)?;
        let result = self
          .active_txn_mut()?
          .lock_keys(&ref_li, mode, LockWaitPolicy::Block, deadline)
          .await
          .map_err(lock_error);
        if let Err(err) = result {
          self.note_lock_failure(&ref_li, true);
          self.lifecycle = TxnLifecycle::Failed;
          return Err(err);
        }
        deadline
      }
      LockWait::NoWait => {
        let deadline = lock_deadline(self.budget, 0)?;
        let result = self
          .active_txn_mut()?
          .lock_keys(&ref_li, mode, LockWaitPolicy::NoWait, deadline)
          .await
          .map_err(lock_error);
        if let Err(err) = result {
          self.note_lock_failure(&ref_li, false);
          self.lifecycle = TxnLifecycle::Failed;
          return Err(err);
        }
        deadline
      }
      LockWait::SkipLocked => {
        let deadline = lock_deadline(self.budget, 0)?;
        match self
          .active_txn_mut()?
          .lock_keys(&ref_li, mode, LockWaitPolicy::NoWait, deadline)
          .await
        {
          Ok(()) => deadline,
          Err(KvErr::KeyLocked) => return Ok(None),
          Err(err) => {
            self.note_lock_failure(&ref_li, false);
            self.lifecycle = TxnLifecycle::Failed;
            return Err(lock_error(err));
          }
        }
      }
    };
    self.mark_locked(&ref_li, shared)?;
    let mut val_li = self.fetch_for_lock_li(&ref_li, deadline).await?;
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
    let system = self
      .system
      .as_deref_mut()
      .and_then(|txn| txn.write.as_deref_mut())
      .filter(|state| !state.overlay.is_empty());
    if let (Some(write), Some(savepoint_log)) = (
      system.or(self.write.as_deref_mut()),
      self.savepoint_log.as_deref_mut(),
    ) {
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
          // later rollback of that depth must drop the recorded precondition.
          if let Some((entry_depth, _)) = write.base_cond.get_mut(&key)
            && *entry_depth >= depth
          {
            *entry_depth = parent;
          }
          if let Some(parent_log) = savepoint_log.overlay_log.get_mut(parent as usize) {
            parent_log.insert(key);
          }
        }
      }
    }
    if let Some(write) = self.write.as_deref_mut() {
      for written_depth in write.epoch_write_li.values_mut() {
        if *written_depth >= depth {
          *written_depth = parent;
        }
      }
    }
    if let Some(write) = self
      .system
      .as_deref_mut()
      .and_then(|txn| txn.write.as_deref_mut())
    {
      for written_depth in write.epoch_write_li.values_mut() {
        if *written_depth >= depth {
          *written_depth = parent;
        }
      }
    }
    if let (Some(write), Some(savepoint_log)) =
      (self.write.as_deref_mut(), self.savepoint_log.as_deref_mut())
    {
      for current in depth..=top {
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
    }
    for notice in &mut self.notice_li {
      if notice.depth >= depth {
        notice.depth = parent;
      }
    }
    self.release_usage_to(depth, parent);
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
  /// and outer locks always survive. A failed blocking lock can drop every lock
  /// of the transaction; in that case every `ROLLBACK TO` refuses to restore
  /// `Active`, including a rollback of the innermost savepoint, so the caller
  /// cannot keep writing without its outer locks.
  pub async fn rollback_to_savepoint(&mut self, name: &str) -> Result<RollbackReport> {
    self.sync_undetermined();
    match self.lifecycle {
      TxnLifecycle::Idle => return Err(Error::NotActive),
      TxnLifecycle::Staged { .. } => {
        return Err(Error::Unsupported(
          "ROLLBACK TO SAVEPOINT after commit staging",
        ));
      }
      TxnLifecycle::Undetermined => return Err(undetermined_err()),
      TxnLifecycle::Active | TxnLifecycle::Failed => {}
    }
    if self.txn.is_none()
      || self
        .system
        .as_ref()
        .is_some_and(|system| system.txn.is_none())
    {
      return Err(Error::InFailedTransaction);
    }
    if self.is_flushed() {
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
    drop(seen);
    // Release the KV locks before touching local state; a failed unlock leaves
    // the undo log intact so the caller can retry the release.
    if !release_li.is_empty() {
      let ref_li: Vec<&[u8]> = release_li.iter().map(Vec::as_slice).collect();
      if let Err(err) = self.active_txn_mut()?.unlock_keys(&ref_li).await {
        self.lifecycle = TxnLifecycle::Failed;
        return Err(err.into());
      }
    }
    // An exclusive upgrade of an outer shared lock is downgraded, not dropped:
    // release the exclusive lock and re-acquire the shared strength in one
    // batched lock request.
    if !relock_shared_li.is_empty() {
      let deadline = lock_deadline(self.budget, self.lock_wait_ms)?;
      let ref_li: Vec<&[u8]> = relock_shared_li.iter().map(Vec::as_slice).collect();
      let result = self
        .active_txn_mut()?
        .lock_keys(&ref_li, LockMode::Shared, LockWaitPolicy::Block, deadline)
        .await
        .map_err(lock_error);
      if let Err(err) = result {
        // The exclusive lock of this outer key was already released above, so
        // failing to restore its shared strength loses the outer lock.
        self.note_lock_failure(&ref_li, true);
        self.outer_lock_lost = true;
        self.lifecycle = TxnLifecycle::Failed;
        return Err(err);
      }
      if let Err(err) = self.validate_lock_li(&ref_li, deadline).await {
        // The shared strength is already restored in KV storage, so the outer
        // lock is intact; only the local savepoint state still sits at the
        // inner depth. Settle it before reporting the conflict, otherwise a
        // retry of this `ROLLBACK TO` would release a lock that no longer
        // exists and trim the wrong depth.
        self.settle_rollback_local(depth, &affected_li);
        return Err(err);
      }
    }
    let (removed_write_n, removed_notice_n) = self.settle_rollback_local(depth, &affected_li);
    self.lifecycle = TxnLifecycle::Active;
    if let Some(system) = &mut self.system {
      system.lifecycle = TxnLifecycle::Active;
    }
    Ok(RollbackReport {
      released_lock_n: release_li.len(),
      removed_write_n,
      removed_notice_n,
    })
  }

  /// Rolls the local savepoint state back to `depth`.
  ///
  /// The KV locks already hold their target strength when this runs, so the
  /// work is local: trim the subtransaction's undo log, restore the surviving
  /// lock modes, and drop the notices, usage records, first-change
  /// preconditions and epoch writes of that depth. Returns the number of
  /// discarded writes and notices.
  fn settle_rollback_local(&mut self, depth: u16, affected_li: &[KeyBuf]) -> (usize, usize) {
    let top = self.depth;
    let mut removed_write_n = 0;
    // A read-only subtransaction never allocated a write state, so there is
    // nothing to trim and no empty overlay to create.
    let system = self
      .system
      .as_deref_mut()
      .and_then(|txn| txn.write.as_deref_mut())
      .filter(|state| !state.overlay.is_empty());
    if let (Some(write), Some(savepoint_log)) = (
      system.or(self.write.as_deref_mut()),
      self.savepoint_log.as_deref_mut(),
    ) {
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
        .base_cond
        .retain(|_, (entry_depth, _)| *entry_depth < depth);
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
    self.discard_usage_from(depth);
    if let Some(write) = self.write.as_deref_mut() {
      write
        .epoch_write_li
        .retain(|_, written_depth| *written_depth < depth);
    }
    if let Some(write) = self
      .system
      .as_deref_mut()
      .and_then(|txn| txn.write.as_deref_mut())
    {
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
  /// Storage never downgrades an exclusive lock to shared, so re-locking an
  /// exclusively held key with a shared strength keeps the stronger mode in
  /// both the effective map and the per-depth undo log.
  pub(super) fn mark_locked(&mut self, key_li: &[&[u8]], shared: bool) -> Result<()> {
    let depth = self.depth;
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
    for &key in key_li {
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
    for &key in key_li {
      self.observe_key_fence(key)?;
    }
    Ok(())
  }

  /// Marks outer locks lost when a failed lock may have released them.
  ///
  /// A blocking failure may abort the transaction and drop every lock it
  /// holds, while a `NOWAIT`/`SKIP LOCKED` failure only touches the keys in its
  /// own request. Only a blocking failure or one that re-locks a key held by an
  /// outer depth therefore invalidates the outer locks.
  pub(super) fn note_lock_failure(&mut self, key_li: &[&[u8]], blocking: bool) {
    if self.depth == 0 {
      return;
    }
    let depth = self.depth;
    let overlaps_outer = key_li.iter().any(|&key| {
      self
        .write_ref()
        .and_then(|state| state.first_locked_depth.get(key))
        .is_some_and(|&locked| locked < depth)
    });
    if blocking || overlaps_outer {
      self.outer_lock_lost = true;
    }
  }

  /// Charge only values returned to a caller, never a lock-only validation
  /// of committed data hidden by the transaction's own writes.
  pub(super) async fn fetch_for_lock_li(
    &mut self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    let latest = self.validate_lock_li(key_li, deadline).await?;
    self.record_read(
      key_li
        .iter()
        .zip(&latest)
        .filter_map(|(&key, raw)| Some((key, raw.as_deref()?))),
    );
    Ok(latest)
  }

  /// Fetches latest committed values for locked keys and rejects write conflicts under `RR`/`SSI`.
  async fn validate_lock_li(
    &mut self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    if !self.isolation.rejects_write_conflict() {
      return Ok(self.backend.batch_get(key_li, None, deadline).await?);
    }
    let start_hlc = self.read_snapshot_hlc();
    let mut out = Vec::with_capacity(key_li.len());
    for &key in key_li {
      let latest = self.backend.get_versioned(key, None, deadline).await?;
      let baseline = self
        .backend
        .get_versioned(key, Some(start_hlc), deadline)
        .await?;
      if latest.as_ref().map(|v| v.version) != baseline.as_ref().map(|v| v.version) {
        self.lifecycle = TxnLifecycle::Failed;
        return Err(Error::Serialization(
          "pessimistic lock observed a newer commit",
        ));
      }
      out.push(latest.map(|v| v.val));
    }
    Ok(out)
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
