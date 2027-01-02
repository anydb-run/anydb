//! Per-core tracking and quota enforcement for exact UTF-8 named advisory locks.

use anydb_base::{Error as BaseError, LeaseOwnerId};
use ihash::{HashMap, HashSet};

use super::{
  PendingRelease,
  named::NamedHeldKey,
  state::{
    ADVISORY_CORE_LOCK_CAP, ADVISORY_ORG_LOCK_CAP, ADVISORY_SESSION_LOCK_CAP, HeldLock, HeldState,
  },
};
use crate::{Error, Result};

impl HeldState {
  fn remove_named_session_key(
    &mut self,
    org_id: u64,
    db_id: u64,
    session: u64,
    key: &NamedHeldKey,
  ) {
    let sk = (org_id, db_id, session);
    let empty = if let Some(set) = self.named_session_keys.get_mut(&sk) {
      set.remove(key);
      set.is_empty()
    } else {
      false
    };
    if empty {
      self.named_session_keys.remove(&sk);
    }
  }

  fn remove_named_held_if_empty(&mut self, key: &NamedHeldKey) {
    if self.named_held.get(key).is_some_and(HeldLock::is_empty) {
      self.named_held.remove(key);
      self.dec_org_count(key.0);
    }
  }

  pub(super) fn check_named_acquire_cap(
    &self,
    key: &NamedHeldKey,
    session: u64,
    shared: bool,
    pending_len: usize,
  ) -> Result<()> {
    let session_cnt = self.session_lock_cnt(key.0, key.1, session);
    if let Some(entry) = self.named_held.get(key) {
      if !entry.compatible(session, shared) || entry.holds(session) {
        return Ok(());
      }
      if session_cnt >= ADVISORY_SESSION_LOCK_CAP {
        return Err(Error::Wire(BaseError::LimitExceeded(
          "advisory lock session limit exceeded",
        )));
      }
      if shared && entry.shared.len() >= ADVISORY_CORE_LOCK_CAP {
        return Err(Error::Wire(BaseError::LimitExceeded(
          "advisory lock shared holder limit exceeded",
        )));
      }
      return Ok(());
    }
    if self.total_held_cnt().saturating_add(pending_len) >= ADVISORY_CORE_LOCK_CAP {
      return Err(Error::Wire(BaseError::LimitExceeded(
        "advisory lock core limit exceeded",
      )));
    }
    if self
      .org_counts
      .get(&key.0)
      .is_some_and(|&cnt| cnt >= ADVISORY_ORG_LOCK_CAP)
    {
      return Err(Error::Wire(BaseError::LimitExceeded(
        "advisory lock org limit exceeded",
      )));
    }
    if session_cnt >= ADVISORY_SESSION_LOCK_CAP {
      return Err(Error::Wire(BaseError::LimitExceeded(
        "advisory lock session limit exceeded",
      )));
    }
    Ok(())
  }

  pub(super) fn record_named(
    &mut self,
    key: NamedHeldKey,
    owner: LeaseOwnerId,
    session: u64,
    shared: bool,
  ) -> bool {
    let is_new_key = !self.named_held.contains_key(&key);
    if let Some(existing) = self.named_held.get(&key)
      && !existing.compatible(session, shared)
    {
      return false;
    }
    let org_id = key.0;
    let db_id = key.1;
    let entry = self.named_held.entry(key.clone()).or_default();
    if is_new_key {
      self.inc_org_count(org_id);
    }
    entry.owner_id = Some(owner);
    entry.record(session, shared, false);
    self
      .named_session_keys
      .entry((org_id, db_id, session))
      .or_default()
      .insert(key);
    true
  }

  pub(super) fn stage_named_release_all(
    &mut self,
    org_id: u64,
    db_id: u64,
    session: u64,
    pending: &mut HashMap<NamedHeldKey, PendingRelease>,
  ) {
    let Some(key_set) = self.named_session_keys.remove(&(org_id, db_id, session)) else {
      return;
    };
    for key in key_set {
      if let Some(entry) = self.named_held.get_mut(&key) {
        let owner = entry.owner_id;
        let before = (entry.has_shared(), entry.has_exclusive());
        let after = entry.clear_modes(session, false, true);
        entry.clear(session, false, true);
        if let Some(owner) = owner {
          let mask = (u8::from(before.0 && !after.0)) | (u8::from(before.1 && !after.1) << 1);
          if mask != 0 {
            let slot = pending.entry(key.clone()).or_insert((owner, 0));
            slot.0 = owner;
            slot.1 |= mask;
          }
        }
      }
      self.remove_named_held_if_empty(&key);
    }
  }

  pub(super) fn named_session_keys_for(
    &self,
    org_id: u64,
    db_id: u64,
    session: u64,
  ) -> Vec<NamedHeldKey> {
    self
      .named_session_keys
      .get(&(org_id, db_id, session))
      .map_or_else(Vec::new, |set| set.iter().cloned().collect())
  }

  pub(super) fn commit_named_release(
    &mut self,
    key: &NamedHeldKey,
    session: u64,
    shared: bool,
    alive: (bool, bool),
  ) {
    let mut dropped = Vec::new();
    if let Some(entry) = self.named_held.get_mut(key) {
      dropped = entry.prune_dead_modes(alive.0, alive.1);
      entry.take_one(session, shared, false);
      if !entry.holds(session) && !dropped.contains(&session) {
        dropped.push(session);
      }
    }
    for s in dropped {
      self.remove_named_session_key(key.0, key.1, s, key);
    }
    self.remove_named_held_if_empty(key);
  }

  pub(super) fn commit_named_clear(
    &mut self,
    key: &NamedHeldKey,
    session: u64,
    alive: (bool, bool),
  ) {
    let mut dropped = Vec::new();
    if let Some(entry) = self.named_held.get_mut(key) {
      dropped = entry.prune_dead_modes(alive.0, alive.1);
      entry.clear(session, false, true);
      if !entry.holds(session) && !dropped.contains(&session) {
        dropped.push(session);
      }
    }
    for s in dropped {
      self.remove_named_session_key(key.0, key.1, s, key);
    }
    self.remove_named_held_if_empty(key);
  }

  pub(super) fn prune_named_key(&mut self, key: &NamedHeldKey, alive: (bool, bool)) {
    let dropped = if let Some(entry) = self.named_held.get_mut(key) {
      entry.prune_dead_modes(alive.0, alive.1)
    } else {
      Vec::new()
    };
    for s in dropped {
      self.remove_named_session_key(key.0, key.1, s, key);
    }
    self.remove_named_held_if_empty(key);
  }
}
