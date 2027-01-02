//! Exact UTF-8 named advisory lock operations under [`AdvisoryKind::Named`].

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_spi_kv::KvStore;
use hipstr::LocalHipStr;

use super::{AdvisoryLockManager, state::HeldLock};
use crate::{AdvisoryKind, AdvisoryLock, Error, Result};

/// In-memory key for an exact-name advisory lock under [`AdvisoryKind::Named`].
pub(super) type NamedHeldKey = (u64, u64, LocalHipStr);

impl<B: KvStore> AdvisoryLockManager<B> {
  /// Attempts one non-blocking named advisory lock acquisition using exact UTF-8 name bytes.
  ///
  /// Uses the orthogonal [`AdvisoryKind::Named`] key space rather than hashing into
  /// [`AdvisoryKind::Big`], so named locks never collide with numeric locks or distinct names.
  pub async fn try_acquire_named(
    &self,
    org_id: u64,
    db_id: u64,
    name: &str,
    session: u64,
    shared: bool,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    if name.is_empty() || u16::try_from(name.len()).is_err() {
      return Err(Error::CorruptKey);
    }
    let key: NamedHeldKey = (org_id, db_id, LocalHipStr::from(name));
    let slot = self.named_in_flight.slot(key.clone());
    let (_lock, _) = slot.lock().await;
    let local_ok = {
      let held = self.named_held.borrow();
      held
        .get(&key)
        .is_none_or(|entry| entry.compatible(session, shared))
    };
    if !local_ok {
      return Ok(false);
    }
    let Some(owner) = self
      .acquire_named_durable(org_id, db_id, name, shared, budget)
      .await?
    else {
      return Ok(false);
    };
    let mut held = self.named_held.borrow_mut();
    let entry = held.entry(key).or_default();
    entry.owner_id = Some(owner);
    entry.record(session, shared, false);
    Ok(true)
  }

  async fn acquire_named_durable(
    &self,
    org_id: u64,
    db_id: u64,
    name: &str,
    shared: bool,
    budget: TimeoutBudget,
  ) -> Result<Option<LeaseOwnerId>> {
    let template = AdvisoryLock {
      owner_id: self.owner_id,
      owner_kind: self.owner_kind(),
      expire_ts_ms: 0,
      kind: AdvisoryKind::Named,
      lock_id: 0,
    };
    for _ in 0..2 {
      if let Some(lock) = self
        .catalog
        .acquire_advisory_named_holder((org_id, db_id), name, template, shared, self.ttl_ms, budget)
        .await?
      {
        return Ok(Some(lock.owner_id));
      }
      let row_li = self
        .catalog
        .list_advisory_named_holder_li(org_id, db_id, name, budget)
        .await?;
      if row_li.is_empty() {
        return Ok(None);
      }
      let now_ms = self.now_ms().await?;
      let mut reclaimed = false;
      for (owner, row_shared, lock) in row_li {
        if owner == template.owner_id {
          continue;
        }
        if shared && row_shared {
          continue;
        }
        if lock.is_live(now_ms) && self.owner_live(&lock, now_ms, budget, true).await? {
          return Ok(None);
        }
        if self
          .catalog
          .delete_advisory_named_lock_if_owner(org_id, db_id, name, owner, budget)
          .await?
        {
          reclaimed = true;
        }
      }
      if !reclaimed {
        return Ok(None);
      }
    }
    Ok(None)
  }

  /// Releases one acquisition of a named advisory lock held by `session`.
  pub async fn release_named(
    &self,
    org_id: u64,
    db_id: u64,
    name: &str,
    session: u64,
    shared: bool,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    if name.is_empty() || u16::try_from(name.len()).is_err() {
      return Err(Error::CorruptKey);
    }
    let key: NamedHeldKey = (org_id, db_id, LocalHipStr::from(name));
    let slot = self.named_in_flight.slot(key.clone());
    let (_lock, _) = slot.lock().await;
    let (owner_id, should_delete_mode) = {
      let held = self.named_held.borrow();
      let Some(entry) = held.get(&key) else {
        return Ok(false);
      };
      if !entry.has_one(session, shared, false) {
        return Ok(false);
      }
      let (shared_rem, excl_rem) = entry.take_modes(session, shared, false);
      let should_delete_mode = if shared { !shared_rem } else { !excl_rem };
      (entry.owner_id.unwrap_or(self.owner_id), should_delete_mode)
    };
    if should_delete_mode {
      let _released = self
        .catalog
        .release_advisory_named_holder(org_id, db_id, name, owner_id, shared, budget)
        .await?;
    }
    let mut held = self.named_held.borrow_mut();
    if let Some(entry) = held.get_mut(&key) {
      entry.take_one(session, shared, false);
      if entry.is_empty() {
        held.remove(&key);
      }
    }
    Ok(true)
  }
}
