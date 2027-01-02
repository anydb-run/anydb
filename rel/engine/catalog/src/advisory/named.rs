//! Exact UTF-8 named advisory lock operations under [`AdvisoryKind::Named`].

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_spi_kv::KvStore;
use hipstr::LocalHipStr;

use super::AdvisoryLockManager;
use crate::{AdvisoryKind, AdvisoryLock, Error, Result};

/// In-memory key for an exact-name advisory lock under [`AdvisoryKind::Named`].
pub(super) type NamedHeldKey = (u64, u64, LocalHipStr<'static>);

impl<B: KvStore> AdvisoryLockManager<B> {
  /// Flushes a single pending disconnect release for `key` while holding its gate slot.
  pub(super) async fn flush_named_key_locked(
    &self,
    key: &NamedHeldKey,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let Some((owner, mask)) = self.named_pending.borrow_mut().remove(key) else {
      return Ok(());
    };
    if self.state.borrow().named_held.contains_key(key) {
      return Ok(());
    }
    let mut result = Ok(());
    if mask & 1 != 0 {
      result = self
        .catalog
        .release_advisory_named_holder((key.0, key.1), key.2.as_str(), owner, true, budget)
        .await
        .map(|_| ());
    }
    if result.is_ok() && mask & 2 != 0 {
      result = self
        .catalog
        .release_advisory_named_holder((key.0, key.1), key.2.as_str(), owner, false, budget)
        .await
        .map(|_| ());
    }
    if let Err(err) = result {
      if !self.state.borrow().named_held.contains_key(key) {
        let mut pending = self.named_pending.borrow_mut();
        let slot = pending.entry(key.clone()).or_insert((owner, 0));
        slot.0 = owner;
        slot.1 |= mask;
      }
      return Err(err);
    }
    Ok(())
  }

  /// Flushes every staged named disconnect release from the durable lease store.
  pub(super) async fn flush_named_pending(&self, budget: TimeoutBudget) -> Result<()> {
    let key_li: Vec<NamedHeldKey> = self.named_pending.borrow().keys().cloned().collect();
    for key in key_li {
      let slot = self.named_in_flight.slot(key.clone());
      let (_lock, _) = slot.lock().await;
      self.flush_named_key_locked(&key, budget).await?;
    }
    Ok(())
  }

  /// Attempts one non-blocking named advisory lock acquisition using exact UTF-8 name bytes.
  ///
  /// Uses the orthogonal [`AdvisoryKind::Named`] key space rather than hashing into
  /// [`AdvisoryKind::Big`], so named locks never collide with numeric locks or distinct names.
  pub async fn try_acquire_named(
    &self,
    scope: (u64, u64),
    name: &str,
    session: u64,
    shared: bool,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let (org_id, db_id) = scope;
    if name.is_empty() || u16::try_from(name.len()).is_err() {
      return Err(Error::CorruptKey);
    }
    let key: NamedHeldKey = (org_id, db_id, LocalHipStr::from(name));
    let slot = self.named_in_flight.slot(key.clone());
    let (_lock, _) = slot.lock().await;
    self.flush_named_key_locked(&key, budget).await?;
    let local_ok = {
      let state = self.state.borrow();
      let ok = state
        .named_held
        .get(&key)
        .is_none_or(|entry| entry.compatible(session, shared));
      if ok {
        let pending_len = self.total_pending_len();
        state.check_named_acquire_cap(&key, session, shared, pending_len)?;
      }
      ok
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
    let pending_len = self.total_pending_len();
    let mut state = self.state.borrow_mut();
    state.check_named_acquire_cap(&key, session, shared, pending_len)?;
    Ok(state.record_named(key, owner, session, shared))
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
        .acquire_advisory_named_holder(
          (org_id, db_id),
          name,
          template,
          (shared, self.ttl_ms),
          budget,
        )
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

  async fn reconcile_named_modes(
    &self,
    key: &NamedHeldKey,
    owner: Option<LeaseOwnerId>,
    before: (bool, bool),
    after: (bool, bool),
    budget: TimeoutBudget,
  ) -> Result<(bool, bool)> {
    let Some(owner) = owner else {
      return Ok((true, true));
    };
    if before.0 && !after.0 {
      self
        .catalog
        .release_advisory_named_holder((key.0, key.1), key.2.as_str(), owner, true, budget)
        .await?;
    }
    if before.1 && !after.1 {
      self
        .catalog
        .release_advisory_named_holder((key.0, key.1), key.2.as_str(), owner, false, budget)
        .await?;
    }
    let template = AdvisoryLock {
      owner_id: owner,
      owner_kind: self.owner_kind(),
      expire_ts_ms: 0,
      kind: AdvisoryKind::Named,
      lock_id: 0,
    };
    let shared_alive = !after.0
      || self
        .catalog
        .renew_advisory_named_holder(
          (key.0, key.1),
          key.2.as_str(),
          template,
          (true, self.ttl_ms),
          budget,
        )
        .await?
        .is_some();
    let excl_alive = !after.1
      || self
        .catalog
        .renew_advisory_named_holder(
          (key.0, key.1),
          key.2.as_str(),
          template,
          (false, self.ttl_ms),
          budget,
        )
        .await?
        .is_some();
    Ok((shared_alive, excl_alive))
  }

  /// Releases one acquisition of a named advisory lock held by `session`.
  pub async fn release_named(
    &self,
    scope: (u64, u64),
    name: &str,
    session: u64,
    shared: bool,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let (org_id, db_id) = scope;
    if name.is_empty() || u16::try_from(name.len()).is_err() {
      return Err(Error::CorruptKey);
    }
    let key: NamedHeldKey = (org_id, db_id, LocalHipStr::from(name));
    let slot = self.named_in_flight.slot(key.clone());
    let (_lock, _) = slot.lock().await;
    self.flush_named_key_locked(&key, budget).await?;
    let plan = {
      let state = self.state.borrow();
      let Some(entry) = state.named_held.get(&key) else {
        return Ok(false);
      };
      if !entry.has_one(session, shared, false) {
        return Ok(false);
      }
      let before = (entry.has_shared(), entry.has_exclusive());
      let after = entry.take_modes(session, shared, false);
      (entry.owner_id, before, after)
    };
    let (owner, before, after) = plan;
    let alive = self
      .reconcile_named_modes(&key, owner, before, after, budget)
      .await?;
    self
      .state
      .borrow_mut()
      .commit_named_release(&key, session, shared, alive);
    if !alive.0 || !alive.1 {
      return Err(Error::CorruptValue);
    }
    Ok(true)
  }

  /// Releases every named session-class lock owned by `session`.
  pub(super) async fn release_named_matching(
    &self,
    org_id: u64,
    db_id: u64,
    session: u64,
    budget: TimeoutBudget,
    first_err: &mut Option<Error>,
  ) {
    let key_li = self
      .state
      .borrow()
      .named_session_keys_for(org_id, db_id, session);
    for key in key_li {
      let slot = self.named_in_flight.slot(key.clone());
      let (_lock, _) = slot.lock().await;
      if let Err(err) = self.flush_named_key_locked(&key, budget).await {
        first_err.get_or_insert(err);
      }
      let plan = {
        let state = self.state.borrow();
        let Some(entry) = state.named_held.get(&key) else {
          continue;
        };
        if !entry.holds(session) {
          None
        } else {
          let before = (entry.has_shared(), entry.has_exclusive());
          let after = entry.clear_modes(session, false, true);
          Some((entry.owner_id, before, after))
        }
      };
      let Some((owner, before, after)) = plan else {
        continue;
      };
      match self
        .reconcile_named_modes(&key, owner, before, after, budget)
        .await
      {
        Ok(alive) => {
          self
            .state
            .borrow_mut()
            .commit_named_clear(&key, session, alive);
          if !alive.0 || !alive.1 {
            first_err.get_or_insert(Error::CorruptValue);
          }
        }
        Err(err) => {
          first_err.get_or_insert(err);
        }
      }
    }
  }

  /// Extends every live named advisory lock owned by this core.
  pub(super) async fn renew_all_named(&self, budget: TimeoutBudget) -> Result<()> {
    let scope_li: Vec<(NamedHeldKey, LeaseOwnerId, bool, bool)> = {
      let state = self.state.borrow();
      state
        .named_held
        .iter()
        .filter_map(|(key, entry)| {
          let owner = entry.owner_id?;
          let modes = (entry.has_shared(), entry.has_exclusive());
          (modes.0 || modes.1).then_some((key.clone(), owner, modes.0, modes.1))
        })
        .collect()
    };
    for (key, owner, has_shared, has_exclusive) in scope_li {
      let slot = self.named_in_flight.slot(key.clone());
      let (_lock, _) = slot.lock().await;
      if !self.state.borrow().named_held.contains_key(&key) {
        continue;
      }
      let template = AdvisoryLock {
        owner_id: owner,
        owner_kind: self.owner_kind(),
        expire_ts_ms: 0,
        kind: AdvisoryKind::Named,
        lock_id: 0,
      };
      let shared_alive = !has_shared
        || self
          .catalog
          .renew_advisory_named_holder(
            (key.0, key.1),
            key.2.as_str(),
            template,
            (true, self.ttl_ms),
            budget,
          )
          .await?
          .is_some();
      let excl_alive = !has_exclusive
        || self
          .catalog
          .renew_advisory_named_holder(
            (key.0, key.1),
            key.2.as_str(),
            template,
            (false, self.ttl_ms),
            budget,
          )
          .await?
          .is_some();
      if !shared_alive || !excl_alive {
        self
          .state
          .borrow_mut()
          .prune_named_key(&key, (shared_alive, excl_alive));
      }
    }
    Ok(())
  }
}
