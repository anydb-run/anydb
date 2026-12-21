//! Unified multi-mode advisory lock manager over `SYS_ADVISORY_LOCK`.
//!
//! PostgreSQL session and transaction advisory locks, MariaDB `GET_LOCK` named
//! locks and Oracle `DBMS_LOCK` user locks all reduce to the same durable lease
//! CAS. The manager only tracks the acquisition counts of the sessions owned by
//! one core; the durable lease is the cross-node authority.
//!
//! A blocking acquisition waits for a [`LockWake`] notification instead of
//! polling. The production implementation binds [`anydb_cdc::WatchWorker`], so
//! a release on any node wakes every waiter without a timer. A holder whose
//! node lease has expired is treated as gone: the manager takes the lock over
//! and [`AdvisoryLockManager::sweep_expired_holder`] deletes its stale rows.

mod state;

use core::cell::RefCell;
use std::{rc::Rc, time::Instant};

use anydb_base::{
  Error as AnydbBaseError, LeaseOwnerId, NodeId, TimeoutBudget, TimeoutKind, tso_physical_ms,
};
use anydb_kv::{KvClient, KvError};
use hio::{sync::Notify, time::timeout};
use ihash::{HashMap, HashMapExt};
use state::{ClearClass, HeldKey, HeldLock};

/// One synchronously queued durable release: owner and shared flag mask.
type PendingRelease = (LeaseOwnerId, u8);
pub use state::{LockMode, LockReq, LockWake, MeshLockWake};

use crate::{
  AdvisoryKind, AdvisoryLock, AdvisoryLockId, Catalog, Error, LeaseOwnerKind, Result,
  lease::advisory_owner_raw,
};

/// Rows the cleanup sweep reads in one bounded page.
const ADVISORY_SWEEP_PAGE: u32 = 512;

/// Rewrites one caller-supplied owner so it carries the complete node id while
/// keeping the worker core the caller assigned.
fn advisory_owner_normalize(node_id: Option<NodeId>, owner_id: LeaseOwnerId) -> LeaseOwnerId {
  let Some(node_id) = node_id else {
    return owner_id;
  };
  let mut raw = advisory_owner_raw(node_id, 0).get();
  raw[4..8].copy_from_slice(&owner_id.as_bytes()[4..8]);
  LeaseOwnerId::new(raw)
}

/// Exclusive in-flight slot of one [`HeldKey`].
///
/// One async operation owns this guard across all its awaits, so a peer never
/// observes or mutates a half-updated entry of the same key.
struct KeyGuard<'a, B: KvClient> {
  mgr: &'a AdvisoryLockManager<B>,
  key: HeldKey,
  notify: Rc<Notify>,
}

impl<B: KvClient> Drop for KeyGuard<'_, B> {
  fn drop(&mut self) {
    self.mgr.in_flight.borrow_mut().remove(&self.key);
    self.notify.notify_waiter_li();
  }
}

/// Per-core cluster advisory lock manager.
pub struct AdvisoryLockManager<B: KvClient> {
  catalog: Rc<Catalog<B>>,
  node_id: Option<NodeId>,
  owner_id: LeaseOwnerId,
  ttl_ms: u64,
  held: RefCell<HashMap<HeldKey, HeldLock>>,
  /// One in-flight operation per key, used to serialize same-key awaits.
  in_flight: RefCell<HashMap<HeldKey, Rc<Notify>>>,
  /// Leases a disconnected session released synchronously, keyed so repeated
  /// disconnects or a same-core re-acquire never race a queued release.
  pending: RefCell<HashMap<HeldKey, PendingRelease>>,
}

impl<B: KvClient> AdvisoryLockManager<B> {
  /// Builds one manager over the catalog and node identity.
  pub fn new(catalog: Catalog<B>, node_id: NodeId, owner_id: LeaseOwnerId, ttl_ms: u64) -> Self {
    Self::from_shared(Rc::new(catalog), node_id, owner_id, ttl_ms)
  }

  /// Builds one manager over a catalog already shared with the engine.
  pub fn from_shared(
    catalog: Rc<Catalog<B>>,
    node_id: NodeId,
    owner_id: LeaseOwnerId,
    ttl_ms: u64,
  ) -> Self {
    Self::from_shared_opt(catalog, Some(node_id), owner_id, ttl_ms)
  }

  /// Builds one manager whose node identity may be unavailable.
  pub fn from_shared_opt(
    catalog: Rc<Catalog<B>>,
    node_id: Option<NodeId>,
    owner_id: LeaseOwnerId,
    ttl_ms: u64,
  ) -> Self {
    Self {
      catalog,
      node_id,
      owner_id: advisory_owner_normalize(node_id, owner_id),
      ttl_ms,
      held: RefCell::new(HashMap::default()),
      in_flight: RefCell::new(HashMap::default()),
      pending: RefCell::new(HashMap::default()),
    }
  }

  /// Borrows the underlying catalog.
  #[inline]
  pub fn catalog(&self) -> &Catalog<B> {
    &self.catalog
  }

  /// Node identifier owned by this manager, when one was supplied.
  #[inline]
  pub const fn node_id(&self) -> Option<NodeId> {
    self.node_id
  }

  /// Durable owner identity of this core, shared with table-lock rows.
  #[inline]
  pub const fn owner_id(&self) -> LeaseOwnerId {
    self.owner_id
  }

  /// Lease time-to-live granted to one acquisition.
  #[inline]
  pub const fn ttl_ms(&self) -> u64 {
    self.ttl_ms
  }

  /// Number of leases currently tracked by this core.
  #[inline]
  pub fn held_cnt(&self) -> usize {
    self.held.borrow().len()
  }

  /// Builds the advisory key of one MariaDB or Oracle named lock.
  #[inline]
  pub fn named_id(name: &str) -> AdvisoryLockId {
    AdvisoryLockId::new(AdvisoryKind::Big, ihash::hash64(name.as_bytes()))
  }

  /// Current PD TSO physical millisecond.
  async fn now_ms(&self) -> Result<u64> {
    Ok(tso_physical_ms(self.catalog.backend().tso().await?))
  }

  /// Stages every acquisition of one dropping session for the next flush.
  ///
  /// The local counts are cleared synchronously, so the drop cannot await while
  /// a reconnecting client still observes the lease.
  pub fn stage_release_all(&self, org_id: u64, db_id: u64, session: u64) {
    let mut held = self.held.borrow_mut();
    let mut pending = self.pending.borrow_mut();
    let mut remove_li = Vec::new();
    for (key, entry) in held.iter_mut() {
      if key.0 != org_id || key.1 != db_id || !entry.holds(session) {
        continue;
      }
      let owner = entry.owner_id;
      let before = (entry.has_shared(), entry.has_exclusive());
      let after = entry.clear_modes(session, false, true);
      entry.clear(session, false, true);
      if let Some(owner) = owner {
        let mask = (u8::from(before.0 && !after.0)) | (u8::from(before.1 && !after.1) << 1);
        if mask != 0 {
          let slot = pending.entry(*key).or_insert((owner, 0));
          slot.0 = owner;
          slot.1 |= mask;
        }
      }
      if entry.is_empty() {
        remove_li.push(*key);
      }
    }
    for key in remove_li {
      held.remove(&key);
    }
  }

  /// Flushes a single pending disconnect release while holding `KeyGuard` for `key`.
  ///
  /// A concurrent task on this core may already have re-acquired `key` between
  /// `stage_release_all` and `lock_key(key)`: in that case `self.held` already
  /// owns the durable lease again and this method must not delete it.
  async fn flush_key_locked(&self, key: HeldKey, budget: TimeoutBudget) -> Result<()> {
    let Some((owner, mask)) = self.pending.borrow_mut().remove(&key) else {
      return Ok(());
    };
    if self.held.borrow().contains_key(&key) {
      return Ok(());
    }
    let mut result = Ok(());
    if mask & 1 != 0 {
      result = self
        .catalog
        .release_advisory_holder(key, owner, true, budget)
        .await
        .map(|_| ());
    }
    if result.is_ok() && mask & 2 != 0 {
      result = self
        .catalog
        .release_advisory_holder(key, owner, false, budget)
        .await
        .map(|_| ());
    }
    if let Err(err) = result {
      if !self.held.borrow().contains_key(&key) {
        let mut pending = self.pending.borrow_mut();
        let slot = pending.entry(key).or_insert((owner, 0));
        slot.0 = owner;
        slot.1 |= mask;
      }
      return Err(err);
    }
    Ok(())
  }

  /// Deletes every staged release from the durable lease store.
  pub async fn flush_pending(&self, budget: TimeoutBudget) -> Result<()> {
    let key_li: Vec<HeldKey> = self.pending.borrow().keys().copied().collect();
    for key in key_li {
      let _guard = self.lock_key(key).await;
      self.flush_key_locked(key, budget).await?;
    }
    Ok(())
  }

  /// Waits until no other operation owns `key`, then reserves its slot.
  async fn lock_key(&self, key: HeldKey) -> KeyGuard<'_, B> {
    loop {
      let wait = self.in_flight.borrow().get(&key).map(Rc::clone);
      match wait {
        Some(notify) => notify.notified().await,
        None => break,
      }
    }
    let notify = Rc::new(Notify::new());
    self.in_flight.borrow_mut().insert(key, Rc::clone(&notify));
    KeyGuard {
      mgr: self,
      key,
      notify,
    }
  }

  /// Attempts one non-blocking acquisition.
  ///
  /// A live durable lease held by another owner is denied. A lease past its TTL
  /// is reclaimed first, so a crashed compute node can never keep the key.
  pub async fn try_acquire(&self, req: LockReq, budget: TimeoutBudget) -> Result<bool> {
    self.flush_pending(budget).await?;
    let key = req.held_key();
    let _guard = self.lock_key(key).await;
    self.flush_key_locked(key, budget).await?;
    let local_ok = {
      let held = self.held.borrow();
      held
        .get(&key)
        .is_none_or(|entry| entry.compatible(req.session, req.shared))
    };
    if !local_ok {
      return Ok(false);
    }
    let Some(owner) = self.acquire_durable(req, budget).await? else {
      return Ok(false);
    };
    let mut held = self.held.borrow_mut();
    let entry = held.entry(key).or_default();
    if !entry.compatible(req.session, req.shared) {
      return Ok(false);
    }
    entry.owner_id = Some(owner);
    entry.record(req.session, req.shared, req.mode.is_transaction());
    Ok(true)
  }

  /// Explicit owner tag matching whether this manager carries a node id.
  #[inline]
  const fn owner_kind(&self) -> LeaseOwnerKind {
    if self.node_id.is_some() {
      LeaseOwnerKind::Node
    } else {
      LeaseOwnerKind::Opaque
    }
  }

  /// Acquires the durable lease for one key, reclaiming a dead holder.
  async fn acquire_durable(
    &self,
    req: LockReq,
    budget: TimeoutBudget,
  ) -> Result<Option<LeaseOwnerId>> {
    let template = AdvisoryLock {
      owner_id: self.owner_id,
      owner_kind: self.owner_kind(),
      expire_ts_ms: 0,
      kind: req.id.kind,
      lock_id: req.id.value,
    };
    for _ in 0..2 {
      if let Some(lock) = self
        .catalog
        .acquire_advisory_holder(
          (req.org_id, req.db_id),
          template,
          req.shared,
          self.ttl_ms,
          budget,
        )
        .await?
      {
        return Ok(Some(lock.owner_id));
      }
      let row_li = self
        .catalog
        .list_advisory_holder_li(req.org_id, req.db_id, req.id, budget)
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
        if req.shared && row_shared {
          continue;
        }
        if lock.is_live(now_ms) && self.owner_live(&lock, now_ms, budget, true).await? {
          return Ok(None);
        }
        if self
          .catalog
          .delete_advisory_lock_if_owner(req.org_id, req.db_id, req.id, owner, budget)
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

  /// Acquires one lock, waiting for a change notification while it is held.
  pub async fn acquire_blocking<W: LockWake>(
    &self,
    req: LockReq,
    wake: &W,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    loop {
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Kv(KvError::Base(AnydbBaseError::Timeout(kind))));
      }
      // Sample the wake epoch before probing the lock: a release that lands
      // while the durable CAS suspends bumps the epoch, so the wait below
      // observes it instead of parking on a change it already missed.
      let epoch = wake.epoch();
      if self.try_acquire(req, budget).await? {
        return Ok(true);
      }
      // Never sleep past the statement or lock budget: race the wake against
      // the remaining budget instead of waiting unconditionally.
      match budget.remaining_dur(Instant::now()) {
        Some(remain) => match timeout(remain, wake.wait_for_change_since(epoch)).await {
          Ok(true) => {}
          Ok(false) => return Ok(false),
          Err(_) => {
            let kind = budget
              .expired_kind(Instant::now())
              .unwrap_or(TimeoutKind::Lock);
            return Err(Error::Kv(KvError::Base(AnydbBaseError::Timeout(kind))));
          }
        },
        None => {
          if !wake.wait_for_change_since(epoch).await {
            return Ok(false);
          }
        }
      }
    }
  }

  /// Reconciles one owner's durable mode rows with the projected local modes.
  /// Returns `(shared_alive, excl_alive)` without short-circuiting so a lost
  /// shared row never leaves a live exclusive row orphaned.
  async fn reconcile_modes(
    &self,
    key: HeldKey,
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
        .release_advisory_holder(key, owner, true, budget)
        .await?;
    }
    if before.1 && !after.1 {
      self
        .catalog
        .release_advisory_holder(key, owner, false, budget)
        .await?;
    }
    let template = AdvisoryLock {
      owner_id: owner,
      owner_kind: self.owner_kind(),
      expire_ts_ms: 0,
      kind: key.2.kind,
      lock_id: key.2.value,
    };
    let shared_alive = !after.0
      || self
        .catalog
        .renew_advisory_holder((key.0, key.1), template, true, self.ttl_ms, budget)
        .await?
        .is_some();
    let excl_alive = !after.1
      || self
        .catalog
        .renew_advisory_holder((key.0, key.1), template, false, self.ttl_ms, budget)
        .await?
        .is_some();
    Ok((shared_alive, excl_alive))
  }

  /// Applies one released acquisition to the local slot after its remote call
  /// won.
  fn commit_release(&self, key: HeldKey, req: LockReq, alive: (bool, bool)) {
    let mut held = self.held.borrow_mut();
    let empty = match held.get_mut(&key) {
      Some(entry) => {
        entry.prune_dead_modes(alive.0, alive.1);
        let _ = entry.take_one(req.session, req.shared, req.mode.is_transaction());
        entry.is_empty()
      }
      None => false,
    };
    if empty {
      held.remove(&key);
    }
  }

  /// Applies one planned clear to the local slot after its remote call won.
  fn commit_clear(&self, key: HeldKey, session: u64, xact: bool, both: bool, alive: (bool, bool)) {
    let mut held = self.held.borrow_mut();
    let empty = match held.get_mut(&key) {
      Some(entry) => {
        entry.prune_dead_modes(alive.0, alive.1);
        entry.clear(session, xact, both);
        entry.is_empty()
      }
      None => false,
    };
    if empty {
      held.remove(&key);
    }
  }

  /// Releases one acquisition of `req.mode` for `req.session`.
  pub async fn release(&self, req: LockReq, budget: TimeoutBudget) -> Result<bool> {
    self.flush_pending(budget).await?;
    let key = req.held_key();
    let _guard = self.lock_key(key).await;
    self.flush_key_locked(key, budget).await?;
    let plan = {
      let held = self.held.borrow();
      let Some(entry) = held.get(&key) else {
        return Ok(false);
      };
      let xact = req.mode.is_transaction();
      if !entry.has_one(req.session, req.shared, xact) {
        return Ok(false);
      }
      let before = (entry.has_shared(), entry.has_exclusive());
      let after = entry.take_modes(req.session, req.shared, xact);
      (entry.owner_id, before, after)
    };
    let (owner, before, after) = plan;
    let alive = self
      .reconcile_modes(key, owner, before, after, budget)
      .await?;
    self.commit_release(key, req, alive);
    if !alive.0 || !alive.1 {
      return Err(Error::CorruptValue);
    }
    Ok(true)
  }

  /// Releases every transaction-class acquisition of one session.
  pub async fn release_transaction(
    &self,
    org_id: u64,
    db_id: u64,
    session: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .release_matching(org_id, db_id, session, ClearClass::Xact, budget)
      .await
  }

  /// Releases every session-class acquisition of one session.
  pub async fn release_session(
    &self,
    org_id: u64,
    db_id: u64,
    session: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .release_matching(org_id, db_id, session, ClearClass::Session, budget)
      .await
  }

  /// Releases every acquisition of one session, both classes included.
  pub async fn release_all(
    &self,
    org_id: u64,
    db_id: u64,
    session: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .release_matching(org_id, db_id, session, ClearClass::All, budget)
      .await
  }

  /// Clears the selected acquisition class of one session.
  ///
  /// Every held key is attempted even after one remote call fails, so a single
  /// transient error cannot leave a later lock unreleased. The first failure is
  /// reported once all keys have been tried; the local slot of a failed key is
  /// kept so its renewal continues and the release can be retried.
  async fn release_matching(
    &self,
    org_id: u64,
    db_id: u64,
    session: u64,
    class: ClearClass,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let mut first_err = self.flush_pending(budget).await.err();
    let xact = matches!(class, ClearClass::Xact);
    let both = matches!(class, ClearClass::All);
    let key_li: Vec<HeldKey> = {
      let held = self.held.borrow();
      held
        .iter()
        .filter(|((org, db, _), entry)| {
          *org == org_id && *db == db_id && entry.holds_class(session, xact, both)
        })
        .map(|(key, _)| *key)
        .collect()
    };
    for key in key_li {
      let _guard = self.lock_key(key).await;
      if let Err(err) = self.flush_key_locked(key, budget).await {
        first_err.get_or_insert(err);
      }
      let plan = {
        let held = self.held.borrow();
        let Some(entry) = held.get(&key) else {
          continue;
        };
        if !entry.holds_class(session, xact, both) {
          None
        } else {
          let before = (entry.has_shared(), entry.has_exclusive());
          let after = entry.clear_modes(session, xact, both);
          Some((entry.owner_id, before, after))
        }
      };
      let Some((owner, before, after)) = plan else {
        continue;
      };
      match self
        .reconcile_modes(key, owner, before, after, budget)
        .await
      {
        Ok(alive) => {
          self.commit_clear(key, session, xact, both, alive);
          if !alive.0 || !alive.1 {
            first_err.get_or_insert(Error::CorruptValue);
          }
        }
        Err(err) => {
          first_err.get_or_insert(err);
        }
      }
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  /// Whether `session` still holds at least one lease in `(org, db)`.
  pub fn session_holds(&self, org_id: u64, db_id: u64, session: u64) -> bool {
    self
      .held
      .borrow()
      .iter()
      .any(|((org, db, _), entry)| *org == org_id && *db == db_id && entry.holds(session))
  }

  /// Extends every live lease owned by this core.
  pub async fn renew_all(&self, budget: TimeoutBudget) -> Result<()> {
    self.flush_pending(budget).await?;
    let scope_li: Vec<(HeldKey, LeaseOwnerId, bool, bool)> = {
      let held = self.held.borrow();
      held
        .iter()
        .filter_map(|(key, entry)| {
          let owner = entry.owner_id?;
          let modes = (entry.has_shared(), entry.has_exclusive());
          (modes.0 || modes.1).then_some((*key, owner, modes.0, modes.1))
        })
        .collect()
    };
    for ((org_id, db_id, id), owner, has_shared, has_exclusive) in scope_li {
      let key = (org_id, db_id, id);
      let _guard = self.lock_key(key).await;
      if !self.held.borrow().contains_key(&key) {
        continue;
      }
      let template = AdvisoryLock {
        owner_id: owner,
        owner_kind: self.owner_kind(),
        expire_ts_ms: 0,
        kind: id.kind,
        lock_id: id.value,
      };
      let shared_alive = !has_shared
        || self
          .catalog
          .renew_advisory_holder((org_id, db_id), template, true, self.ttl_ms, budget)
          .await?
          .is_some();
      let excl_alive = !has_exclusive
        || self
          .catalog
          .renew_advisory_holder((org_id, db_id), template, false, self.ttl_ms, budget)
          .await?
          .is_some();
      if !shared_alive || !excl_alive {
        let mut held = self.held.borrow_mut();
        let empty = held.get_mut(&key).is_some_and(|entry| {
          entry.prune_dead_modes(shared_alive, excl_alive);
          entry.is_empty()
        });
        if empty {
          held.remove(&key);
        }
      }
    }
    Ok(())
  }

  /// Deletes every lease whose recorded holder node is no longer live.
  ///
  /// Returns the number of reclaimed leases. A live lock is only reclaimed when
  /// its owner has no live `SYS_NODE_LEASE`, so a transient lease renewal
  /// failure does not steal a lock from a healthy peer.
  pub async fn sweep_expired_holder(&self, budget: TimeoutBudget) -> Result<u32> {
    let now_ms = self.now_ms().await?;
    let mut reclaimed = 0_u32;
    let mut cursor: Option<Vec<u8>> = None;
    // Cache one point lookup per owner inside this sweep: many locks share the
    // same node, and the heartbeat cannot change under one `now_ms` snapshot.
    let mut live_map: HashMap<LeaseOwnerId, bool> = HashMap::new();
    loop {
      let (page_reclaimed, next) = self
        .sweep_expired_holder_page_with_cache(
          cursor.as_deref(),
          ADVISORY_SWEEP_PAGE,
          now_ms,
          &mut live_map,
          budget,
        )
        .await?;
      reclaimed = reclaimed.saturating_add(page_reclaimed);
      match next {
        Some(next) => cursor = Some(next),
        None => break,
      }
    }
    Ok(reclaimed)
  }

  /// Reclaims at most `page_limit` leases starting after `cursor` whose
  /// recorded holder node is no longer live.
  pub async fn sweep_expired_holder_page(
    &self,
    cursor: Option<&[u8]>,
    page_limit: u32,
    budget: TimeoutBudget,
  ) -> Result<(u32, Option<Vec<u8>>)> {
    let now_ms = self.now_ms().await?;
    let mut live_map: HashMap<LeaseOwnerId, bool> = HashMap::new();
    self
      .sweep_expired_holder_page_with_cache(
        cursor,
        page_limit.max(1),
        now_ms,
        &mut live_map,
        budget,
      )
      .await
  }

  /// Sweeps one bounded page of advisory locks using a caller-owned liveness cache.
  async fn sweep_expired_holder_page_with_cache(
    &self,
    cursor: Option<&[u8]>,
    page_limit: u32,
    now_ms: u64,
    live_map: &mut HashMap<LeaseOwnerId, bool>,
    budget: TimeoutBudget,
  ) -> Result<(u32, Option<Vec<u8>>)> {
    let mut reclaimed = 0_u32;
    let (lock_li, next) = self
      .catalog
      .list_advisory_lock_page_li(cursor, page_limit, budget)
      .await?;
    for (org_id, db_id, id, lock) in lock_li {
      let live = match live_map.get(&lock.owner_id) {
        Some(live) => *live,
        None => {
          let live = self.owner_live(&lock, now_ms, budget, false).await?;
          live_map.insert(lock.owner_id, live);
          live
        }
      };
      if live {
        continue;
      }
      if self
        .catalog
        .delete_advisory_lock_if_owner(org_id, db_id, id, lock.owner_id, budget)
        .await?
      {
        reclaimed = reclaimed.saturating_add(1);
      }
    }
    Ok((reclaimed, next))
  }

  /// Whether the compute node behind `owner_id` holds a live heartbeat.
  ///
  /// The owner bytes embed the complete node id, so a 64-bit node id is looked
  /// up without any `u32` truncation. One point lookup replaces the former
  /// full-table scan of every node lease. `missing_live` picks the policy for
  /// an absent row: a conflict path treats it as unknown and keeps the lease,
  /// while the explicit cleanup sweep treats it as dead and reclaims a row left
  /// behind by a node that never registered a heartbeat.
  async fn owner_live(
    &self,
    lock: &AdvisoryLock,
    now_ms: u64,
    budget: TimeoutBudget,
    missing_live: bool,
  ) -> Result<bool> {
    let Some(node_id) = lock.node_id() else {
      return Ok(missing_live);
    };
    let Some(lease) = self.catalog.get_node_lease(node_id.get(), budget).await? else {
      return Ok(missing_live);
    };
    Ok(lease.is_live(now_ms) && lease.node_id == node_id)
  }
}
