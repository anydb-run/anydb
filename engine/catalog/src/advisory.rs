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

use core::{cell::RefCell, future::Future};
use std::{rc::Rc, time::Instant};

use anydb_base::{
  Error as AnydbBaseError, LeaseOwnerId, NodeId, TimeoutBudget, TimeoutKind, tso_physical_ms,
};
use anydb_kv::{KvClient, KvError};
use hio::{sync::Notify, time::timeout};
use ihash::{HashMap, HashSet};

use crate::{AdvisoryKind, AdvisoryLock, AdvisoryLockId, Catalog, Error, Result};

/// Acquisition class of one advisory lock.
///
/// The class decides when the acquisition count is released: at the end of the
/// session, at `COMMIT`, or through the engine-specific named/user facade.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LockMode {
  /// PostgreSQL session-level lock released by the session.
  Session,
  /// PostgreSQL transaction-level lock released by `COMMIT`/`ROLLBACK`.
  Transaction,
  /// MariaDB `GET_LOCK` named lock released by the session.
  Named,
  /// Oracle `DBMS_LOCK` user lock released by commit or session end.
  User,
}

impl LockMode {
  /// Whether an acquisition of this class belongs to the transaction count.
  #[inline]
  pub const fn is_transaction(self) -> bool {
    matches!(self, Self::Transaction | Self::User)
  }
}

/// Acquisition class cleared at one session boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClearClass {
  /// Transaction-class acquisitions only.
  Xact,
  /// Session-class acquisitions only.
  Session,
  /// Both classes.
  All,
}

/// Key and acquisition class of one advisory-lock operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LockReq {
  /// Tenant owning the key.
  pub tenant_id: u64,
  /// Database owning the key.
  pub db_id: u64,
  /// Durable advisory key.
  pub id: AdvisoryLockId,
  /// Release class of the acquisition.
  pub mode: LockMode,
  /// Owning session.
  pub session: u64,
  /// Whether the acquisition is shared rather than exclusive.
  pub shared: bool,
}

impl LockReq {
  /// Builds one fully-qualified exclusive request.
  #[inline]
  pub const fn new(
    tenant_id: u64,
    db_id: u64,
    id: AdvisoryLockId,
    mode: LockMode,
    session: u64,
  ) -> Self {
    Self {
      tenant_id,
      db_id,
      id,
      mode,
      session,
      shared: false,
    }
  }

  /// Builds one fully-qualified shared request.
  #[inline]
  pub const fn shared(
    tenant_id: u64,
    db_id: u64,
    id: AdvisoryLockId,
    mode: LockMode,
    session: u64,
  ) -> Self {
    Self {
      tenant_id,
      db_id,
      id,
      mode,
      session,
      shared: true,
    }
  }

  /// Identity of the held entry.
  #[inline]
  const fn held_key(self) -> HeldKey {
    (self.tenant_id, self.db_id, self.id)
  }
}

/// Wakeup seam of one blocking advisory-lock waiter.
///
/// The production implementation awaits one `engine/cdc` watch event; tests
/// bind a deterministic stand-in and never sleep.
pub trait LockWake {
  /// Resolves `true` once the watched prefix may have changed, or `false` when
  /// the watcher closed and a wait can never make progress again.
  fn wait_for_change(&self) -> impl Future<Output = bool>;
}

impl LockWake for anydb_cdc::WatchWorker {
  async fn wait_for_change(&self) -> bool {
    self.recv().await.is_ok()
  }
}

/// Acquisition counts of one session inside a held lease.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct SessionCount {
  /// Session-class acquisition count.
  session_cnt: u32,
  /// Transaction-class acquisition count.
  xact_cnt: u32,
}

impl SessionCount {
  /// Whether no acquisition remains.
  #[inline]
  fn is_empty(self) -> bool {
    self.session_cnt == 0 && self.xact_cnt == 0
  }
}

/// Local holders of one durable advisory lease.
///
/// The 33-byte durable row still records a single owner, so every local holder
/// of one key shares that owner. The table below distinguishes the sessions and
/// the shared/exclusive classes that the durable row cannot express.
#[derive(Debug, Default)]
struct HeldLock {
  /// Durable owner while this core holds the lease.
  owner_id: Option<LeaseOwnerId>,
  /// Exclusive session counts; PostgreSQL allows one exclusive holder.
  excl: Option<(u64, SessionCount)>,
  /// Shared holders keyed by session.
  shared: HashMap<u64, SessionCount>,
}

impl HeldLock {
  /// Whether no acquisition remains.
  #[inline]
  fn is_empty(&self) -> bool {
    self.excl.is_none() && self.shared.is_empty()
  }

  /// Whether `session` still holds an acquisition of this lease.
  #[inline]
  fn holds(&self, session: u64) -> bool {
    self.excl.is_some_and(|(owner, _)| owner == session) || self.shared.contains_key(&session)
  }

  /// Whether a request of `session` conflicts with another local holder.
  fn compatible(&self, session: u64, shared: bool) -> bool {
    if self.excl.is_some_and(|(owner, _)| owner != session) {
      return false;
    }
    shared || !self.shared.keys().any(|other| *other != session)
  }

  /// Records one acquisition count.
  fn record(&mut self, session: u64, shared: bool, xact: bool) {
    if shared {
      let count = self.shared.entry(session).or_default();
      if xact {
        count.xact_cnt = count.xact_cnt.saturating_add(1);
      } else {
        count.session_cnt = count.session_cnt.saturating_add(1);
      }
      return;
    }
    match &mut self.excl {
      Some((owner, count)) if *owner == session => {
        if xact {
          count.xact_cnt = count.xact_cnt.saturating_add(1);
        } else {
          count.session_cnt = count.session_cnt.saturating_add(1);
        }
      }
      slot => {
        *slot = Some((
          session,
          SessionCount {
            session_cnt: u32::from(!xact),
            xact_cnt: u32::from(xact),
          },
        ));
      }
    }
  }

  /// Clears one session's counts of the selected acquisition class.
  fn clear(&mut self, session: u64, xact: bool, both: bool) {
    let clear_count = |count: &mut SessionCount| {
      if both || xact {
        count.xact_cnt = 0;
      }
      if both || !xact {
        count.session_cnt = 0;
      }
    };
    if let Some((owner, count)) = &mut self.excl
      && *owner == session
    {
      clear_count(count);
      if count.is_empty() {
        self.excl = None;
      }
    }
    if let Some(count) = self.shared.get_mut(&session) {
      clear_count(count);
      if count.is_empty() {
        self.shared.remove(&session);
      }
    }
  }
}

/// Decrements one acquisition count of `session`, returning whether it existed.
fn take_one(entry: &mut HeldLock, session: u64, shared: bool, xact: bool) -> bool {
  let count = if shared {
    entry.shared.get_mut(&session)
  } else {
    entry
      .excl
      .as_mut()
      .filter(|(owner, _)| *owner == session)
      .map(|(_, count)| count)
  };
  let Some(count) = count else {
    return false;
  };
  let slot = if xact {
    &mut count.xact_cnt
  } else {
    &mut count.session_cnt
  };
  if *slot == 0 {
    return false;
  }
  *slot -= 1;
  if count.is_empty() {
    if shared {
      entry.shared.remove(&session);
    } else {
      entry.excl = None;
    }
  }
  true
}

/// Identity of one held advisory lock.
type HeldKey = (u64, u64, AdvisoryLockId);

/// Exclusive in-flight slot of one [`HeldKey`].
///
/// The manager is single-core but not single-task: `release` suspends inside
/// its durable CAS while another task may inspect `held`. Every async operation
/// on one key owns this guard across all its awaits, so a peer never observes
/// or mutates a half-updated entry of the same key.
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
  /// Leases a disconnected session released synchronously, flushed before the
  /// next advisory operation so a reconnecting client never observes them.
  pending: RefCell<Vec<(HeldKey, LeaseOwnerId)>>,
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
      owner_id,
      ttl_ms,
      held: RefCell::new(HashMap::default()),
      in_flight: RefCell::new(HashMap::default()),
      pending: RefCell::new(Vec::new()),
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
  pub fn stage_release_all(&self, tenant_id: u64, db_id: u64, session: u64) {
    let mut held = self.held.borrow_mut();
    let mut pending = self.pending.borrow_mut();
    let mut remove_li = Vec::new();
    for (key, entry) in held.iter_mut() {
      if key.0 != tenant_id || key.1 != db_id || !entry.holds(session) {
        continue;
      }
      entry.clear(session, false, true);
      if entry.is_empty() {
        if let Some(owner) = entry.owner_id {
          pending.push((*key, owner));
        }
        remove_li.push(*key);
      }
    }
    for key in remove_li {
      held.remove(&key);
    }
  }

  /// Deletes every staged release from the durable lease store.
  pub async fn flush_pending(&self, budget: TimeoutBudget) -> Result<()> {
    let pending_li: Vec<(HeldKey, LeaseOwnerId)> = self.pending.borrow_mut().drain(..).collect();
    for ((tenant_id, db_id, id), owner) in pending_li {
      self
        .catalog
        .release_advisory_lock(tenant_id, db_id, id, owner, budget)
        .await?;
    }
    Ok(())
  }

  /// Waits until no other operation owns `key`, then reserves its slot.
  ///
  /// The map probe yields the exact notifier the current owner broadcasts on. A
  /// single-core executor has no suspension point between the probe and the
  /// first poll of `notified`, so a completion cannot slip into that window.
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
    let (local_ok, need_lease) = {
      let held = self.held.borrow();
      match held.get(&key) {
        None => (true, true),
        Some(entry) => (
          entry.compatible(req.session, req.shared),
          entry.owner_id.is_none(),
        ),
      }
    };
    if !local_ok {
      return Ok(false);
    }
    let acquired = if need_lease {
      self.acquire_durable(req, budget).await?
    } else {
      None
    };
    if need_lease && acquired.is_none() {
      return Ok(false);
    }
    // A concurrent task on this core may have recorded a conflicting holder
    // while this one was suspended, so re-check before committing the count.
    let mut held = self.held.borrow_mut();
    let entry = held.entry(key).or_default();
    if !entry.compatible(req.session, req.shared) {
      return Ok(false);
    }
    if let Some(owner) = acquired {
      entry.owner_id = Some(owner);
    }
    if entry.owner_id.is_none() {
      return Ok(false);
    }
    entry.record(req.session, req.shared, req.mode.is_transaction());
    Ok(true)
  }

  /// Acquires the durable lease for one key, reclaiming a dead holder.
  async fn acquire_durable(
    &self,
    req: LockReq,
    budget: TimeoutBudget,
  ) -> Result<Option<LeaseOwnerId>> {
    let template = AdvisoryLock {
      owner_id: self.owner_id,
      expire_ts_ms: 0,
      kind: req.id.kind,
      lock_id: req.id.value,
    };
    if let Some(lock) = self
      .catalog
      .acquire_advisory_lock(req.tenant_id, req.db_id, template, self.ttl_ms, budget)
      .await?
    {
      return Ok(Some(lock.owner_id));
    }
    let Some(current) = self
      .catalog
      .get_advisory_lock(req.tenant_id, req.db_id, req.id, budget)
      .await?
    else {
      return Ok(None);
    };
    if current.is_live(self.now_ms().await?) {
      return Ok(None);
    }
    // The recorded holder's lease expired; reclaim it with a compare-and-delete
    // on its owner, so a peer that took it over concurrently is never erased.
    if !self
      .catalog
      .delete_advisory_lock_if_owner(req.tenant_id, req.db_id, req.id, current.owner_id, budget)
      .await?
    {
      return Ok(None);
    }
    Ok(
      self
        .catalog
        .acquire_advisory_lock(req.tenant_id, req.db_id, template, self.ttl_ms, budget)
        .await?
        .map(|lock| lock.owner_id),
    )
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
      if self.try_acquire(req, budget).await? {
        return Ok(true);
      }
      // Never sleep past the statement or lock budget: race the wake against
      // the remaining budget instead of waiting unconditionally.
      match budget.remaining_dur(Instant::now()) {
        Some(remain) => match timeout(remain, wake.wait_for_change()).await {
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
          if !wake.wait_for_change().await {
            return Ok(false);
          }
        }
      }
    }
  }

  /// Releases one acquisition of `req.mode` for `req.session`.
  pub async fn release(&self, req: LockReq, budget: TimeoutBudget) -> Result<bool> {
    self.flush_pending(budget).await?;
    let key = req.held_key();
    let _guard = self.lock_key(key).await;
    let Some(mut entry) = self.held.borrow_mut().remove(&key) else {
      return Ok(false);
    };
    if !take_one(
      &mut entry,
      req.session,
      req.shared,
      req.mode.is_transaction(),
    ) {
      self.held.borrow_mut().insert(key, entry);
      return Ok(false);
    }
    self.commit_count(req, key, entry, budget).await?;
    Ok(true)
  }

  /// Releases every transaction-class acquisition of one session.
  pub async fn release_transaction(
    &self,
    tenant_id: u64,
    db_id: u64,
    session: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .release_matching(tenant_id, db_id, session, ClearClass::Xact, budget)
      .await
  }

  /// Releases every session-class acquisition of one session.
  pub async fn release_session(
    &self,
    tenant_id: u64,
    db_id: u64,
    session: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .release_matching(tenant_id, db_id, session, ClearClass::Session, budget)
      .await
  }

  /// Releases every acquisition of one session, both classes included.
  pub async fn release_all(
    &self,
    tenant_id: u64,
    db_id: u64,
    session: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .release_matching(tenant_id, db_id, session, ClearClass::All, budget)
      .await
  }

  /// Clears the selected acquisition class of one session.
  async fn release_matching(
    &self,
    tenant_id: u64,
    db_id: u64,
    session: u64,
    class: ClearClass,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self.flush_pending(budget).await?;
    let xact = matches!(class, ClearClass::Xact);
    let both = matches!(class, ClearClass::All);
    let key_li: Vec<HeldKey> = {
      let held = self.held.borrow();
      held
        .iter()
        .filter(|((tenant, db, _), entry)| {
          *tenant == tenant_id && *db == db_id && entry.holds(session)
        })
        .map(|(key, _)| *key)
        .collect()
    };
    for key in key_li {
      let _guard = self.lock_key(key).await;
      let Some(mut entry) = self.held.borrow_mut().remove(&key) else {
        continue;
      };
      entry.clear(session, xact, both);
      let mode = if xact {
        LockMode::Transaction
      } else {
        LockMode::Session
      };
      let req = LockReq::new(key.0, key.1, key.2, mode, session);
      self.commit_count(req, key, entry, budget).await?;
    }
    Ok(())
  }

  /// Whether `session` still holds at least one lease in `(tenant, db)`.
  pub fn session_holds(&self, tenant_id: u64, db_id: u64, session: u64) -> bool {
    self
      .held
      .borrow()
      .iter()
      .any(|((tenant, db, _), entry)| *tenant == tenant_id && *db == db_id && entry.holds(session))
  }

  /// Extends every live lease owned by this core.
  pub async fn renew_all(&self, budget: TimeoutBudget) -> Result<()> {
    self.flush_pending(budget).await?;
    let scope_li: Vec<(HeldKey, LeaseOwnerId)> = {
      let held = self.held.borrow();
      held
        .iter()
        .filter_map(|(key, entry)| {
          let owner = entry.owner_id?;
          (!entry.is_empty()).then_some((*key, owner))
        })
        .collect()
    };
    for ((tenant_id, db_id, id), owner) in scope_li {
      let key = (tenant_id, db_id, id);
      let _guard = self.lock_key(key).await;
      // A concurrent release may have dropped this entry before the guard was
      // granted, so the snapshot is only a candidate list.
      if !self.held.borrow().contains_key(&key) {
        continue;
      }
      let template = AdvisoryLock {
        owner_id: owner,
        expire_ts_ms: 0,
        kind: id.kind,
        lock_id: id.value,
      };
      if self
        .catalog
        .renew_advisory_lock(tenant_id, db_id, template, self.ttl_ms, budget)
        .await?
        .is_none()
      {
        self.held.borrow_mut().remove(&key);
      }
    }
    Ok(())
  }

  /// Applies one updated count record, deleting the lease when it is empty.
  async fn commit_count(
    &self,
    req: LockReq,
    key: HeldKey,
    entry: HeldLock,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if entry.is_empty() {
      if let Some(owner) = entry.owner_id {
        self
          .catalog
          .release_advisory_lock(req.tenant_id, req.db_id, req.id, owner, budget)
          .await?;
      }
      self.held.borrow_mut().remove(&key);
      return Ok(());
    }
    let Some(owner) = entry.owner_id else {
      return Err(Error::CorruptValue);
    };
    let template = AdvisoryLock {
      owner_id: owner,
      expire_ts_ms: 0,
      kind: req.id.kind,
      lock_id: req.id.value,
    };
    if self
      .catalog
      .renew_advisory_lock(req.tenant_id, req.db_id, template, self.ttl_ms, budget)
      .await?
      .is_none()
    {
      self.held.borrow_mut().remove(&key);
      return Err(Error::CorruptValue);
    }
    self.held.borrow_mut().insert(key, entry);
    Ok(())
  }

  /// Deletes every lease whose recorded holder node is no longer live.
  ///
  /// Returns the number of reclaimed leases. A live lock is only reclaimed when
  /// its owner has no live `SYS_NODE_LEASE`, so a transient lease renewal
  /// failure does not steal a lock from a healthy peer.
  pub async fn sweep_expired_holder(&self, budget: TimeoutBudget) -> Result<u32> {
    let now_ms = self.now_ms().await?;
    let live_owner: HashSet<LeaseOwnerId> = self
      .catalog
      .list_node_lease_li(budget)
      .await?
      .into_iter()
      .filter(|lease| lease.is_live(now_ms))
      .map(|lease| lease.owner_id)
      .collect();
    let lock_li = self.catalog.list_advisory_lock_all_li(budget).await?;
    let mut reclaimed = 0_u32;
    for (tenant_id, db_id, id, lock) in lock_li {
      if live_owner.contains(&lock.owner_id) {
        continue;
      }
      if self
        .catalog
        .delete_advisory_lock_if_owner(tenant_id, db_id, id, lock.owner_id, budget)
        .await?
      {
        reclaimed = reclaimed.saturating_add(1);
      }
    }
    Ok(reclaimed)
  }
}
