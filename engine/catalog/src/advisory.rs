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
use std::time::Instant;

use anydb_base::{
  Error as AnydbBaseError, LeaseOwnerId, NodeId, TimeoutBudget, TimeoutKind, tso_physical_ms,
};
use anydb_kv::{KvClient, KvError};
use hio::time::timeout;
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
}

impl LockReq {
  /// Builds one fully-qualified request.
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

/// One session's acquisition counts of a held lease.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct HeldLock {
  /// Owning session identifier.
  session: u64,
  /// Session-class acquisition count.
  session_cnt: u32,
  /// Transaction-class acquisition count.
  xact_cnt: u32,
}

impl HeldLock {
  /// Whether no acquisition remains.
  #[inline]
  fn is_empty(self) -> bool {
    self.session_cnt == 0 && self.xact_cnt == 0
  }
}

/// Identity of one held advisory lock.
type HeldKey = (u64, u64, AdvisoryLockId);

/// Per-core cluster advisory lock manager.
pub struct AdvisoryLockManager<B: KvClient> {
  catalog: Catalog<B>,
  node_id: NodeId,
  owner_id: LeaseOwnerId,
  ttl_ms: u64,
  held: RefCell<HashMap<HeldKey, HeldLock>>,
}

impl<B: KvClient> AdvisoryLockManager<B> {
  /// Builds one manager over the catalog and node identity.
  pub fn new(catalog: Catalog<B>, node_id: NodeId, owner_id: LeaseOwnerId, ttl_ms: u64) -> Self {
    Self {
      catalog,
      node_id,
      owner_id,
      ttl_ms,
      held: RefCell::new(HashMap::default()),
    }
  }

  /// Borrows the underlying catalog.
  #[inline]
  pub fn catalog(&self) -> &Catalog<B> {
    &self.catalog
  }

  /// Node identifier owned by this manager.
  #[inline]
  pub const fn node_id(&self) -> NodeId {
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

  /// Whether `owner_id` currently owns a live node lease.
  async fn owner_live(&self, owner_id: LeaseOwnerId, budget: TimeoutBudget) -> Result<bool> {
    let now_ms = self.now_ms().await?;
    Ok(
      self
        .catalog
        .list_node_lease_li(budget)
        .await?
        .iter()
        .any(|lease| lease.owner_id == owner_id && lease.is_live(now_ms)),
    )
  }

  /// Attempts one non-blocking acquisition.
  ///
  /// A live lease held by a different, still-live node is denied. A lease whose
  /// holder node lease expired is deleted first, so a crashed compute node can
  /// never keep the key forever.
  pub async fn try_acquire(&self, req: LockReq, budget: TimeoutBudget) -> Result<bool> {
    // Multiple sessions of one worker core share `owner_id`, so a row owned by
    // another local session is not a stale lease: the durable CAS would succeed
    // and silently steal the lock. Only the owning session may re-enter.
    if let Some(entry) = self.held.borrow().get(&req.held_key())
      && entry.session != req.session
    {
      return Ok(false);
    }
    let template = AdvisoryLock {
      owner_id: self.owner_id,
      expire_ts_ms: 0,
      kind: req.id.kind,
      lock_id: req.id.value,
    };
    if self
      .catalog
      .acquire_advisory_lock(req.tenant_id, req.db_id, template, self.ttl_ms, budget)
      .await?
      .is_some()
    {
      self.record(req);
      return Ok(true);
    }
    let Some(current) = self
      .catalog
      .get_advisory_lock(req.tenant_id, req.db_id, req.id, budget)
      .await?
    else {
      return Ok(false);
    };
    if current.owner_id == self.owner_id || self.owner_live(current.owner_id, budget).await? {
      return Ok(false);
    }
    // The recorded holder's node lease is gone; reclaim the stale lease with a
    // compare-and-delete on its owner, so a peer that took it over concurrently
    // is never erased.
    let reclaimed = self
      .catalog
      .delete_advisory_lock_if_owner(req.tenant_id, req.db_id, req.id, current.owner_id, budget)
      .await?;
    if !reclaimed {
      return Ok(false);
    }
    if self
      .catalog
      .acquire_advisory_lock(req.tenant_id, req.db_id, template, self.ttl_ms, budget)
      .await?
      .is_some()
    {
      self.record(req);
      return Ok(true);
    }
    Ok(false)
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

  /// Records one successful acquisition.
  fn record(&self, req: LockReq) {
    let mut held = self.held.borrow_mut();
    let entry = held.entry(req.held_key()).or_insert(HeldLock {
      session: req.session,
      session_cnt: 0,
      xact_cnt: 0,
    });
    if entry.session != req.session {
      *entry = HeldLock {
        session: req.session,
        session_cnt: 0,
        xact_cnt: 0,
      };
    }
    if req.mode.is_transaction() {
      entry.xact_cnt = entry.xact_cnt.saturating_add(1);
    } else {
      entry.session_cnt = entry.session_cnt.saturating_add(1);
    }
  }

  /// Releases one acquisition of `req.mode` for `req.session`.
  pub async fn release(&self, req: LockReq, budget: TimeoutBudget) -> Result<bool> {
    let key = req.held_key();
    let Some(mut entry) = self.held.borrow().get(&key).copied() else {
      return Ok(false);
    };
    if entry.session != req.session {
      return Ok(false);
    }
    if req.mode.is_transaction() {
      if entry.xact_cnt == 0 {
        return Ok(false);
      }
      entry.xact_cnt -= 1;
    } else {
      if entry.session_cnt == 0 {
        return Ok(false);
      }
      entry.session_cnt -= 1;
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
    let key_li: Vec<(HeldKey, HeldLock)> = {
      let held = self.held.borrow();
      held
        .iter()
        .filter(|((tenant, db, _), entry)| {
          *tenant == tenant_id && *db == db_id && entry.session == session && entry.xact_cnt > 0
        })
        .map(|(key, entry)| (*key, *entry))
        .collect()
    };
    for (key, mut entry) in key_li {
      entry.xact_cnt = 0;
      let req = LockReq::new(key.0, key.1, key.2, LockMode::Transaction, session);
      self.commit_count(req, key, entry, budget).await?;
    }
    Ok(())
  }

  /// Releases every acquisition of one session.
  pub async fn release_session(
    &self,
    tenant_id: u64,
    db_id: u64,
    session: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let key_li: Vec<(HeldKey, HeldLock)> = {
      let held = self.held.borrow();
      held
        .iter()
        .filter(|((tenant, db, _), entry)| {
          *tenant == tenant_id && *db == db_id && entry.session == session
        })
        .map(|(key, entry)| (*key, *entry))
        .collect()
    };
    for (key, mut entry) in key_li {
      entry.session_cnt = 0;
      entry.xact_cnt = 0;
      let req = LockReq::new(key.0, key.1, key.2, LockMode::Session, session);
      self.commit_count(req, key, entry, budget).await?;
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
      self
        .catalog
        .release_advisory_lock(req.tenant_id, req.db_id, req.id, self.owner_id, budget)
        .await?;
      self.held.borrow_mut().remove(&key);
      return Ok(());
    }
    let template = AdvisoryLock {
      owner_id: self.owner_id,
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
