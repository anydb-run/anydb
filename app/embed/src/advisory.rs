//! Cluster-scoped advisory locks backed by `SYS_ADVISORY_LOCK` leases.
//!
//! The synchronous virtual-catalog evaluator parks each request through
//! [`AdvisoryRemote`](anydb_sysview::AdvisoryRemote); this module resolves it
//! against the catalog lease store so two stateless compute nodes exclude each
//! other through TiKV instead of per-core memory.
//!
//! One catalog row backs each key. The coordinator records which local sessions
//! share or exclusively hold that row, so a single core admits many shared
//! sessions while still excluding every other node through the lease store.

use core::cell::RefCell;
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, LeaseOwnerId, TenantId, TimeoutBudget};
use anydb_catalog::{AdvisoryKind, AdvisoryLock, AdvisoryLockId, Catalog, Result as CatalogResult};
use anydb_kv::KvBackend;
use anydb_sysview::{
  AdvisoryCall, AdvisoryFuture, AdvisoryKey, AdvisoryOp, AdvisoryRemote, AdvisoryReply,
  Error as SysviewError, Result as SysviewResult,
};
use hio::time::sleep;
use hio_sync::AbortToken;
use ihash::HashMap;

/// Lease lifetime granted to one advisory-lock owner.
pub(crate) const ADVISORY_LOCK_TTL_MS: u64 = 60_000;
/// Interval between retries of a blocking advisory-lock acquisition.
const ADVISORY_POLL_INTERVAL: Duration = Duration::from_millis(5);

/// `(tenant, database, key space, lock)` identity of one advisory lease.
type LeaseKey = (u64, u64, AdvisoryKind, u64);
/// Held-lease table of one core.
type HeldMap = HashMap<LeaseKey, LeaseState>;
/// One lease identity and the catalog owner that must release it.
type PendingRelease = (LeaseKey, LeaseOwnerId);

/// Local holders of one cluster advisory lease.
#[derive(Debug, Default)]
struct LeaseState {
  /// Catalog owner while this core holds the cluster lease.
  lease_owner: Option<LeaseOwnerId>,
  /// Exclusive holder `(session, session_cnt, xact_cnt)`.
  excl: Option<(u64, u32, u32)>,
  /// Shared holders keyed by session, each `(session_cnt, xact_cnt)`.
  shared_map: HashMap<u64, (u32, u32)>,
}

impl LeaseState {
  /// Whether no local session still holds the lease.
  #[inline]
  fn is_empty(&self) -> bool {
    self.excl.is_none() && self.shared_map.is_empty()
  }

  /// Whether `session` still holds either acquisition class.
  #[inline]
  fn holds(&self, session: u64) -> bool {
    self.excl.is_some_and(|(owner, ..)| owner == session) || self.shared_map.contains_key(&session)
  }

  /// Whether a request of `session` conflicts with another local holder.
  ///
  /// An exclusive request still conflicts while another session holds a shared
  /// acquisition; a shared request only conflicts with another session's
  /// exclusive acquisition.
  fn compatible(&self, session: u64, shared: bool) -> bool {
    if self.excl.is_some_and(|(owner, ..)| owner != session) {
      return false;
    }
    shared || !self.shared_map.keys().any(|other| *other != session)
  }

  /// Records one acquisition count of `session`.
  fn record(&mut self, session: u64, shared: bool, xact: bool) {
    if shared {
      let counts = self.shared_map.entry(session).or_default();
      if xact {
        counts.1 = counts.1.saturating_add(1);
      } else {
        counts.0 = counts.0.saturating_add(1);
      }
      return;
    }
    match &mut self.excl {
      Some((owner, session_cnt, xact_cnt)) if *owner == session => {
        if xact {
          *xact_cnt = xact_cnt.saturating_add(1);
        } else {
          *session_cnt = session_cnt.saturating_add(1);
        }
      }
      slot => {
        *slot = Some((session, u32::from(!xact), u32::from(xact)));
      }
    }
  }

  /// Clears one session's acquisition counts of the selected scope.
  fn clear(&mut self, session: u64, scope: ReleaseScope) {
    if let Some((owner, session_cnt, xact_cnt)) = &mut self.excl
      && *owner == session
    {
      match scope {
        ReleaseScope::Session => *session_cnt = 0,
        ReleaseScope::Xact => *xact_cnt = 0,
        ReleaseScope::All => {
          *session_cnt = 0;
          *xact_cnt = 0;
        }
      }
      if *session_cnt == 0 && *xact_cnt == 0 {
        self.excl = None;
      }
    }
    if let Some(counts) = self.shared_map.get_mut(&session) {
      match scope {
        ReleaseScope::Session => counts.0 = 0,
        ReleaseScope::Xact => counts.1 = 0,
        ReleaseScope::All => {
          counts.0 = 0;
          counts.1 = 0;
        }
      }
      if counts.0 == 0 && counts.1 == 0 {
        self.shared_map.remove(&session);
      }
    }
  }
}

/// Session and namespace of one advisory request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LockScope {
  /// Tenant owning the key.
  tenant: TenantId,
  /// Database owning the key.
  db: DatabaseId,
  /// Session requesting the key.
  session: u64,
}

/// Arguments of one acquisition attempt.
struct AcquireArgs<'a> {
  /// Requested advisory key.
  key: AdvisoryKey,
  /// Whether the acquisition belongs to the current transaction.
  xact: bool,
  /// Whether to wait for a conflicting owner instead of returning `Denied`.
  blocking: bool,
  /// Whether the acquisition is shared.
  shared: bool,
  /// Statement budget of the caller.
  budget: TimeoutBudget,
  /// Cancel token that interrupts a blocking wait.
  cancel: Option<&'a AbortToken>,
}

/// Session and namespace context of one remote advisory facade.
#[derive(Clone)]
struct RemoteScope {
  /// Tenant owning the keys.
  tenant: TenantId,
  /// Database owning the keys.
  db: DatabaseId,
  /// Session requesting the keys.
  session: u64,
  /// Statement budget of the session.
  budget: TimeoutBudget,
  /// Cancel token that interrupts a blocking wait.
  cancel: Option<AbortToken>,
}

/// Per-core coordinator of cluster advisory-lock leases.
pub struct AdvisoryCoordinator {
  catalog: Rc<Catalog<KvBackend>>,
  /// Process-unique owner prefix of this coordinator.
  owner_nonce: [u8; 8],
  held_map: RefCell<HeldMap>,
  /// Leases staged synchronously by a dropping session, flushed before the
  /// next catalog operation so a reconnecting client never observes them.
  pending_release_li: RefCell<Vec<PendingRelease>>,
}

impl AdvisoryCoordinator {
  /// Builds one coordinator over the core catalog and node identity.
  pub fn new(catalog: Rc<Catalog<KvBackend>>, _node_id: u32) -> Self {
    let nonce = LeaseOwnerId::generate().get();
    let mut owner_nonce = [0_u8; 8];
    owner_nonce.copy_from_slice(&nonce[..8]);
    Self {
      catalog,
      owner_nonce,
      held_map: RefCell::new(HashMap::default()),
      pending_release_li: RefCell::new(Vec::new()),
    }
  }

  /// Stages every lease of one dropping session for the next catalog flush.
  pub fn stage_release_all(&self, tenant: TenantId, db: DatabaseId, session: u64) {
    let mut held_map = self.held_map.borrow_mut();
    let mut pending = self.pending_release_li.borrow_mut();
    let mut remove_li = Vec::new();
    for (lease_key, state) in held_map.iter_mut() {
      if lease_key.0 != tenant.get() || lease_key.1 != db.get() || !state.holds(session) {
        continue;
      }
      state.clear(session, ReleaseScope::All);
      if state.is_empty() {
        if let Some(owner) = state.lease_owner {
          pending.push((*lease_key, owner));
        }
        remove_li.push(*lease_key);
      }
    }
    for lease_key in remove_li {
      held_map.remove(&lease_key);
    }
  }

  /// Deletes every staged lease from the catalog.
  ///
  /// # Errors
  ///
  /// Returns the first catalog lease-store failure.
  pub async fn flush_pending_release(&self, budget: TimeoutBudget) -> CatalogResult<()> {
    let pending_li: Vec<PendingRelease> = self.pending_release_li.borrow_mut().drain(..).collect();
    for ((tenant, db, kind, lock_id), owner) in pending_li {
      self
        .catalog
        .release_advisory_lock(
          tenant,
          db,
          AdvisoryLockId::new(kind, lock_id),
          owner,
          budget,
        )
        .await?;
    }
    Ok(())
  }

  /// Releases any pending release staged for `lease_key` before re-acquiring.
  ///
  /// The catalog owner of one key is stable for this coordinator, so a stale
  /// staged release would delete the lease this task is about to recreate.
  /// Draining it first pins the ordering: release completes, then acquire runs.
  ///
  /// # Errors
  ///
  /// Returns the first catalog lease-store failure.
  async fn flush_pending_key(&self, lease_key: LeaseKey) -> CatalogResult<()> {
    let pending_li: Vec<PendingRelease> = {
      let mut pending = self.pending_release_li.borrow_mut();
      let mut matched = Vec::new();
      pending.retain(|entry| {
        let same = entry.0 == lease_key;
        if same {
          matched.push(*entry);
        }
        !same
      });
      matched
    };
    for ((tenant, db, kind, lock_id), owner) in pending_li {
      self
        .catalog
        .release_advisory_lock(
          tenant,
          db,
          AdvisoryLockId::new(kind, lock_id),
          owner,
          TimeoutBudget::empty(),
        )
        .await?;
    }
    Ok(())
  }

  /// Stable catalog owner of one key on this coordinator.
  ///
  /// The process-unique prefix keeps two cores on one node from deriving the
  /// same owner, while the key half keeps distinct keys apart.
  fn owner(&self, lock_id: u64) -> LeaseOwnerId {
    let mut raw = [0_u8; 16];
    raw[..8].copy_from_slice(&self.owner_nonce);
    raw[8..].copy_from_slice(&lock_id.to_be_bytes());
    LeaseOwnerId::new(raw)
  }

  /// Acquires `key` for `session`, optionally blocking until it is free.
  ///
  /// # Errors
  ///
  /// Returns the catalog lease-store failure.
  async fn acquire(
    &self,
    scope: LockScope,
    args: AcquireArgs<'_>,
  ) -> CatalogResult<AcquireOutcome> {
    let AcquireArgs {
      key,
      xact,
      blocking,
      shared,
      budget,
      cancel,
    } = args;
    self.flush_pending_release(TimeoutBudget::empty()).await?;
    let (kind, lock_id) = lock_id_of(key);
    let lease_key = (scope.tenant.get(), scope.db.get(), kind, lock_id);
    let owner_id = self.owner(lock_id);
    let template = AdvisoryLock {
      owner_id,
      expire_ts_ms: 0,
      kind,
      lock_id,
    };
    loop {
      // Never hand an already-expired budget to the lease store: it would
      // surface as a storage failure instead of a clean denial.
      if budget.expired_kind(Instant::now()).is_some() {
        return Ok(AcquireOutcome::Denied);
      }
      let local_ok = self
        .held_map
        .borrow()
        .get(&lease_key)
        .is_none_or(|state| state.compatible(scope.session, shared));
      if local_ok {
        // The catalog admits one owner per key, so a key not yet held by this
        // coordinator must be registered even for a shared acquisition.
        let need_lease = self
          .held_map
          .borrow()
          .get(&lease_key)
          .is_none_or(|state| state.lease_owner.is_none());
        let acquired = if need_lease {
          // A release staged between the entry flush and this point would
          // delete the lease we are about to recreate with the same owner.
          self.flush_pending_key(lease_key).await?;
          self
            .catalog
            .acquire_advisory_lock(
              scope.tenant.get(),
              scope.db.get(),
              template,
              ADVISORY_LOCK_TTL_MS,
              budget,
            )
            .await?
            .map(|lock| lock.owner_id)
        } else {
          None
        };
        if !need_lease || acquired.is_some() {
          let mut held_map = self.held_map.borrow_mut();
          let state = held_map.entry(lease_key).or_default();
          // Re-check after the catalog await: a concurrent task on this core may
          // have recorded a conflicting holder while this one was suspended.
          if state.compatible(scope.session, shared) {
            if let Some(owner) = acquired
              && state.lease_owner.is_none()
            {
              state.lease_owner = Some(owner);
            }
            // A drop may have staged a release for this key during the await;
            // the lease is live again, so discard that stale entry.
            if acquired.is_some() {
              self
                .pending_release_li
                .borrow_mut()
                .retain(|entry| entry.0 != lease_key);
            }
            state.record(scope.session, shared, xact);
            return Ok(AcquireOutcome::Granted);
          }
        }
      }
      if cancel.is_some_and(AbortToken::is_aborted) {
        return Ok(AcquireOutcome::Cancelled);
      }
      if !blocking {
        return Ok(AcquireOutcome::Denied);
      }
      // Sleep only up to the earliest deadline so `lock_timeout` fires when it
      // expires instead of one poll interval later.
      let pause = match budget.remaining_dur(Instant::now()) {
        Some(remaining) if remaining.is_zero() => return Ok(AcquireOutcome::Denied),
        Some(remaining) => ADVISORY_POLL_INTERVAL.min(remaining),
        None => ADVISORY_POLL_INTERVAL,
      };
      sleep(pause).await;
    }
  }

  /// Releases one session-level acquisition of `key`.
  ///
  /// # Errors
  ///
  /// Returns the catalog lease-store failure.
  pub async fn release(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    session: u64,
    key: AdvisoryKey,
    shared: bool,
  ) -> CatalogResult<bool> {
    self.flush_pending_release(TimeoutBudget::empty()).await?;
    let (kind, lock_id) = lock_id_of(key);
    let lease_key = (tenant.get(), db.get(), kind, lock_id);
    let empty_owner = {
      let mut held_map = self.held_map.borrow_mut();
      let Some(state) = held_map.get_mut(&lease_key) else {
        return Ok(false);
      };
      let released = if shared {
        match state.shared_map.get_mut(&session) {
          Some(counts) if counts.0 > 0 => {
            counts.0 = counts.0.saturating_sub(1);
            if counts.0 == 0 && counts.1 == 0 {
              state.shared_map.remove(&session);
            }
            true
          }
          _ => false,
        }
      } else {
        match &mut state.excl {
          Some((owner, session_cnt, xact_cnt)) if *owner == session && *session_cnt > 0 => {
            *session_cnt = session_cnt.saturating_sub(1);
            if *session_cnt == 0 && *xact_cnt == 0 {
              state.excl = None;
            }
            true
          }
          _ => false,
        }
      };
      if !released {
        return Ok(false);
      }
      let owner = state.lease_owner;
      let empty = state.is_empty();
      if empty {
        held_map.remove(&lease_key);
      }
      empty.then_some(owner).flatten()
    };
    if let Some(owner) = empty_owner {
      self
        .catalog
        .release_advisory_lock(
          tenant.get(),
          db.get(),
          AdvisoryLockId::new(kind, lock_id),
          owner,
          TimeoutBudget::empty(),
        )
        .await?;
    }
    Ok(true)
  }

  /// Releases every session-level lock of `session`.
  ///
  /// # Errors
  ///
  /// Returns the catalog lease-store failure.
  pub async fn release_session(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    session: u64,
  ) -> CatalogResult<()> {
    self
      .release_matching(tenant, db, session, ReleaseScope::Session)
      .await
  }

  /// Releases every transaction-level lock of `session`.
  ///
  /// # Errors
  ///
  /// Returns the catalog lease-store failure.
  pub async fn release_xact(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    session: u64,
  ) -> CatalogResult<()> {
    self
      .release_matching(tenant, db, session, ReleaseScope::Xact)
      .await
  }

  /// Releases every lock of `session`.
  ///
  /// # Errors
  ///
  /// Returns the catalog lease-store failure.
  pub async fn release_all(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    session: u64,
  ) -> CatalogResult<()> {
    self
      .release_matching(tenant, db, session, ReleaseScope::All)
      .await
  }

  /// Extends every live lease owned by this core.
  ///
  /// # Errors
  ///
  /// Returns the catalog lease-store failure.
  pub async fn renew_all(&self, budget: TimeoutBudget) -> CatalogResult<()> {
    self.flush_pending_release(TimeoutBudget::empty()).await?;
    let scope_li: Vec<(LeaseKey, LeaseOwnerId)> = {
      let held_map = self.held_map.borrow();
      held_map
        .iter()
        .filter_map(|(lease_key, state)| {
          let owner = state.lease_owner?;
          (!state.is_empty()).then_some((*lease_key, owner))
        })
        .collect()
    };
    for ((tenant, db, kind, lock_id), owner) in scope_li {
      let template = AdvisoryLock {
        owner_id: owner,
        expire_ts_ms: 0,
        kind,
        lock_id,
      };
      if self
        .catalog
        .renew_advisory_lock(tenant, db, template, ADVISORY_LOCK_TTL_MS, budget)
        .await?
        .is_none()
      {
        self
          .held_map
          .borrow_mut()
          .remove(&(tenant, db, kind, lock_id));
      }
    }
    Ok(())
  }

  /// Number of leases currently held by this core.
  pub fn held_cnt(&self) -> usize {
    self.held_map.borrow().len()
  }

  /// Whether `session` still holds at least one lease in `(tenant, db)`.
  pub fn session_holds(&self, tenant: TenantId, db: DatabaseId, session: u64) -> bool {
    self
      .held_map
      .borrow()
      .iter()
      .any(|((tenant_id, db_id, ..), state)| {
        *tenant_id == tenant.get() && *db_id == db.get() && state.holds(session)
      })
  }

  /// Builds the lease-store facade attached to one session's `SysContext`.
  pub fn remote(
    self: &Rc<Self>,
    tenant: TenantId,
    db: DatabaseId,
    session: u64,
    budget: TimeoutBudget,
    cancel: Option<AbortToken>,
  ) -> Rc<AdvisoryRemote> {
    let this = Rc::clone(self);
    let context = RemoteScope {
      tenant,
      db,
      session,
      budget,
      cancel,
    };
    let call = AdvisoryCall::new(Rc::new(move |op| {
      let this = Rc::clone(&this);
      let context = context.clone();
      Box::pin(async move { this.run(&context, op).await }) as AdvisoryFuture
    }));
    Rc::new(AdvisoryRemote::new(call))
  }

  /// Dispatches one parked request against the catalog lease store.
  async fn run(&self, scope: &RemoteScope, op: AdvisoryOp) -> SysviewResult<AdvisoryReply> {
    match op {
      AdvisoryOp::Acquire {
        key,
        xact,
        blocking,
        shared,
      } => {
        let lock_scope = LockScope {
          tenant: scope.tenant,
          db: scope.db,
          session: scope.session,
        };
        match self
          .acquire(
            lock_scope,
            AcquireArgs {
              key,
              xact,
              blocking,
              shared,
              budget: scope.budget,
              cancel: scope.cancel.as_ref(),
            },
          )
          .await
          .map_err(SysviewError::Catalog)?
        {
          AcquireOutcome::Granted => Ok(AdvisoryReply::Granted),
          AcquireOutcome::Denied => Ok(AdvisoryReply::Denied),
          AcquireOutcome::Cancelled => Err(SysviewError::Cancelled),
        }
      }
      AdvisoryOp::Unlock { key, shared } => {
        let released = self
          .release(scope.tenant, scope.db, scope.session, key, shared)
          .await
          .map_err(SysviewError::Catalog)?;
        Ok(AdvisoryReply::Unlocked(released))
      }
      AdvisoryOp::UnlockAll => {
        self
          .release_session(scope.tenant, scope.db, scope.session)
          .await
          .map_err(SysviewError::Catalog)?;
        Ok(AdvisoryReply::Unlocked(true))
      }
    }
  }

  /// Releases the selected acquisition classes of one session.
  async fn release_matching(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    session: u64,
    scope: ReleaseScope,
  ) -> CatalogResult<()> {
    self.flush_pending_release(TimeoutBudget::empty()).await?;
    let mut release_li = Vec::new();
    {
      let mut held_map = self.held_map.borrow_mut();
      let mut remove_li = Vec::new();
      for (lease_key, state) in held_map.iter_mut() {
        if lease_key.0 != tenant.get() || lease_key.1 != db.get() || !state.holds(session) {
          continue;
        }
        state.clear(session, scope);
        if state.is_empty() {
          if let Some(owner) = state.lease_owner {
            release_li.push((*lease_key, owner));
          }
          remove_li.push(*lease_key);
        }
      }
      for lease_key in remove_li {
        held_map.remove(&lease_key);
      }
    }
    for ((tenant_id, db_id, kind, lock_id), owner) in release_li {
      self
        .catalog
        .release_advisory_lock(
          tenant_id,
          db_id,
          AdvisoryLockId::new(kind, lock_id),
          owner,
          TimeoutBudget::empty(),
        )
        .await?;
    }
    Ok(())
  }
}

/// Outcome of one blocking or non-blocking acquisition attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AcquireOutcome {
  /// The lease is now held by the requesting session.
  Granted,
  /// Another owner holds the lease and the caller did not block.
  Denied,
  /// The owning session was cancelled while waiting.
  Cancelled,
}

/// Acquisition classes released at one transaction or session boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReleaseScope {
  /// Session-level acquisitions only.
  Session,
  /// Transaction-level acquisitions only.
  Xact,
  /// Both classes.
  All,
}

/// Key space and raw 64-bit identity of one advisory key.
///
/// The discriminant keeps one-argument `bigint` keys and two-argument `int4`
/// keys apart even when their 64-bit encodings are identical; the pair
/// `(1, 2)` and the `bigint` `0x0000_0001_0000_0002` therefore never share a
/// lease.
#[inline]
fn lock_id_of(key: AdvisoryKey) -> (AdvisoryKind, u64) {
  match key {
    AdvisoryKey::Big(value) => (AdvisoryKind::Big, value as u64),
    AdvisoryKey::Pair(left, right) => (
      AdvisoryKind::Pair,
      (u64::from(left as u32) << 32) | u64::from(right as u32),
    ),
  }
}
