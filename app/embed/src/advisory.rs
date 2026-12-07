//! Cluster-scoped advisory locks backed by `SYS_ADVISORY_LOCK` leases.
//!
//! The synchronous virtual-catalog evaluator parks each request through
//! [`AdvisoryRemote`](anydb_sysview::AdvisoryRemote); this module resolves it
//! against the catalog lease store so two stateless compute nodes exclude each
//! other through TiKV instead of per-core memory.
//!
//! A lease is owned by one `(node, session)` pair. Session-level and
//! transaction-level acquisitions share the same lease but keep independent
//! counts, so `pg_advisory_unlock_all` drops only the session locks while
//! `COMMIT` drops only the transaction locks.

use core::cell::RefCell;
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, LeaseOwnerId, TenantId, TimeoutBudget};
use anydb_catalog::{AdvisoryLock, Catalog, Error as CatalogError, Result as CatalogResult};
use anydb_kv::KvBackend;
use anydb_sysview::{
  AdvisoryCall, AdvisoryFuture, AdvisoryKey, AdvisoryOp, AdvisoryRemote, AdvisoryReply,
  Error as SysviewError,
};
use hio::time::sleep;
use ihash::HashMap;

/// Lease lifetime granted to one advisory-lock owner.
pub(crate) const ADVISORY_LOCK_TTL_MS: u64 = 60_000;
/// Interval between retries of a blocking advisory-lock acquisition.
const ADVISORY_POLL_INTERVAL: Duration = Duration::from_millis(5);

/// `(tenant, database, lock)` identity of one advisory lease.
type HeldKey = (u64, u64, u64);
/// Held-lease table of one core.
type HeldMap = HashMap<HeldKey, HeldLock>;
/// One held lease and its acquisition counts.
type HeldEntry = (HeldKey, HeldLock);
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

/// Acquisition counts of one advisory-lock lease held by one session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct HeldLock {
  /// Session owning the lease.
  session: u64,
  /// Session-level acquisition count.
  session_cnt: u32,
  /// Transaction-level acquisition count.
  xact_cnt: u32,
}

impl HeldLock {
  /// Whether any acquisition remains.
  #[inline]
  fn is_empty(self) -> bool {
    self.session_cnt == 0 && self.xact_cnt == 0
  }
}

/// Per-core coordinator of cluster advisory-lock leases.
pub struct AdvisoryCoordinator {
  catalog: Rc<Catalog<KvBackend>>,
  node_id: u32,
  held_map: RefCell<HeldMap>,
  /// Leases staged synchronously by a dropping session, flushed before the
  /// next catalog operation so a reconnecting client never observes them.
  pending_release_li: RefCell<Vec<HeldEntry>>,
}

impl AdvisoryCoordinator {
  /// Builds one coordinator over the core catalog and node identity.
  pub fn new(catalog: Rc<Catalog<KvBackend>>, node_id: u32) -> Self {
    Self {
      catalog,
      node_id,
      held_map: RefCell::new(HashMap::default()),
      pending_release_li: RefCell::new(Vec::new()),
    }
  }

  /// Stages every lease of one dropping session for the next catalog flush.
  pub fn stage_release_all(&self, tenant: TenantId, db: DatabaseId, session: u64) {
    let key_li: Vec<HeldKey> = {
      let held_map = self.held_map.borrow();
      held_map
        .iter()
        .filter(|((tenant_id, db_id, _), entry)| {
          entry.session == session && *tenant_id == tenant.get() && *db_id == db.get()
        })
        .map(|(key, _)| *key)
        .collect()
    };
    let mut held_map = self.held_map.borrow_mut();
    let mut pending = self.pending_release_li.borrow_mut();
    for key in key_li {
      if let Some(entry) = held_map.remove(&key) {
        pending.push((key, entry));
      }
    }
  }

  /// Deletes every staged lease from the catalog.
  ///
  /// # Errors
  ///
  /// Returns the first catalog lease-store failure.
  pub async fn flush_pending_release(&self, budget: TimeoutBudget) -> CatalogResult<()> {
    let pending_li: Vec<HeldEntry> = self.pending_release_li.borrow_mut().drain(..).collect();
    for ((tenant, db, lock_id), entry) in pending_li {
      self
        .catalog
        .release_advisory_lock(tenant, db, lock_id, self.owner(entry.session), budget)
        .await?;
    }
    Ok(())
  }

  /// Owner nonce of one `(node, session)` pair.
  ///
  /// The node identity occupies the high half so two nodes never derive the
  /// same owner for the same numeric session id.
  fn owner(&self, session: u64) -> LeaseOwnerId {
    let mut raw = [0_u8; 16];
    raw[..4].copy_from_slice(&self.node_id.to_be_bytes());
    raw[4..12].copy_from_slice(&session.to_be_bytes());
    LeaseOwnerId::new(raw)
  }

  /// Acquires `key` for `session`, optionally blocking until it is free.
  ///
  /// # Errors
  ///
  /// Returns the catalog lease-store failure.
  pub(crate) async fn acquire(
    &self,
    scope: LockScope,
    key: AdvisoryKey,
    xact: bool,
    blocking: bool,
    budget: TimeoutBudget,
  ) -> CatalogResult<bool> {
    self.flush_pending_release(TimeoutBudget::empty()).await?;
    let lock_id = lock_id_of(key);
    let held_key = (scope.tenant.get(), scope.db.get(), lock_id);
    let template = AdvisoryLock {
      owner_id: self.owner(scope.session),
      expire_ts_ms: 0,
      lock_id,
    };
    loop {
      if self
        .catalog
        .acquire_advisory_lock(
          scope.tenant.get(),
          scope.db.get(),
          template,
          ADVISORY_LOCK_TTL_MS,
          budget,
        )
        .await?
        .is_some()
      {
        let mut held_map = self.held_map.borrow_mut();
        let entry = held_map.entry(held_key).or_insert(HeldLock {
          session: scope.session,
          session_cnt: 0,
          xact_cnt: 0,
        });
        if entry.session != scope.session {
          *entry = HeldLock {
            session: scope.session,
            session_cnt: 0,
            xact_cnt: 0,
          };
        }
        if xact {
          entry.xact_cnt = entry.xact_cnt.saturating_add(1);
        } else {
          entry.session_cnt = entry.session_cnt.saturating_add(1);
        }
        return Ok(true);
      }
      if !blocking || budget.expired_kind(Instant::now()).is_some() {
        return Ok(false);
      }
      sleep(ADVISORY_POLL_INTERVAL).await;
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
  ) -> CatalogResult<bool> {
    self.flush_pending_release(TimeoutBudget::empty()).await?;
    let lock_id = lock_id_of(key);
    let scope = (tenant.get(), db.get(), lock_id);
    let Some(mut entry) = self.held_map.borrow_mut().get(&scope).copied() else {
      return Ok(false);
    };
    if entry.session != session || entry.session_cnt == 0 {
      return Ok(false);
    }
    entry.session_cnt = entry.session_cnt.saturating_sub(1);
    self.commit_count(tenant, db, scope, entry).await?;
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
    let scope_li: Vec<(u64, u64, u64, u64)> = {
      let held_map = self.held_map.borrow();
      held_map
        .iter()
        .map(|((tenant, db, lock_id), entry)| (*tenant, *db, *lock_id, entry.session))
        .collect()
    };
    for (tenant, db, lock_id, session) in scope_li {
      let template = AdvisoryLock {
        owner_id: self.owner(session),
        expire_ts_ms: 0,
        lock_id,
      };
      if self
        .catalog
        .renew_advisory_lock(tenant, db, template, ADVISORY_LOCK_TTL_MS, budget)
        .await?
        .is_none()
      {
        self.held_map.borrow_mut().remove(&(tenant, db, lock_id));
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
      .any(|((tenant_id, db_id, _), entry)| {
        *tenant_id == tenant.get() && *db_id == db.get() && entry.session == session
      })
  }

  /// Builds the lease-store facade attached to one session's `SysContext`.
  pub fn remote(
    self: &Rc<Self>,
    tenant: TenantId,
    db: DatabaseId,
    session: u64,
    budget: TimeoutBudget,
  ) -> Rc<AdvisoryRemote> {
    let this = Rc::clone(self);
    let call = AdvisoryCall::new(Rc::new(move |op| {
      let this = Rc::clone(&this);
      Box::pin(async move { this.run(tenant, db, session, op, budget).await }) as AdvisoryFuture
    }));
    Rc::new(AdvisoryRemote::new(call))
  }

  /// Dispatches one parked request against the catalog lease store.
  async fn run(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    session: u64,
    op: AdvisoryOp,
    budget: TimeoutBudget,
  ) -> anydb_sysview::Result<AdvisoryReply> {
    match op {
      AdvisoryOp::Acquire {
        key,
        xact,
        blocking,
      } => {
        let scope = LockScope {
          tenant,
          db,
          session,
        };
        let granted = self
          .acquire(scope, key, xact, blocking, budget)
          .await
          .map_err(SysviewError::Catalog)?;
        Ok(if granted {
          AdvisoryReply::Granted
        } else {
          AdvisoryReply::Denied
        })
      }
      AdvisoryOp::Unlock { key } => {
        let released = self
          .release(tenant, db, session, key)
          .await
          .map_err(SysviewError::Catalog)?;
        Ok(AdvisoryReply::Unlocked(released))
      }
      AdvisoryOp::UnlockAll => {
        self
          .release_session(tenant, db, session)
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
    let affected_li: Vec<HeldEntry> = {
      let held_map = self.held_map.borrow();
      held_map
        .iter()
        .filter(|(_, entry)| entry.session == session)
        .map(|(key, entry)| (*key, *entry))
        .collect()
    };
    for ((tenant_id, db_id, lock_id), mut entry) in affected_li {
      if tenant_id != tenant.get() || db_id != db.get() {
        continue;
      }
      match scope {
        ReleaseScope::Session => entry.session_cnt = 0,
        ReleaseScope::Xact => entry.xact_cnt = 0,
        ReleaseScope::All => {
          entry.session_cnt = 0;
          entry.xact_cnt = 0;
        }
      }
      self
        .commit_count(tenant, db, (tenant_id, db_id, lock_id), entry)
        .await?;
    }
    Ok(())
  }

  /// Applies one updated count record, deleting the lease when it becomes empty.
  async fn commit_count(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    scope: HeldKey,
    entry: HeldLock,
  ) -> CatalogResult<()> {
    let (_, _, lock_id) = scope;
    if entry.is_empty() {
      self
        .catalog
        .release_advisory_lock(
          tenant.get(),
          db.get(),
          lock_id,
          self.owner(entry.session),
          TimeoutBudget::empty(),
        )
        .await?;
      self.held_map.borrow_mut().remove(&scope);
      return Ok(());
    }
    let template = AdvisoryLock {
      owner_id: self.owner(entry.session),
      expire_ts_ms: 0,
      lock_id,
    };
    // Renew instead of leaving the shortened lease to expire while the session
    // still holds the key.
    let renewed = self
      .catalog
      .renew_advisory_lock(
        tenant.get(),
        db.get(),
        template,
        ADVISORY_LOCK_TTL_MS,
        TimeoutBudget::empty(),
      )
      .await?;
    if renewed.is_none() {
      self.held_map.borrow_mut().remove(&scope);
      return Err(CatalogError::CorruptValue);
    }
    self.held_map.borrow_mut().insert(scope, entry);
    Ok(())
  }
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

/// Stable 64-bit identity of one advisory key.
#[inline]
fn lock_id_of(key: AdvisoryKey) -> u64 {
  match key {
    AdvisoryKey::Big(value) => value as u64,
    AdvisoryKey::Pair(left, right) => (u64::from(left as u32) << 32) | u64::from(right as u32),
  }
}
