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
use anydb_catalog::{
  AdvisoryKind, AdvisoryLock, AdvisoryLockId, Catalog, Error as CatalogError,
  Result as CatalogResult,
};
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
type HeldKey = (u64, u64, AdvisoryKind, u64);
/// One held lease and its owner session, used by the renewal sweep.
type RenewScope = (u64, u64, AdvisoryKind, u64, u64);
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

/// Arguments of one acquisition attempt.
struct AcquireArgs<'a> {
  /// Requested advisory key.
  key: AdvisoryKey,
  /// Whether the acquisition belongs to the current transaction.
  xact: bool,
  /// Whether to wait for a conflicting owner instead of returning `Denied`.
  blocking: bool,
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
        .filter(|((tenant_id, db_id, ..), entry)| {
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
    for ((tenant, db, kind, lock_id), entry) in pending_li {
      self
        .catalog
        .release_advisory_lock(
          tenant,
          db,
          AdvisoryLockId::new(kind, lock_id),
          self.owner(entry.session),
          budget,
        )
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
  async fn acquire(
    &self,
    scope: LockScope,
    args: AcquireArgs<'_>,
  ) -> CatalogResult<AcquireOutcome> {
    let AcquireArgs {
      key,
      xact,
      blocking,
      budget,
      cancel,
    } = args;
    self.flush_pending_release(TimeoutBudget::empty()).await?;
    let (kind, lock_id) = lock_id_of(key);
    let held_key = (scope.tenant.get(), scope.db.get(), kind, lock_id);
    let template = AdvisoryLock {
      owner_id: self.owner(scope.session),
      expire_ts_ms: 0,
      kind,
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
        return Ok(AcquireOutcome::Granted);
      }
      if cancel.is_some_and(AbortToken::is_aborted) {
        return Ok(AcquireOutcome::Cancelled);
      }
      if !blocking || budget.expired_kind(Instant::now()).is_some() {
        return Ok(AcquireOutcome::Denied);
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
    let (kind, lock_id) = lock_id_of(key);
    let scope = (tenant.get(), db.get(), kind, lock_id);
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
    let scope_li: Vec<RenewScope> = {
      let held_map = self.held_map.borrow();
      held_map
        .iter()
        .map(|((tenant, db, kind, lock_id), entry)| (*tenant, *db, *kind, *lock_id, entry.session))
        .collect()
    };
    for (tenant, db, kind, lock_id, session) in scope_li {
      let template = AdvisoryLock {
        owner_id: self.owner(session),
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
      .any(|((tenant_id, db_id, ..), entry)| {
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
      AdvisoryOp::Unlock { key } => {
        let released = self
          .release(scope.tenant, scope.db, scope.session, key)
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
    let affected_li: Vec<HeldEntry> = {
      let held_map = self.held_map.borrow();
      held_map
        .iter()
        .filter(|(_, entry)| entry.session == session)
        .map(|(key, entry)| (*key, *entry))
        .collect()
    };
    for ((tenant_id, db_id, kind, lock_id), mut entry) in affected_li {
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
        .commit_count(tenant, db, (tenant_id, db_id, kind, lock_id), entry)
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
    let (_, _, kind, lock_id) = scope;
    if entry.is_empty() {
      self
        .catalog
        .release_advisory_lock(
          tenant.get(),
          db.get(),
          AdvisoryLockId::new(kind, lock_id),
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
      kind,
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

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn big_and_pair_key_spaces_do_not_collide() {
    let raw = 0x0000_0001_0000_0002_u64;
    let big = lock_id_of(AdvisoryKey::Big(raw as i64));
    let pair = lock_id_of(AdvisoryKey::Pair(1, 2));
    assert_eq!(big, (AdvisoryKind::Big, raw));
    assert_eq!(pair, (AdvisoryKind::Pair, raw));
    assert_ne!(big, pair);
  }

  #[test]
  fn identical_raw_values_stay_in_their_own_space() {
    assert_ne!(
      lock_id_of(AdvisoryKey::Big(-1)),
      lock_id_of(AdvisoryKey::Pair(-1, -1))
    );
    assert_ne!(
      lock_id_of(AdvisoryKey::Big(0)),
      lock_id_of(AdvisoryKey::Pair(0, 0))
    );
  }
}
