//! PostgreSQL advisory lock coordination.
//!
//! Advisory locks are keyed by `(tenant, database, key)` so unrelated tenants
//! and databases never share a lock namespace. Sessions are identified by a
//! host-provided globally unique id instead of a per-core backend pid.
//!
//! The production host persists session locks as lease rows in
//! `SYS_ADVISORY_LOCK` and transaction locks as TiKV pessimistic locks inside
//! the active transaction, which gives cluster-wide exclusivity and automatic
//! release on commit/abort. This type is the synchronous per-core facade the
//! executor's builtin SPI can call; the host backs it with that lease store.

use std::rc::Rc;

use anydb_base::{DatabaseId, TenantId};
use hio::sync::Notify;
use ihash::{HashMap, HashSet};

use crate::error::{Error, Result};

/// PostgreSQL advisory lock key, either one `bigint` or two `int4` halves.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AdvisoryKey {
  /// Single 64-bit key.
  Big(i64),
  /// Pair of 32-bit keys.
  Pair(i32, i32),
}

/// `(tenant, database)` namespace of one advisory lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AdvisoryScope {
  /// Tenant owning the lock.
  pub tenant_id: TenantId,
  /// Database owning the lock.
  pub db_id: DatabaseId,
}

impl AdvisoryScope {
  /// Builds one lock namespace.
  pub const fn new(tenant_id: TenantId, db_id: DatabaseId) -> Self {
    Self { tenant_id, db_id }
  }
}

/// One fully-qualified advisory lock key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct LockKey {
  scope: AdvisoryScope,
  key: AdvisoryKey,
}

/// One session holding a key, with its acquisition count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AdvisoryHolder {
  session: u64,
  xact: bool,
  count: u32,
}

/// Advisory lock table exposed to the executor's builtin evaluator.
#[derive(Debug, Default)]
pub struct AdvisoryLockState {
  holder_map: HashMap<LockKey, Vec<AdvisoryHolder>>,
  waiter_map: HashMap<LockKey, Rc<Notify>>,
  /// Locks held by each session, so transaction end is O(locks held), not O(keys).
  session_map: HashMap<u64, HashSet<LockKey>>,
}

impl AdvisoryLockState {
  /// Creates an empty lock table.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Returns or allocates the per-key waiter notifier.
  pub fn notify_for(&mut self, scope: AdvisoryScope, key: AdvisoryKey) -> Rc<Notify> {
    Rc::clone(
      self
        .waiter_map
        .entry(LockKey { scope, key })
        .or_insert_with(|| Rc::new(Notify::new())),
    )
  }

  /// Wakes every waiter queued for `key` and removes the stale entry.
  fn wake_key(&mut self, key: LockKey) {
    if let Some(notify) = self.waiter_map.remove(&key) {
      notify.notify_waiter_li();
    }
  }

  /// Acquires `key` for `session`.
  ///
  /// A free key is granted immediately. A key held by another session yields
  /// `Ok(false)` for the `try` variants and [`Error::LockNotAvailable`] for
  /// blocking variants so the async executor can yield on [`Self::notify_for`].
  pub fn acquire(
    &mut self,
    scope: AdvisoryScope,
    session: u64,
    key: AdvisoryKey,
    xact: bool,
    blocking: bool,
  ) -> Result<bool> {
    let lock_key = LockKey { scope, key };
    let holder_li = self.holder_map.entry(lock_key).or_default();
    if let Some(holder) = holder_li
      .iter_mut()
      .find(|holder| holder.session == session && holder.xact == xact)
    {
      holder.count = holder.count.saturating_add(1);
      return Ok(true);
    }
    if let Some(holder) = holder_li.iter().find(|holder| holder.session != session) {
      return if blocking {
        Err(Error::LockNotAvailable(format!(
          "advisory lock held by session {}",
          holder.session
        )))
      } else {
        Ok(false)
      };
    }
    holder_li.push(AdvisoryHolder {
      session,
      xact,
      count: 1,
    });
    self
      .session_map
      .entry(session)
      .or_default()
      .insert(lock_key);
    Ok(true)
  }

  /// Releases one session-level acquisition of `key` held by `session`.
  ///
  /// Transaction-level acquisitions are not affected and are released only at
  /// transaction end.
  pub fn release(&mut self, scope: AdvisoryScope, session: u64, key: AdvisoryKey) -> bool {
    let lock_key = LockKey { scope, key };
    let Some(holder_li) = self.holder_map.get_mut(&lock_key) else {
      return false;
    };
    let Some(index) = holder_li
      .iter()
      .position(|holder| holder.session == session && !holder.xact)
    else {
      return false;
    };
    if let Some(holder) = holder_li.get_mut(index) {
      holder.count = holder.count.saturating_sub(1);
      if holder.count == 0 {
        holder_li.remove(index);
      }
    }
    if holder_li.is_empty() {
      self.holder_map.remove(&lock_key);
      self.wake_key(lock_key);
    }
    if self
      .holder_map
      .get(&lock_key)
      .is_none_or(|holder_li| !holder_li.iter().any(|holder| holder.session == session))
      && let Some(key_li) = self.session_map.get_mut(&session)
    {
      key_li.remove(&lock_key);
      if key_li.is_empty() {
        self.session_map.remove(&session);
      }
    }
    true
  }

  /// Releases only the session-level locks of `session` in one database.
  pub fn release_session(&mut self, scope: AdvisoryScope, session: u64) {
    self.release_matching(Some(scope), session, true, false);
  }

  /// Releases every session-level and transaction-level lock of `session`.
  ///
  /// Called when a backend disconnects.
  pub fn release_all(&mut self, session: u64) {
    self.release_matching(None, session, true, true);
  }

  /// Releases only the transaction-scoped locks of `session`.
  pub fn release_xact(&mut self, session: u64) {
    self.release_matching(None, session, false, true);
  }

  fn release_matching(
    &mut self,
    scope: Option<AdvisoryScope>,
    session: u64,
    drop_session: bool,
    drop_xact: bool,
  ) {
    let Some(key_li) = self.session_map.get(&session) else {
      return;
    };
    let mut drop_key_li = Vec::new();
    for &lock_key in key_li.iter() {
      if scope.is_some_and(|wanted| wanted != lock_key.scope) {
        continue;
      }
      let Some(holder_li) = self.holder_map.get_mut(&lock_key) else {
        continue;
      };
      let before = holder_li.len();
      holder_li.retain(|holder| {
        !(holder.session == session && if holder.xact { drop_xact } else { drop_session })
      });
      if holder_li.len() != before && holder_li.is_empty() {
        self.holder_map.remove(&lock_key);
        drop_key_li.push(lock_key);
      }
    }
    if let Some(current) = self.session_map.get_mut(&session) {
      for lock_key in &drop_key_li {
        current.remove(lock_key);
      }
      if current.is_empty() {
        self.session_map.remove(&session);
      }
    }
    for lock_key in drop_key_li {
      self.wake_key(lock_key);
    }
  }

  /// Whether `session` currently holds `key`.
  pub fn held_by(&self, scope: AdvisoryScope, session: u64, key: AdvisoryKey) -> bool {
    self
      .holder_map
      .get(&LockKey { scope, key })
      .is_some_and(|holder_li| holder_li.iter().any(|holder| holder.session == session))
  }

  /// Whether `session` holds at least one advisory lock.
  pub fn session_holds(&self, session: u64) -> bool {
    self.session_map.contains_key(&session)
  }

  /// Total number of live holders across every key.
  pub fn holder_cnt(&self) -> usize {
    self
      .holder_map
      .values()
      .map(|holder_li| holder_li.len())
      .sum()
  }
}
