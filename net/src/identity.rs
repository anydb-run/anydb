//! Per-core interning table for authenticated session identities.
//!
//! Every session of one core that resolves to the same tenant, database, role
//! and policy ceilings shares one `Rc<SessionIdentity>` instead of allocating
//! its own copy. The table stays on the owning core: interning never crosses a
//! thread, so the shared values need no atomics or locks. A 1 Hz executor
//! reclaim hook drops entries whose last session already released its handle.

use core::{
  cell::RefCell,
  hash::{Hash, Hasher},
};
use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_engine_spi::SessionIdentity;
use hio::{ReclaimId, r#trait::ReclaimHook, try_register_reclaim, unregister_reclaim};
use ihash::{HashMap, IHasher};

/// Entries and digest buckets shared by the table and its reclaim hook.
#[derive(Default)]
struct IdentityInner {
  /// Identities bucketed by their digest, with equality checked on collisions.
  bucket_li: HashMap<u128, Vec<Rc<SessionIdentity>>>,
  /// Number of interned identities across every bucket.
  live: usize,
}

impl IdentityInner {
  /// Interns `identity`, returning the shared handle for an equal entry.
  fn intern(&mut self, identity: SessionIdentity) -> Rc<SessionIdentity> {
    let key = identity_hash(&identity);
    if let Some(existing) = self.find(key, &identity) {
      return Rc::clone(existing);
    }
    let shared = Rc::new(identity);
    self
      .bucket_li
      .entry(key)
      .or_default()
      .push(Rc::clone(&shared));
    self.live += 1;
    shared
  }

  /// Interns a borrowed identity, cloning it only on a table miss.
  fn intern_ref(&mut self, identity: &SessionIdentity) -> Rc<SessionIdentity> {
    let key = identity_hash(identity);
    if let Some(existing) = self.find(key, identity) {
      return Rc::clone(existing);
    }
    let shared = Rc::new(identity.clone());
    self
      .bucket_li
      .entry(key)
      .or_default()
      .push(Rc::clone(&shared));
    self.live += 1;
    shared
  }

  /// Drops entries no session references any more and returns the freed count.
  fn reclaim(&mut self) -> usize {
    let mut freed = 0;
    self.bucket_li.retain(|_, entry_li| {
      let before = entry_li.len();
      entry_li.retain(|entry| Rc::strong_count(entry) > 1);
      freed += before - entry_li.len();
      !entry_li.is_empty()
    });
    self.live -= freed;
    freed
  }

  /// Finds an equal identity inside one digest bucket.
  fn find(&self, key: u128, identity: &SessionIdentity) -> Option<&Rc<SessionIdentity>> {
    self
      .bucket_li
      .get(&key)?
      .iter()
      .find(|entry| entry.as_ref() == identity)
  }
}

/// Reclaim hook that drops identities no session references any more.
struct IdentityReclaim {
  /// Shared table state observed between executor polls.
  inner: Rc<RefCell<IdentityInner>>,
}

impl ReclaimHook for IdentityReclaim {
  fn on_reclaim(&self, _now_ns: u64) {
    RefCell::borrow_mut(&self.inner).reclaim();
  }

  /// A live entry may still be unreferenced by the next tick, so the table
  /// keeps the hook armed while it holds anything; an empty table lets the
  /// executor park without a 1 Hz wake.
  fn has_reclaim(&self) -> bool {
    RefCell::borrow(&self.inner).live != 0
  }
}

/// Per-core table that deduplicates equal authenticated identities.
pub struct SessionIdentityTable {
  /// Buckets and counters shared with the reclaim hook.
  inner: Rc<RefCell<IdentityInner>>,
  /// Registered reclaim hook handle, absent outside an executor context.
  reclaim_id: Option<ReclaimId>,
}

impl Default for SessionIdentityTable {
  fn default() -> Self {
    Self::new()
  }
}

impl SessionIdentityTable {
  /// Creates an empty table and registers its 1 Hz reclaim hook.
  ///
  /// A core without a running executor has no reclaim registry; the table
  /// still works and [`Self::reclaim`] remains available to the owner.
  #[must_use]
  pub fn new() -> Self {
    let inner = Rc::new(RefCell::new(IdentityInner::default()));
    let reclaim_id = try_register_reclaim(Rc::new(IdentityReclaim {
      inner: Rc::clone(&inner),
    }))
    .ok();
    Self { inner, reclaim_id }
  }

  /// Interns `identity`, returning the shared handle for an equal entry.
  pub fn intern(&self, identity: SessionIdentity) -> Rc<SessionIdentity> {
    RefCell::borrow_mut(&self.inner).intern(identity)
  }

  /// Interns a borrowed identity, cloning it only on a table miss.
  pub fn intern_ref(&self, identity: &SessionIdentity) -> Rc<SessionIdentity> {
    RefCell::borrow_mut(&self.inner).intern_ref(identity)
  }

  /// Number of live interned identities.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    RefCell::borrow(&self.inner).live
  }

  /// Whether no identity is interned.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Whether the 1 Hz reclaim hook is registered on this core.
  #[inline]
  #[must_use]
  pub fn is_reclaim_armed(&self) -> bool {
    self.reclaim_id.is_some()
  }

  /// Drops entries no session references any more and returns the freed count.
  ///
  /// The executor calls this on its 1 Hz reclaim pass; a caller may also run it
  /// directly, for example right after a burst of short-lived logins.
  pub fn reclaim(&self) -> usize {
    RefCell::borrow_mut(&self.inner).reclaim()
  }
}

impl Drop for SessionIdentityTable {
  fn drop(&mut self) {
    if let Some(id) = self.reclaim_id.take() {
      // The hook holds only the shared state, so unregistering ends it cleanly
      // when the owning core drops the table.
      let _ = unregister_reclaim(id);
    }
  }
}

/// Stable digest over every field that defines one session identity.
///
/// `TimeoutCeiling` deliberately carries no `Hash` implementation, so its six
/// words are written explicitly instead of deriving the whole struct.
fn identity_hash(identity: &SessionIdentity) -> u128 {
  let mut hasher = IHasher::new();
  identity.engine.hash(&mut hasher);
  identity.tenant_id.hash(&mut hasher);
  identity.tenant_name.as_str().hash(&mut hasher);
  identity.db_id.hash(&mut hasher);
  identity.db_name.as_str().hash(&mut hasher);
  identity.role_id.hash(&mut hasher);
  identity.user_id.hash(&mut hasher);
  identity.role_name.as_str().hash(&mut hasher);
  identity.scope.hash(&mut hasher);
  hasher.write_u8(u8::from(identity.is_superuser));
  hasher.write_u8(u8::from(identity.can_replicate));
  hasher.write_u8(u8::from(identity.require_tls));
  hash_ceiling(&mut hasher, &identity.tenant_ceiling);
  hash_ceiling(&mut hasher, &identity.db_ceiling);
  hash_ceiling(&mut hasher, &identity.role_ceiling);
  hasher.finish_u128()
}

/// Writes every word of one timeout ceiling.
fn hash_ceiling(hasher: &mut IHasher, ceiling: &TimeoutCeiling) {
  hasher.write_u64(ceiling.statement_ms);
  hasher.write_u64(ceiling.transaction_ms);
  hasher.write_u64(ceiling.idle_in_txn_ms);
  hasher.write_u64(ceiling.lock_ms);
  hasher.write_u64(ceiling.idle_session_ms);
  hasher.write_u64(ceiling.lock_ttl_cap_ms);
}
