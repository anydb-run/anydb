//! Per-core interning table for authenticated session identities.
//!
//! Every session of one core that resolves to the same tenant, database, role
//! and policy ceilings shares one `Rc<SessionIdentity>` instead of allocating
//! its own copy. The table stays on the owning core: interning never crosses a
//! thread, so the shared values need no atomics or locks.

use core::hash::{Hash, Hasher};
use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_engine_spi::SessionIdentity;
use ihash::{HashMap, IHasher};

/// Per-core table that deduplicates equal authenticated identities.
#[derive(Default)]
pub struct SessionIdentityTable {
  /// Identities bucketed by their digest, with equality checked on collisions.
  bucket_li: HashMap<u128, Vec<Rc<SessionIdentity>>>,
  /// Number of interned identities across every bucket.
  live: usize,
}

impl SessionIdentityTable {
  /// Creates an empty table.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Interns `identity`, returning the shared handle for an equal entry.
  pub fn intern(&mut self, identity: SessionIdentity) -> Rc<SessionIdentity> {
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
  pub fn intern_ref(&mut self, identity: &SessionIdentity) -> Rc<SessionIdentity> {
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

  /// Number of live interned identities.
  #[inline]
  #[must_use]
  pub const fn len(&self) -> usize {
    self.live
  }

  /// Whether no identity is interned.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.live == 0
  }

  /// Drops entries no session references any more and returns the freed count.
  ///
  /// A caller runs this on the same 1 Hz reclaim pass that releases idle slab
  /// pages, so a churn of short-lived logins does not pin their identities.
  pub fn reclaim(&mut self) -> usize {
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
