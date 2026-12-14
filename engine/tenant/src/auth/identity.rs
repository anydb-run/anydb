//! Scoped login closures, the loader hook and their byte-accounted cache.
//!
//! A cold login must not enumerate the whole tenant management view. The
//! [`IdentityLoader`] contract resolves one tenant, one engine allocation and
//! one role with its authorization closure; this module caches only those
//! results, estimates their resident bytes and invalidates them together with
//! their tenant.

use core::{future::Future, mem::size_of, pin::Pin};
use std::rc::Rc;

use anydb_base::{AuthCredential, BoundedLru, EngineKind, RoleId, TenantId, TimeoutBudget, Tso};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use super::TenantPlane;
use crate::{
  cache::{CacheObserved, TenantCache, TenantEntry},
  error::Result,
  lookup::TenantLoader,
  model::{AclRecord, EngineAllocation, PlatformRoleBinding, TenantRole, TenantSnapshot},
  tikv::ConnLeaseStore,
};

/// Future of one scoped identity load.
pub(crate) type IdentityFuture<'a> =
  Pin<Box<dyn Future<Output = Result<Option<TenantSnapshot>>> + 'a>>;

/// Loads only the rows one login identity needs.
///
/// A login must not enumerate unrelated roles or ACLs, so the loader resolves
/// the tenant, the named role and that role's authorization closure by point
/// reads and a role-scoped scan.
pub trait IdentityLoader {
  /// Loads the scoped closure of `role_name` inside `tenant_name`.
  fn load_identity<'a>(
    &'a self,
    tenant_name: &'a str,
    engine: EngineKind,
    role_name: &'a str,
    budget: TimeoutBudget,
  ) -> IdentityFuture<'a>;
}

/// Boxes one [`IdentityLoader`] call into a plane hook.
fn identity_hook_of<'a, L: IdentityLoader>(
  loader: &'a L,
  tenant_name: &'a str,
  engine: EngineKind,
  role_name: &'a str,
  budget: TimeoutBudget,
) -> IdentityFuture<'a> {
  loader.load_identity(tenant_name, engine, role_name, budget)
}

/// Function shape of one stored scoped loader.
type IdentityLoadFn<L> =
  for<'a> fn(&'a L, &'a str, EngineKind, &'a str, TimeoutBudget) -> IdentityFuture<'a>;

/// Stored scoped loader of one plane.
pub(super) struct IdentityHook<L> {
  pub(super) load: IdentityLoadFn<L>,
}

/// Builds the scoped loader hook of one plane loader.
pub(super) fn hook<L: IdentityLoader>() -> IdentityHook<L> {
  IdentityHook {
    load: identity_hook_of::<L>,
  }
}

/// Bytes one resident tenant identity may hold before it stops being cached.
const IDENTITY_BYTES_PER_TENANT: usize = 64 * 1024;

/// Identity of one cached login closure.
pub(crate) type IdentityKey = (TenantId, EngineKind, RoleId);

/// Bytes of one verifier payload, not counting the enum discriminant.
#[inline]
fn credential_bytes(credential: &AuthCredential) -> usize {
  credential.scram_bytes().map_or(0, <[u8]>::len)
}

/// Estimated resident bytes of one snapshot and the indices built from it.
///
/// The estimate counts the fixed row width, every owned string and verifier
/// payload, and one index slot per role and ACL row. It is intentionally
/// conservative: a byte budget derived from it never understates a tenant.
pub(crate) fn snapshot_bytes(snapshot: &TenantSnapshot) -> usize {
  let mut total = size_of::<TenantSnapshot>() + snapshot.meta.name.as_str().len();
  total += snapshot.allocation_li.len() * size_of::<EngineAllocation>();
  for role in &snapshot.role_li {
    total += size_of::<TenantRole>()
      + role.name.as_str().len()
      + credential_bytes(&role.credential)
      + size_of::<(LocalHipStr<'static>, usize)>();
  }
  for acl in &snapshot.acl_li {
    total += size_of::<AclRecord>()
      + acl.pattern.as_str().len()
      + credential_bytes(&acl.credential)
      + size_of::<usize>();
  }
  total += snapshot.binding_li.len() * size_of::<PlatformRoleBinding>();
  total
}

/// Scoped login cache keyed by tenant, engine and role.
pub(crate) struct IdentityCache {
  lru: BoundedLru<IdentityKey, Rc<TenantEntry>>,
  /// Hash of `(tenant name, engine, role name)` to the full key.
  name_index: HashMap<(u64, EngineKind, u64), IdentityKey>,
  /// Reverse bucket of resident tenant names, keyed by tenant-name hash.
  tenant_hash_bucket: HashMap<u64, Vec<IdentityKey>>,
  /// Newest identity of each tenant, used for tenant-wide metadata probes.
  tenant_index: HashMap<TenantId, IdentityKey>,
  /// Newest identity of each engine, used for allocation probes.
  engine_index: HashMap<(TenantId, EngineKind), IdentityKey>,
  bytes: usize,
  budget: usize,
}

impl IdentityCache {
  pub(crate) fn new(cap: usize) -> Self {
    let budget = cap.saturating_mul(IDENTITY_BYTES_PER_TENANT);
    Self {
      lru: BoundedLru::with_capacity_clamped(cap.max(1)),
      name_index: HashMap::new(),
      tenant_hash_bucket: HashMap::new(),
      tenant_index: HashMap::new(),
      engine_index: HashMap::new(),
      bytes: 0,
      budget,
    }
  }

  pub(crate) fn cnt(&self) -> usize {
    self.lru.len()
  }

  /// Number of entries held by the tenant-name reverse bucket.
  pub(crate) fn bucket_cnt(&self) -> usize {
    self.tenant_hash_bucket.values().map(Vec::len).sum()
  }

  pub(crate) fn bytes(&self) -> usize {
    self.bytes
  }

  pub(crate) fn budget(&self) -> usize {
    self.budget
  }

  pub(crate) fn entry(
    &self,
    tenant_name: &str,
    engine: EngineKind,
    role_name: &str,
  ) -> Option<Rc<TenantEntry>> {
    let name_key = (
      ihash::hash64(tenant_name.as_bytes()),
      engine,
      ihash::hash64(role_name.as_bytes()),
    );
    let key = *self.name_index.get(&name_key)?;
    let entry = self.lru.get(&key)?;
    let role = entry.snapshot().role_li.first()?;
    if entry.name() != tenant_name || role.name.as_str() != role_name {
      return None;
    }
    Some(entry)
  }

  pub(crate) fn by_id(
    &self,
    tenant_id: TenantId,
    engine: EngineKind,
    role_id: RoleId,
  ) -> Option<Rc<TenantEntry>> {
    self.lru.get(&(tenant_id, engine, role_id))
  }

  pub(crate) fn tenant(&self, tenant_id: TenantId) -> Option<Rc<TenantEntry>> {
    let key = *self.tenant_index.get(&tenant_id)?;
    self.lru.get(&key)
  }

  pub(crate) fn engine(&self, tenant_id: TenantId, engine: EngineKind) -> Option<Rc<TenantEntry>> {
    let key = *self.engine_index.get(&(tenant_id, engine))?;
    self.lru.get(&key)
  }

  pub(crate) fn peek(&self, key: &IdentityKey) -> Option<Rc<TenantEntry>> {
    self.lru.peek(key)
  }

  /// Installs one scoped closure, evicting until the byte budget holds.
  pub(crate) fn install(&mut self, snapshot: TenantSnapshot) -> Rc<TenantEntry> {
    let tenant_id = snapshot.meta.tenant_id;
    let entry = Rc::new(TenantEntry::new(snapshot));
    let Some(role) = entry.snapshot().role_li.first() else {
      return entry;
    };
    let key = (tenant_id, role.engine, role.role_id);
    let name_key = (
      ihash::hash64(entry.name().as_bytes()),
      role.engine,
      ihash::hash64(role.name.as_str().as_bytes()),
    );
    let bytes = entry.resident_bytes();
    self.forget(key);
    if bytes > self.budget {
      return entry;
    }
    while self.bytes.saturating_add(bytes) > self.budget {
      let Some((evicted_key, evicted)) = self.lru.pop_tail() else {
        break;
      };
      self.unlink(evicted_key, &evicted);
    }
    if let Some((evicted_key, evicted)) = self.lru.insert(key, Rc::clone(&entry)) {
      self.unlink(evicted_key, &evicted);
    }
    self.bytes = self.bytes.saturating_add(bytes);
    self.name_index.insert(name_key, key);
    self
      .tenant_hash_bucket
      .entry(ihash::hash64(entry.name().as_bytes()))
      .or_default()
      .push(key);
    self.tenant_index.insert(tenant_id, key);
    self.engine_index.insert((tenant_id, role.engine), key);
    entry
  }

  pub(crate) fn forget_tenant(&mut self, tenant_id: TenantId) {
    let removed = self.lru.remove_where(|key, _| key.0 == tenant_id);
    for (key, entry) in removed {
      self.unlink(key, &entry);
    }
  }

  /// Drops every scoped closure of one tenant-name hash and returns the number
  /// of bucket candidates examined. Colliding names all share the bucket.
  pub(crate) fn forget_name_hash(&mut self, name_hash: u64) -> usize {
    let key_li = self
      .tenant_hash_bucket
      .remove(&name_hash)
      .unwrap_or_default();
    let examined = key_li.len();
    for key in key_li {
      let Some(entry) = self.lru.peek(&key) else {
        continue;
      };
      if ihash::hash64(entry.name().as_bytes()) == name_hash {
        self.forget(key);
      }
    }
    examined
  }

  pub(crate) fn clear(&mut self) {
    self.lru.clear();
    self.name_index.clear();
    self.tenant_hash_bucket.clear();
    self.tenant_index.clear();
    self.engine_index.clear();
    self.bytes = 0;
  }

  pub(crate) fn reclaim(&mut self) {
    for (key, entry) in self.lru.reclaim() {
      self.unlink(key, &entry);
    }
  }

  /// Drops one key from the LRU and its indices.
  fn forget(&mut self, key: IdentityKey) {
    if let Some(entry) = self.lru.remove(&key) {
      self.unlink(key, &entry);
    }
  }

  /// Drops the secondary index entries that point at `key`.
  fn unlink(&mut self, key: IdentityKey, entry: &TenantEntry) {
    self.bytes = self.bytes.saturating_sub(entry.resident_bytes());
    if let Some(role) = entry.snapshot().role_li.first() {
      let name_key = (
        ihash::hash64(entry.name().as_bytes()),
        role.engine,
        ihash::hash64(role.name.as_str().as_bytes()),
      );
      if self.name_index.get(&name_key) == Some(&key) {
        self.name_index.remove(&name_key);
      }
    }
    let tenant_hash = ihash::hash64(entry.name().as_bytes());
    let empty = if let Some(bucket) = self.tenant_hash_bucket.get_mut(&tenant_hash) {
      bucket.retain(|candidate| *candidate != key);
      bucket.is_empty()
    } else {
      false
    };
    if empty {
      self.tenant_hash_bucket.remove(&tenant_hash);
    }
    if self.tenant_index.get(&key.0) == Some(&key) {
      self.tenant_index.remove(&key.0);
    }
    if self.engine_index.get(&(key.0, key.1)) == Some(&key) {
      self.engine_index.remove(&(key.0, key.1));
    }
  }
}

impl TenantCache {
  /// Number of resident scoped login closures.
  #[inline]
  pub fn identity_cnt(&self) -> usize {
    self.identity.borrow().cnt()
  }

  /// Estimated resident bytes of the scoped login closures.
  #[inline]
  pub fn identity_bytes(&self) -> usize {
    self.identity.borrow().bytes()
  }

  /// Byte budget of the scoped login closures.
  #[inline]
  pub fn identity_budget(&self) -> usize {
    self.identity.borrow().budget()
  }

  /// Resident login closure of one tenant, engine and role name.
  pub fn identity_entry(
    &self,
    tenant_name: &str,
    engine: EngineKind,
    role_name: &str,
  ) -> Option<Rc<TenantEntry>> {
    self.identity.borrow().entry(tenant_name, engine, role_name)
  }

  /// Resident login closure of one tenant, engine and role id.
  pub fn identity_by_id(
    &self,
    tenant_id: TenantId,
    engine: EngineKind,
    role_id: RoleId,
  ) -> Option<Rc<TenantEntry>> {
    self.identity.borrow().by_id(tenant_id, engine, role_id)
  }

  /// Any resident login closure of one tenant, for tenant-wide metadata.
  pub fn identity_tenant(&self, tenant_id: TenantId) -> Option<Rc<TenantEntry>> {
    self.identity.borrow().tenant(tenant_id)
  }

  /// Any resident login closure of one tenant and engine, for allocations.
  pub fn identity_engine(
    &self,
    tenant_id: TenantId,
    engine: EngineKind,
  ) -> Option<Rc<TenantEntry>> {
    self.identity.borrow().engine(tenant_id, engine)
  }

  /// Installs one scoped login closure, or serves it without caching when its
  /// estimate exceeds the whole byte budget.
  pub fn install_identity(&self, snapshot: TenantSnapshot) -> Rc<TenantEntry> {
    self.identity.borrow_mut().install(snapshot)
  }

  /// Installs one scoped closure only when `observed` is still current.
  ///
  /// The version rules match the full snapshot install: the clear generation,
  /// the observed name epoch and every watermark must still accept the commit
  /// timestamp, and neither the full entry nor an older scoped entry may carry
  /// a newer version.
  pub fn install_identity_if_fresh(
    &self,
    snapshot: TenantSnapshot,
    observed: CacheObserved,
  ) -> Option<Rc<TenantEntry>> {
    let tenant_id = snapshot.meta.tenant_id;
    let name_hash = ihash::hash64(snapshot.meta.name.as_bytes());
    let key = snapshot
      .role_li
      .first()
      .map(|role| (tenant_id, role.engine, role.role_id));
    {
      let meta = self.meta.borrow();
      if meta.clear_gen != observed.clear_gen {
        return None;
      }
      if let Some((observed_id, epoch)) = observed.tenant
        && (observed_id != tenant_id
          || meta.tenant_epoch.get(&tenant_id).copied().unwrap_or(0) != epoch)
      {
        return None;
      }
      if let Some((observed_hash, epoch)) = observed.name_hash
        && (observed_hash != name_hash
          || meta.name_epoch.get(&name_hash).copied().unwrap_or(0) != epoch)
      {
        return None;
      }
      let tenant_water = meta
        .min_commit_ts
        .get(&tenant_id)
        .copied()
        .unwrap_or(Tso::ZERO);
      let name_water = meta
        .min_name_commit_ts
        .get(&name_hash)
        .copied()
        .unwrap_or(Tso::ZERO);
      if snapshot.commit_ts < tenant_water
        || snapshot.commit_ts < name_water
        || snapshot.commit_ts < meta.global_commit_ts
      {
        return None;
      }
      if self
        .lru
        .peek(&tenant_id)
        .is_some_and(|entry| entry.snapshot().commit_ts > snapshot.commit_ts)
      {
        return None;
      }
      if let Some(key) = key
        && self
          .identity
          .borrow()
          .peek(&key)
          .is_some_and(|entry| entry.snapshot().commit_ts > snapshot.commit_ts)
      {
        return None;
      }
    }
    Some(self.install_identity(snapshot))
  }
}

impl<L: TenantLoader, S: ConnLeaseStore> TenantPlane<L, S> {
  /// Number of resident scoped login closures.
  #[inline]
  pub fn cached_identity_cnt(&self) -> usize {
    self.cache.identity_cnt()
  }

  /// Estimated resident bytes of the scoped login closures.
  #[inline]
  pub fn cached_identity_bytes(&self) -> usize {
    self.cache.identity_bytes()
  }

  /// Byte budget of the scoped login closures.
  #[inline]
  pub fn identity_budget(&self) -> usize {
    self.cache.identity_budget()
  }

  /// Name entries examined by every name-hash invalidation so far.
  #[inline]
  pub fn name_probe_cnt(&self) -> u64 {
    self.cache.name_probe_cnt()
  }

  /// Entries held by the name reverse buckets of both caches.
  #[inline]
  pub fn name_bucket_entry_cnt(&self) -> usize {
    self.cache.name_bucket_entry_cnt()
  }
}
