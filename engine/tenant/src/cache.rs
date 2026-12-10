//! Per-core `<prefix>_sys` tenant snapshot cache.
//!
//! One unified state owns the snapshot LRU, its routing-name index, the bounded
//! negative cache and the invalidation watermarks. A snapshot carries the
//! `<prefix>_sys` commit timestamp that produced it. A cache install below the
//! latest invalidation watermark is rejected, so a slow reload that started
//! before a password rotation can never write the old row back after the CDC
//! message already evicted it.
//!
//! Local observation epochs and remote commit timestamps stay separate: an
//! unrelated tenant invalidation must never reject a login for another tenant,
//! while a racing invalidation of the same tenant must always reject it.

use core::{array::from_fn, fmt};
use std::{cell::RefCell, rc::Rc, time::Instant};

use anydb_base::{BoundedLru, EngineKind, RoleId, TenantId, Tso};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use crate::{
  error::{Error, Result},
  model::{AclRecord, EngineAllocation, PlatformRoleBinding, TenantRole, TenantSnapshot},
};

/// Default lifetime of one unknown-tenant negative cache entry.
pub const DEFAULT_NEG_CACHE_TTL_MS: u64 = 5_000;

/// Smallest negative-cache capacity.
const NEG_CACHE_MIN_CAP: usize = 16;
/// Largest negative-cache capacity.
const NEG_CACHE_MAX_CAP: usize = 4_096;
/// Smallest watermark map that triggers a prune.
const WATERMARK_TRACK_MIN: usize = 1_024;

/// Entity invalidated by one committed `<prefix>_sys` change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TenantInvalidationTarget {
  /// One tenant metadata, allocation, role, ACL or binding row changed.
  Tenant(TenantId),
  /// One routing-name index row changed.
  NameHash(u64),
  /// The whole tenant control plane must be dropped.
  All,
}

/// Cross-core tenant invalidation payload.
///
/// Every field is a plain integer, so one message crosses `hio` mesh channels
/// as a `Copy` POD without any allocator or atomic involvement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TenantInvalidation {
  /// Entity whose `<prefix>_sys` rows changed.
  pub target: TenantInvalidationTarget,
  /// Commit timestamp of the transaction that wrote the change.
  pub commit_ts: Tso,
}

impl TenantInvalidation {
  /// Invalidates one tenant.
  #[inline]
  pub const fn tenant(tenant_id: TenantId, commit_ts: Tso) -> Self {
    Self {
      target: TenantInvalidationTarget::Tenant(tenant_id),
      commit_ts,
    }
  }

  /// Invalidates one routing name through its stable hash.
  #[inline]
  pub fn name(name: &str, commit_ts: Tso) -> Self {
    Self::name_hash(ihash::hash64(name.as_bytes()), commit_ts)
  }

  /// Invalidates one routing name from an already computed stable hash.
  #[inline]
  pub const fn name_hash(name_hash: u64, commit_ts: Tso) -> Self {
    Self {
      target: TenantInvalidationTarget::NameHash(name_hash),
      commit_ts,
    }
  }

  /// Invalidates the whole tenant control plane.
  #[inline]
  pub const fn all(commit_ts: Tso) -> Self {
    Self {
      target: TenantInvalidationTarget::All,
      commit_ts,
    }
  }
}

/// Local observation captured before one asynchronous `<prefix>_sys` load.
///
/// It records only this tenant or this routing name, never a global cache
/// generation, so an unrelated invalidation cannot kill the load.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheObserved {
  /// Full-clear generation observed before the load.
  pub clear_gen: u64,
  /// Tenant id and local epoch observed before the load.
  pub tenant: Option<(TenantId, u64)>,
  /// Routing-name hash and local epoch observed before the load.
  pub name_hash: Option<(u64, u64)>,
}

/// One resident snapshot and the O(1) indices every hot path probes.
pub struct TenantEntry {
  snapshot: TenantSnapshot,
  /// Role-name table per engine, materialized only for engines with roles.
  role_name_slot: [Option<HashMap<LocalHipStr<'static>, usize>>; EngineKind::ALL.len()],
  role_id_slot: HashMap<(EngineKind, RoleId), usize>,
  binding_slot: HashMap<(EngineKind, RoleId), usize>,
  acl_slot: HashMap<(EngineKind, RoleId), Vec<usize>>,
  allocation_slot: [Option<usize>; EngineKind::ALL.len()],
}

impl TenantEntry {
  fn new(snapshot: TenantSnapshot) -> Self {
    // Four index families over four engines: a tenant with roles on a single
    // engine never materializes the other three role-name tables.
    let mut role_name_slot: [Option<HashMap<LocalHipStr<'static>, usize>>; EngineKind::ALL.len()] =
      from_fn(|_| None);
    let mut role_id_slot = HashMap::new();
    let mut binding_slot = HashMap::new();
    let mut acl_slot: HashMap<(EngineKind, RoleId), Vec<usize>> = HashMap::new();
    let mut allocation_slot = [None; EngineKind::ALL.len()];
    for (idx, role) in snapshot.role_li.iter().enumerate() {
      role_name_slot[role.engine as usize]
        .get_or_insert_with(HashMap::new)
        .insert(role.name.clone(), idx);
      role_id_slot.insert((role.engine, role.role_id), idx);
    }
    for (idx, record) in snapshot.acl_li.iter().enumerate() {
      acl_slot
        .entry((record.engine, record.role_id))
        .or_default()
        .push(idx);
    }
    for (idx, allocation) in snapshot.allocation_li.iter().enumerate() {
      allocation_slot[allocation.engine as usize] = Some(idx);
    }
    for (idx, binding) in snapshot.binding_li.iter().enumerate() {
      if binding.enabled {
        binding_slot.insert((binding.engine, binding.role_id), idx);
      }
    }
    Self {
      snapshot,
      role_name_slot,
      role_id_slot,
      binding_slot,
      acl_slot,
      allocation_slot,
    }
  }

  /// Full snapshot owned by this entry.
  #[inline]
  pub fn snapshot(&self) -> &TenantSnapshot {
    &self.snapshot
  }

  /// Tenant routing name.
  #[inline]
  pub fn name(&self) -> &str {
    self.snapshot.meta.name.as_str()
  }

  /// Finds one role by engine and name in O(1) without allocating the key.
  #[inline]
  pub fn role(&self, engine: EngineKind, name: &str) -> Option<&TenantRole> {
    let idx = *self.role_name_slot[engine as usize].as_ref()?.get(name)?;
    self.snapshot.role_li.get(idx)
  }

  /// Finds one role by engine and identifier in O(1).
  #[inline]
  pub fn role_by_id(&self, engine: EngineKind, role_id: RoleId) -> Option<&TenantRole> {
    let idx = *self.role_id_slot.get(&(engine, role_id))?;
    self.snapshot.role_li.get(idx)
  }

  /// Finds one active platform binding by engine and role in O(1).
  #[inline]
  pub fn binding(&self, engine: EngineKind, role_id: RoleId) -> Option<&PlatformRoleBinding> {
    let idx = *self.binding_slot.get(&(engine, role_id))?;
    self.snapshot.binding_li.get(idx)
  }

  /// Finds one engine allocation in O(1) without cloning it.
  #[inline]
  pub fn allocation(&self, engine: EngineKind) -> Option<&EngineAllocation> {
    let idx = self.allocation_slot[engine as usize]?;
    self.snapshot.allocation_li.get(idx)
  }

  /// Iterates the cached ACL records of one engine-local role.
  #[inline]
  pub fn acl_li(
    &self,
    engine: EngineKind,
    role_id: RoleId,
  ) -> impl Iterator<Item = &AclRecord> + '_ {
    self
      .acl_slot
      .get(&(engine, role_id))
      .into_iter()
      .flat_map(move |idx_li| {
        idx_li
          .iter()
          .filter_map(move |idx| self.snapshot.acl_li.get(*idx))
      })
  }
}

impl fmt::Debug for TenantEntry {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("TenantEntry")
      .field("snapshot", &self.snapshot)
      .field("allocation_cnt", &self.snapshot.allocation_li.len())
      .finish_non_exhaustive()
  }
}

/// Secondary state kept beside the snapshot LRU.
struct CacheMeta {
  cap: usize,
  name_index: HashMap<LocalHipStr<'static>, TenantId>,
  neg: BoundedLru<LocalHipStr<'static>, Instant>,
  clear_gen: u64,
  epoch_tick: u64,
  tenant_epoch: HashMap<TenantId, u64>,
  name_epoch: HashMap<u64, u64>,
  min_commit_ts: HashMap<TenantId, Tso>,
  min_name_commit_ts: HashMap<u64, Tso>,
  global_commit_ts: Tso,
}

impl CacheMeta {
  /// Drops watermark maps that grew past the tracking bound.
  ///
  /// A prune also advances `clear_gen`, so any in-flight load captured before
  /// the prune is rejected instead of installing a snapshot against a watermark
  /// map that no longer exists.
  fn prune(&mut self) {
    let max = self.cap.saturating_mul(4).max(WATERMARK_TRACK_MIN);
    if self.tenant_epoch.len() >= max {
      self.tenant_epoch.clear();
      self.min_commit_ts.clear();
      self.clear_gen = self.clear_gen.saturating_add(1);
    }
    if self.name_epoch.len() >= max {
      self.name_epoch.clear();
      self.min_name_commit_ts.clear();
      self.clear_gen = self.clear_gen.saturating_add(1);
    }
  }

  /// Raises the tenant watermark and records its local epoch.
  fn bump_tenant(&mut self, tenant_id: TenantId, tick: u64, commit_ts: Tso) {
    self.tenant_epoch.insert(tenant_id, tick);
    let next = self
      .min_commit_ts
      .get(&tenant_id)
      .copied()
      .unwrap_or(Tso::ZERO)
      .max(commit_ts);
    self.min_commit_ts.insert(tenant_id, next);
  }

  /// Raises the routing-name watermark and records its local epoch.
  fn bump_name(&mut self, name_hash: u64, tick: u64, commit_ts: Tso) {
    self.name_epoch.insert(name_hash, tick);
    let next = self
      .min_name_commit_ts
      .get(&name_hash)
      .copied()
      .unwrap_or(Tso::ZERO)
      .max(commit_ts);
    self.min_name_commit_ts.insert(name_hash, next);
  }
}

/// Fixed-capacity cache of tenant snapshots, routing names and watermarks.
pub struct TenantCache {
  lru: BoundedLru<TenantId, Rc<TenantEntry>>,
  meta: RefCell<CacheMeta>,
}

impl TenantCache {
  /// Creates a cache holding at most `cap` tenants.
  pub fn new(cap: usize) -> Result<Self> {
    let lru = BoundedLru::with_reclaim(cap).map_err(|_| Error::Capacity { cap })?;
    let neg_cap = cap
      .saturating_mul(4)
      .clamp(NEG_CACHE_MIN_CAP, NEG_CACHE_MAX_CAP);
    let neg = BoundedLru::with_reclaim(neg_cap).map_err(|_| Error::Capacity { cap })?;
    Ok(Self {
      lru,
      meta: RefCell::new(CacheMeta {
        cap,
        name_index: HashMap::with_capacity(cap),
        neg,
        clear_gen: 0,
        epoch_tick: 0,
        tenant_epoch: HashMap::new(),
        name_epoch: HashMap::new(),
        min_commit_ts: HashMap::new(),
        min_name_commit_ts: HashMap::new(),
        global_commit_ts: Tso::ZERO,
      }),
    })
  }

  /// Number of resident tenant snapshots.
  #[inline]
  pub fn resident_cnt(&self) -> usize {
    self.lru.len()
  }

  /// Installs or refreshes one snapshot unconditionally.
  pub fn install(&self, snapshot: TenantSnapshot) -> Rc<TenantEntry> {
    let tenant_id = snapshot.meta.tenant_id;
    let name = snapshot.meta.name.clone();
    let entry = Rc::new(TenantEntry::new(snapshot));
    let mut meta = self.meta.borrow_mut();
    if let Some(previous) = self.lru.peek(&tenant_id) {
      let previous_name = previous.name();
      if previous_name != name.as_str()
        && meta.name_index.get(previous_name).copied() == Some(tenant_id)
      {
        meta.name_index.remove(previous_name);
      }
    }
    if meta
      .name_index
      .get(name.as_str())
      .copied()
      .is_some_and(|owner| owner != tenant_id)
    {
      meta.name_index.remove(name.as_str());
    }
    if let Some((evicted_id, evicted)) = self.lru.insert(tenant_id, Rc::clone(&entry)) {
      let evicted_name = evicted.name();
      if meta.name_index.get(evicted_name).copied() == Some(evicted_id) {
        meta.name_index.remove(evicted_name);
      }
    }
    meta.neg.remove(name.as_str());
    meta.name_index.insert(name, tenant_id);
    entry
  }

  /// Installs `snapshot` only when no newer invalidation arrived since `observed`.
  pub fn install_if_fresh(
    &self,
    snapshot: TenantSnapshot,
    observed: CacheObserved,
  ) -> Option<Rc<TenantEntry>> {
    let tenant_id = snapshot.meta.tenant_id;
    let name_hash = ihash::hash64(snapshot.meta.name.as_bytes());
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
    }
    Some(self.install(snapshot))
  }

  /// Reads one resident tenant entry and marks it most recently used.
  #[inline]
  pub fn snapshot(&self, tenant_id: TenantId) -> Option<Rc<TenantEntry>> {
    self.lru.get(&tenant_id)
  }

  /// Resolves one routing name to its resident tenant entry.
  ///
  /// A stale name index entry is validated against the resident snapshot and
  /// dropped on the spot, so an internal reclaim never serves the wrong tenant.
  pub fn tenant_by_name(&self, name: &str) -> Option<Rc<TenantEntry>> {
    let mut meta = self.meta.borrow_mut();
    let tenant_id = *meta.name_index.get(name)?;
    match self.lru.get(&tenant_id) {
      Some(entry) if entry.name() == name => Some(entry),
      _ => {
        meta.name_index.remove(name);
        None
      }
    }
  }

  /// Captures the local observation of one tenant before a reload.
  pub fn observe_tenant(&self, tenant_id: TenantId) -> CacheObserved {
    let meta = self.meta.borrow();
    CacheObserved {
      clear_gen: meta.clear_gen,
      tenant: Some((
        tenant_id,
        meta.tenant_epoch.get(&tenant_id).copied().unwrap_or(0),
      )),
      name_hash: None,
    }
  }

  /// Captures the local observation of one routing name before a reload.
  pub fn observe_name(&self, name: &str) -> CacheObserved {
    let meta = self.meta.borrow();
    let name_hash = ihash::hash64(name.as_bytes());
    CacheObserved {
      clear_gen: meta.clear_gen,
      tenant: None,
      name_hash: Some((
        name_hash,
        meta.name_epoch.get(&name_hash).copied().unwrap_or(0),
      )),
    }
  }

  /// Applies one `engine/cdc` invalidation message.
  pub fn apply_invalidation(&self, msg: TenantInvalidation) {
    let mut meta = self.meta.borrow_mut();
    meta.epoch_tick = meta.epoch_tick.saturating_add(1);
    let tick = meta.epoch_tick;
    match msg.target {
      TenantInvalidationTarget::Tenant(tenant_id) => {
        meta.bump_tenant(tenant_id, tick, msg.commit_ts);
        self.remove_tenant(&mut meta, tenant_id);
      }
      TenantInvalidationTarget::NameHash(name_hash) => {
        meta.bump_name(name_hash, tick, msg.commit_ts);
        let removed = self
          .lru
          .remove_where(|_, entry| ihash::hash64(entry.name().as_bytes()) == name_hash);
        for (tenant_id, entry) in removed {
          let name = entry.name();
          if meta.name_index.get(name).copied() == Some(tenant_id) {
            meta.name_index.remove(name);
          }
        }
        drop(
          meta
            .neg
            .remove_where(|name, _| ihash::hash64(name.as_bytes()) == name_hash),
        );
      }
      TenantInvalidationTarget::All => {
        self.lru.clear();
        meta.name_index.clear();
        meta.neg.clear();
        meta.clear_gen = meta.clear_gen.saturating_add(1);
        meta.global_commit_ts = meta.global_commit_ts.max(msg.commit_ts);
      }
    }
    meta.prune();
  }

  /// Reports whether one routing name is inside its negative-cache TTL.
  pub fn is_absent(&self, name: &str) -> bool {
    let meta = self.meta.borrow();
    let Some(at) = meta.neg.peek(name) else {
      return false;
    };
    if Instant::now().duration_since(at).as_millis() < u128::from(DEFAULT_NEG_CACHE_TTL_MS) {
      return true;
    }
    meta.neg.remove(name);
    false
  }

  /// Marks one routing name as absent for the default negative-cache TTL.
  ///
  /// A resident snapshot always wins: a stale load that finished after another
  /// task installed the name must not hide that tenant behind a negative entry.
  pub fn mark_absent(&self, name: &str) {
    let meta = self.meta.borrow_mut();
    let resident = meta
      .name_index
      .get(name)
      .copied()
      .and_then(|tenant_id| self.lru.peek(&tenant_id))
      .is_some_and(|entry| entry.name() == name);
    if resident {
      return;
    }
    meta.neg.insert(LocalHipStr::from(name), Instant::now());
  }

  /// Trims the cache to half its capacity and updates the name index in
  /// `O(evicted)` instead of rebuilding it.
  pub fn reclaim(&self) {
    let evicted = self.lru.reclaim();
    if evicted.is_empty() {
      return;
    }
    let mut meta = self.meta.borrow_mut();
    for (tenant_id, entry) in evicted {
      let name = entry.name();
      if meta.name_index.get(name).copied() == Some(tenant_id) {
        meta.name_index.remove(name);
      }
    }
  }

  /// Drops every resident snapshot and advances the invalidation generation.
  pub fn clear(&self) {
    self.lru.clear();
    let mut meta = self.meta.borrow_mut();
    meta.name_index.clear();
    meta.neg.clear();
    meta.clear_gen = meta.clear_gen.saturating_add(1);
    meta.epoch_tick = meta.epoch_tick.saturating_add(1);
  }

  /// Drops one tenant snapshot and its routing-name hint.
  fn remove_tenant(&self, meta: &mut CacheMeta, tenant_id: TenantId) {
    let Some(entry) = self.lru.remove(&tenant_id) else {
      return;
    };
    let name = entry.name();
    if meta.name_index.get(name).copied() == Some(tenant_id) {
      meta.name_index.remove(name);
    }
  }
}

impl fmt::Debug for TenantCache {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let meta = self.meta.borrow();
    f.debug_struct("TenantCache")
      .field("cap", &meta.cap)
      .field("len", &self.lru.len())
      .finish_non_exhaustive()
  }
}
