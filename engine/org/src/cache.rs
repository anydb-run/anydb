//! Per-core `<prefix>_sys` org snapshot cache.
//!
//! One unified state owns the snapshot LRU, its routing-name index, the bounded
//! negative cache and the invalidation watermarks. A snapshot carries the
//! `<prefix>_sys` commit timestamp that produced it. A cache install below the
//! latest invalidation watermark is rejected, so a slow reload that started
//! before a password rotation can never write the old row back after the CDC
//! message already evicted it.
//!
//! Local observation epochs and remote commit timestamps stay separate: an
//! unrelated org invalidation must never reject a login for another org,
//! while a racing invalidation of the same org must always reject it.

use core::{array::from_fn, fmt};
use std::{cell::RefCell, rc::Rc, time::Instant};

use anydb_base::{BoundedLru, EngineKind, OrgId, RoleId, Tso, UserId};
use hio_ctrl::SingleFlight;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use crate::{
  auth::identity::{IdentityCache, snapshot_bytes},
  error::{Error, Result},
  model::{AclRecord, EngineAllocation, OrgRole, OrgSnapshot, PlatformRoleBinding, UserRecord},
};

/// Default lifetime of one unknown-org negative cache entry.
pub const DEFAULT_NEG_CACHE_TTL_MS: u64 = 5_000;
/// Default resident-byte ceiling of one org snapshot cache.
pub const DEFAULT_ORG_CACHE_BYTE_CAP: usize = 256 * 1024 * 1024;

/// Smallest negative-cache capacity.
const NEG_CACHE_MIN_CAP: usize = 16;
/// Largest negative-cache capacity.
const NEG_CACHE_MAX_CAP: usize = 4_096;
/// Smallest watermark map that triggers a prune.
const WATERMARK_TRACK_MIN: usize = 1_024;

/// Entity invalidated by one committed `<prefix>_sys` change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OrgInvalidationTarget {
  /// One org metadata, allocation, role, ACL or binding row changed.
  Org(OrgId),
  /// One routing-name index row changed.
  NameHash(u64),
  /// The whole org control plane must be dropped.
  All,
}

/// Cross-core org invalidation payload.
///
/// Every field is a plain integer, so one message crosses `hio` mesh channels
/// as a `Copy` POD without any allocator or atomic involvement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OrgInvalidation {
  /// Entity whose `<prefix>_sys` rows changed.
  pub target: OrgInvalidationTarget,
  /// Commit timestamp of the transaction that wrote the change.
  pub commit_ts: Tso,
}

/// Single-flight key of one scoped identity load.
pub(crate) type IdentityFlightKey = (LocalHipStr<'static>, EngineKind, LocalHipStr<'static>);

impl OrgInvalidation {
  /// Invalidates one org.
  #[inline]
  pub const fn org(org_id: OrgId, commit_ts: Tso) -> Self {
    Self {
      target: OrgInvalidationTarget::Org(org_id),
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
      target: OrgInvalidationTarget::NameHash(name_hash),
      commit_ts,
    }
  }

  /// Invalidates the whole org control plane.
  #[inline]
  pub const fn all(commit_ts: Tso) -> Self {
    Self {
      target: OrgInvalidationTarget::All,
      commit_ts,
    }
  }
}

/// Local observation captured before one asynchronous `<prefix>_sys` load.
///
/// It records only this org or this routing name, never a global cache
/// generation, so an unrelated invalidation cannot kill the load.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheObserved {
  /// Full-clear generation observed before the load.
  pub clear_gen: u64,
  /// Org id and local epoch observed before the load.
  pub org: Option<(OrgId, u64)>,
  /// Routing-name hash and local epoch observed before the load.
  pub name_hash: Option<(u64, u64)>,
}

/// One resident snapshot and the O(1) indices every hot path probes.
pub struct OrgEntry {
  snapshot: OrgSnapshot,
  /// Estimated resident bytes of the snapshot, its strings and its indices.
  resident_bytes: usize,
  /// Role-name table per engine, materialized only for engines with roles.
  role_name_slot: [Option<HashMap<LocalHipStr<'static>, usize>>; EngineKind::ALL.len()],
  role_id_slot: HashMap<(EngineKind, RoleId), usize>,
  binding_slot: HashMap<(EngineKind, RoleId), usize>,
  acl_slot: HashMap<(EngineKind, RoleId), Vec<usize>>,
  allocation_slot: [Option<usize>; EngineKind::ALL.len()],
  user_slot: HashMap<UserId, usize>,
}

impl OrgEntry {
  pub(crate) fn new(snapshot: OrgSnapshot) -> Self {
    let resident_bytes = snapshot_bytes(&snapshot);
    // Four index families over four engines: an org with roles on a single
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
    let mut user_slot = HashMap::with_capacity(snapshot.user_li.len());
    for (idx, user) in snapshot.user_li.iter().enumerate() {
      user_slot.insert(user.user_id, idx);
    }
    Self {
      snapshot,
      resident_bytes,
      role_name_slot,
      role_id_slot,
      binding_slot,
      acl_slot,
      allocation_slot,
      user_slot,
    }
  }

  /// Estimated resident bytes of this entry.
  ///
  /// The estimate covers the snapshot rows, every owned string, the verifier
  /// payloads and the secondary indices, so a cache byte budget cannot be
  /// defeated by many small rows or long names.
  #[inline]
  pub fn resident_bytes(&self) -> usize {
    self.resident_bytes
  }

  /// Full snapshot owned by this entry.
  #[inline]
  pub fn snapshot(&self) -> &OrgSnapshot {
    &self.snapshot
  }

  /// Org routing name.
  #[inline]
  pub fn name(&self) -> &str {
    self.snapshot.meta.name.as_str()
  }

  /// Finds one role by engine and name in O(1) without allocating the key.
  #[inline]
  pub fn role(&self, engine: EngineKind, name: &str) -> Option<&OrgRole> {
    let idx = *self.role_name_slot[engine as usize].as_ref()?.get(name)?;
    self.snapshot.role_li.get(idx)
  }

  /// Finds one role by engine and identifier in O(1).
  #[inline]
  pub fn role_by_id(&self, engine: EngineKind, role_id: RoleId) -> Option<&OrgRole> {
    let idx = *self.role_id_slot.get(&(engine, role_id))?;
    self.snapshot.role_li.get(idx)
  }

  /// Finds one active platform binding by engine and role in O(1).
  #[inline]
  pub fn binding(&self, engine: EngineKind, role_id: RoleId) -> Option<&PlatformRoleBinding> {
    let idx = *self.binding_slot.get(&(engine, role_id))?;
    self.snapshot.binding_li.get(idx)
  }

  /// Finds one user master record in O(1).
  #[inline]
  pub fn user(&self, user_id: UserId) -> Option<&UserRecord> {
    let idx = *self.user_slot.get(&user_id)?;
    self.snapshot.user_li.get(idx)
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

impl fmt::Debug for OrgEntry {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("OrgEntry")
      .field("snapshot", &self.snapshot)
      .field("allocation_cnt", &self.snapshot.allocation_li.len())
      .finish_non_exhaustive()
  }
}

/// Secondary state kept beside the snapshot LRU.
pub(crate) struct CacheMeta {
  pub(crate) cap: usize,
  pub(crate) byte_cap: usize,
  pub(crate) byte_cnt: usize,
  pub(crate) name_index: HashMap<LocalHipStr<'static>, OrgId>,
  pub(crate) neg: BoundedLru<LocalHipStr<'static>, Instant>,
  /// Reverse bucket of resident org names, keyed by name hash.
  pub(crate) pos_bucket: HashMap<u64, Vec<OrgId>>,
  /// Reverse bucket of negative-cache names, keyed by name hash.
  pub(crate) neg_bucket: HashMap<u64, Vec<LocalHipStr<'static>>>,
  pub(crate) clear_gen: u64,
  pub(crate) epoch_tick: u64,
  pub(crate) org_epoch: HashMap<OrgId, u64>,
  pub(crate) name_epoch: HashMap<u64, u64>,
  pub(crate) min_commit_ts: HashMap<OrgId, Tso>,
  pub(crate) min_name_commit_ts: HashMap<u64, Tso>,
  pub(crate) global_commit_ts: Tso,
  /// Name entries examined by the last name-hash invalidations.
  pub(crate) name_probe_cnt: u64,
}

impl CacheMeta {
  /// Maps one resident name to its org and bucket in O(1).
  fn index_name(&mut self, name: &LocalHipStr<'static>, org_id: OrgId) {
    self.name_index.insert(name.clone(), org_id);
    let bucket = self
      .pos_bucket
      .entry(ihash::hash64(name.as_str().as_bytes()))
      .or_default();
    if !bucket.contains(&org_id) {
      bucket.push(org_id);
    }
  }

  /// Drops one resident name from the index and its bucket.
  fn unindex_name(&mut self, name: &str) -> Option<OrgId> {
    let org_id = self.name_index.remove(name)?;
    let name_hash = ihash::hash64(name.as_bytes());
    let empty = if let Some(bucket) = self.pos_bucket.get_mut(&name_hash) {
      bucket.retain(|id| *id != org_id);
      bucket.is_empty()
    } else {
      false
    };
    if empty {
      self.pos_bucket.remove(&name_hash);
    }
    Some(org_id)
  }

  /// Maps one negative-cache name into its bucket.
  fn index_absent(&mut self, name: &LocalHipStr<'static>) {
    let bucket = self
      .neg_bucket
      .entry(ihash::hash64(name.as_str().as_bytes()))
      .or_default();
    if !bucket.iter().any(|existing| existing == name) {
      bucket.push(name.clone());
    }
  }

  /// Drops one negative-cache name from its bucket.
  fn unindex_absent(&mut self, name: &str) {
    let name_hash = ihash::hash64(name.as_bytes());
    let empty = if let Some(bucket) = self.neg_bucket.get_mut(&name_hash) {
      bucket.retain(|existing| existing.as_str() != name);
      bucket.is_empty()
    } else {
      false
    };
    if empty {
      self.neg_bucket.remove(&name_hash);
    }
  }

  /// Number of entries held by both reverse buckets.
  fn bucket_entry_cnt(&self) -> usize {
    self
      .pos_bucket
      .values()
      .map(Vec::len)
      .sum::<usize>()
      .saturating_add(self.neg_bucket.values().map(Vec::len).sum())
  }

  /// Drops watermark maps that grew past the tracking bound.
  ///
  /// A prune also advances `clear_gen`, so any in-flight load captured before
  /// the prune is rejected instead of installing a snapshot against a watermark
  /// map that no longer exists.
  fn prune(&mut self) {
    let max = self.cap.saturating_mul(4).max(WATERMARK_TRACK_MIN);
    if self.org_epoch.len() >= max {
      self.org_epoch.clear();
      self.min_commit_ts.clear();
      self.clear_gen = self.clear_gen.saturating_add(1);
    }
    if self.name_epoch.len() >= max {
      self.name_epoch.clear();
      self.min_name_commit_ts.clear();
      self.clear_gen = self.clear_gen.saturating_add(1);
    }
  }

  /// Raises the org watermark and records its local epoch.
  fn bump_org(&mut self, org_id: OrgId, tick: u64, commit_ts: Tso) {
    self.org_epoch.insert(org_id, tick);
    let next = self
      .min_commit_ts
      .get(&org_id)
      .copied()
      .unwrap_or(Tso::ZERO)
      .max(commit_ts);
    self.min_commit_ts.insert(org_id, next);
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

/// Fixed-capacity cache of org snapshots, routing names and watermarks.
pub struct OrgCache {
  pub(crate) lru: BoundedLru<OrgId, Rc<OrgEntry>>,
  pub(crate) meta: RefCell<CacheMeta>,
  pub(crate) identity: RefCell<IdentityCache>,
  /// Per-role single-flight table for cold identity loads.
  pub(crate) identity_flight: SingleFlight<IdentityFlightKey>,
}

impl OrgCache {
  /// Creates a cache holding at most `cap` orgs.
  pub fn new(cap: usize) -> Result<Self> {
    Self::with_byte_cap(cap, DEFAULT_ORG_CACHE_BYTE_CAP)
  }

  /// Creates a cache bounded by both an entry count and a resident-byte ceiling.
  pub fn with_byte_cap(cap: usize, byte_cap: usize) -> Result<Self> {
    let lru = BoundedLru::with_reclaim(cap).map_err(|_| Error::Capacity { cap })?;
    let neg_cap = cap
      .saturating_mul(4)
      .clamp(NEG_CACHE_MIN_CAP, NEG_CACHE_MAX_CAP);
    let neg = BoundedLru::with_reclaim(neg_cap).map_err(|_| Error::Capacity { cap })?;
    Ok(Self {
      lru,
      identity: RefCell::new(IdentityCache::new(cap)),
      identity_flight: SingleFlight::new(),
      meta: RefCell::new(CacheMeta {
        cap,
        byte_cap,
        byte_cnt: 0,
        name_index: HashMap::with_capacity(cap),
        neg,
        pos_bucket: HashMap::new(),
        neg_bucket: HashMap::new(),
        clear_gen: 0,
        epoch_tick: 0,
        org_epoch: HashMap::new(),
        name_epoch: HashMap::new(),
        min_commit_ts: HashMap::new(),
        min_name_commit_ts: HashMap::new(),
        global_commit_ts: Tso::ZERO,
        name_probe_cnt: 0,
      }),
    })
  }

  /// Number of resident org snapshots.
  #[inline]
  pub fn resident_cnt(&self) -> usize {
    self.lru.len()
  }

  /// Resident bytes accounted by the org snapshot cache.
  #[inline]
  pub fn resident_bytes(&self) -> usize {
    self.meta.borrow().byte_cnt
  }

  /// Name entries examined by every name-hash invalidation so far.
  #[inline]
  pub fn name_probe_cnt(&self) -> u64 {
    self.meta.borrow().name_probe_cnt
  }

  /// Entries held by the name reverse buckets of both caches.
  #[inline]
  pub fn name_bucket_entry_cnt(&self) -> usize {
    self.meta.borrow().bucket_entry_cnt() + self.identity.borrow().bucket_cnt()
  }

  /// Installs or refreshes one snapshot unconditionally.
  pub fn install(&self, snapshot: OrgSnapshot) -> Rc<OrgEntry> {
    let org_id = snapshot.meta.org_id;
    let name = snapshot.meta.name.clone();
    let entry = Rc::new(OrgEntry::new(snapshot));
    let entry_bytes = entry.resident_bytes();
    let mut meta = self.meta.borrow_mut();
    if entry_bytes > meta.byte_cap {
      return entry;
    }
    if let Some(previous) = self.lru.peek(&org_id) {
      let previous_name = previous.name();
      if previous_name != name.as_str() {
        meta.unindex_name(previous_name);
      }
    }
    if let Some(previous) = self.lru.remove(&org_id) {
      meta.byte_cnt = meta.byte_cnt.saturating_sub(previous.resident_bytes());
    }
    // A renamed org and a name reuse both drop the previous owner's row
    // together with its reverse-bucket entry.
    meta.unindex_name(name.as_str());
    while meta.byte_cnt.saturating_add(entry_bytes) > meta.byte_cap
      || self.lru.len() >= meta.cap
    {
      let Some((_, evicted)) = self.lru.pop_tail() else {
        break;
      };
      meta.byte_cnt = meta.byte_cnt.saturating_sub(evicted.resident_bytes());
      meta.unindex_name(evicted.name());
    }
    if let Some((_, evicted)) = self.lru.insert(org_id, Rc::clone(&entry)) {
      meta.byte_cnt = meta.byte_cnt.saturating_sub(evicted.resident_bytes());
      let evicted_name = evicted.name();
      meta.unindex_name(evicted_name);
    }
    meta.byte_cnt = meta.byte_cnt.saturating_add(entry_bytes);
    if meta.neg.remove(name.as_str()).is_some() {
      meta.unindex_absent(name.as_str());
    }
    meta.index_name(&name, org_id);
    drop(meta);
    // A full management view supersedes every scoped closure of this org.
    self.identity.borrow_mut().forget_org(org_id);
    entry
  }

  /// Installs `snapshot` only when no newer invalidation arrived since `observed`.
  pub fn install_if_fresh(
    &self,
    snapshot: OrgSnapshot,
    observed: CacheObserved,
  ) -> Option<Rc<OrgEntry>> {
    let org_id = snapshot.meta.org_id;
    let name_hash = ihash::hash64(snapshot.meta.name.as_bytes());
    {
      let meta = self.meta.borrow();
      if meta.clear_gen != observed.clear_gen {
        return None;
      }
      if let Some((observed_id, epoch)) = observed.org
        && (observed_id != org_id || meta.org_epoch.get(&org_id).copied().unwrap_or(0) != epoch)
      {
        return None;
      }
      if let Some((observed_hash, epoch)) = observed.name_hash
        && (observed_hash != name_hash
          || meta.name_epoch.get(&name_hash).copied().unwrap_or(0) != epoch)
      {
        return None;
      }
      let org_water = meta
        .min_commit_ts
        .get(&org_id)
        .copied()
        .unwrap_or(Tso::ZERO);
      let name_water = meta
        .min_name_commit_ts
        .get(&name_hash)
        .copied()
        .unwrap_or(Tso::ZERO);
      if snapshot.commit_ts < org_water
        || snapshot.commit_ts < name_water
        || snapshot.commit_ts < meta.global_commit_ts
      {
        return None;
      }
      // A slow load can start before any invalidation watermark exists and
      // finish after the same identity was refreshed through the other key.
      // Compare against the resident version so an older name-keyed result
      // can never overwrite a newer id-keyed snapshot (and vice versa).
      if self
        .lru
        .peek(&org_id)
        .is_some_and(|entry| entry.snapshot().commit_ts > snapshot.commit_ts)
      {
        return None;
      }
      if let Some(owner_id) = meta.name_index.get(snapshot.meta.name.as_str()).copied()
        && let Some(entry) = self.lru.peek(&owner_id)
        && entry.name() == snapshot.meta.name.as_str()
        && entry.snapshot().commit_ts > snapshot.commit_ts
      {
        return None;
      }
    }
    Some(self.install(snapshot))
  }

  /// Reads one resident org entry and marks it most recently used.
  #[inline]
  pub fn snapshot(&self, org_id: OrgId) -> Option<Rc<OrgEntry>> {
    self.lru.get(&org_id)
  }

  /// Resolves one routing name to its resident org entry.
  ///
  /// A stale name index entry is validated against the resident snapshot and
  /// dropped on the spot, so an internal reclaim never serves the wrong org.
  pub fn org_by_name(&self, name: &str) -> Option<Rc<OrgEntry>> {
    let mut meta = self.meta.borrow_mut();
    let org_id = *meta.name_index.get(name)?;
    match self.lru.get(&org_id) {
      Some(entry) if entry.name() == name => Some(entry),
      _ => {
        meta.unindex_name(name);
        None
      }
    }
  }

  /// Captures the local observation of one org before a reload.
  pub fn observe_org(&self, org_id: OrgId) -> CacheObserved {
    let meta = self.meta.borrow();
    CacheObserved {
      clear_gen: meta.clear_gen,
      org: Some((org_id, meta.org_epoch.get(&org_id).copied().unwrap_or(0))),
      name_hash: None,
    }
  }

  /// Captures the local observation of one routing name before a reload.
  pub fn observe_name(&self, name: &str) -> CacheObserved {
    let meta = self.meta.borrow();
    let name_hash = ihash::hash64(name.as_bytes());
    CacheObserved {
      clear_gen: meta.clear_gen,
      org: None,
      name_hash: Some((
        name_hash,
        meta.name_epoch.get(&name_hash).copied().unwrap_or(0),
      )),
    }
  }

  /// Captures both the org and routing-name observations before a reload.
  pub fn observe_org_name(&self, org_id: OrgId, name: &str) -> CacheObserved {
    let meta = self.meta.borrow();
    let name_hash = ihash::hash64(name.as_bytes());
    CacheObserved {
      clear_gen: meta.clear_gen,
      org: Some((org_id, meta.org_epoch.get(&org_id).copied().unwrap_or(0))),
      name_hash: Some((
        name_hash,
        meta.name_epoch.get(&name_hash).copied().unwrap_or(0),
      )),
    }
  }

  /// Applies one `engine/cdc` invalidation message.
  pub fn apply_invalidation(&self, msg: OrgInvalidation) {
    let mut meta = self.meta.borrow_mut();
    meta.epoch_tick = meta.epoch_tick.saturating_add(1);
    let tick = meta.epoch_tick;
    match msg.target {
      OrgInvalidationTarget::Org(org_id) => {
        meta.bump_org(org_id, tick, msg.commit_ts);
        self.remove_org(&mut meta, org_id);
        drop(meta);
        self.identity.borrow_mut().forget_org(org_id);
        meta = self.meta.borrow_mut();
      }
      OrgInvalidationTarget::NameHash(name_hash) => {
        meta.bump_name(name_hash, tick, msg.commit_ts);
        // The hash only narrows the candidate set. Colliding names share one
        // bucket and are all invalidated, never resolved to a single identity.
        let org_li = meta.pos_bucket.remove(&name_hash).unwrap_or_default();
        let absent_li = meta.neg_bucket.remove(&name_hash).unwrap_or_default();
        meta.name_probe_cnt = meta
          .name_probe_cnt
          .saturating_add(org_li.len() as u64)
          .saturating_add(absent_li.len() as u64);
        for org_id in org_li {
          if let Some(entry) = self.lru.peek(&org_id) {
            let name = entry.name();
            if ihash::hash64(name.as_bytes()) == name_hash {
              if let Some(entry) = self.lru.remove(&org_id) {
                meta.byte_cnt = meta.byte_cnt.saturating_sub(entry.resident_bytes());
              }
              meta.unindex_name(name);
            }
          }
        }
        for name in absent_li {
          meta.neg.remove(name.as_str());
        }
        drop(meta);
        let examined = self.identity.borrow_mut().forget_name_hash(name_hash);
        meta = self.meta.borrow_mut();
        meta.name_probe_cnt = meta.name_probe_cnt.saturating_add(examined as u64);
      }
      OrgInvalidationTarget::All => {
        self.lru.clear();
        meta.byte_cnt = 0;
        meta.name_index.clear();
        meta.neg.clear();
        meta.pos_bucket.clear();
        meta.neg_bucket.clear();
        meta.clear_gen = meta.clear_gen.saturating_add(1);
        meta.global_commit_ts = meta.global_commit_ts.max(msg.commit_ts);
        drop(meta);
        self.identity.borrow_mut().clear();
        meta = self.meta.borrow_mut();
      }
    }
    meta.prune();
  }

  /// Reports whether one routing name is inside its negative-cache TTL.
  pub fn is_absent(&self, name: &str) -> bool {
    let mut meta = self.meta.borrow_mut();
    let Some(at) = meta.neg.peek(name) else {
      return false;
    };
    if Instant::now().duration_since(at).as_millis() < u128::from(DEFAULT_NEG_CACHE_TTL_MS) {
      return true;
    }
    meta.neg.remove(name);
    meta.unindex_absent(name);
    false
  }

  /// Marks one routing name as absent for the default negative-cache TTL.
  ///
  /// A resident snapshot always wins: a stale load that finished after another
  /// task installed the name must not hide that org behind a negative entry.
  pub fn mark_absent(&self, name: &str) {
    let mut meta = self.meta.borrow_mut();
    Self::insert_absent(&mut meta, self, name);
  }

  /// Marks one routing name absent only when `observed` is still current.
  ///
  /// A load that started before an invalidation of the same name, or before a
  /// full clear, must not cache its old `None` result: the row may have been
  /// created while the load was in flight. Returns `false` in that case so the
  /// caller reloads instead of confirming a stale absence.
  pub fn mark_absent_if_fresh(&self, name: &str, observed: CacheObserved) -> bool {
    let mut meta = self.meta.borrow_mut();
    if meta.clear_gen != observed.clear_gen {
      return false;
    }
    let name_hash = ihash::hash64(name.as_bytes());
    if let Some((observed_hash, epoch)) = observed.name_hash
      && (observed_hash != name_hash
        || meta.name_epoch.get(&name_hash).copied().unwrap_or(0) != epoch)
    {
      return false;
    }
    Self::insert_absent(&mut meta, self, name);
    true
  }

  /// Inserts one negative entry unless a resident snapshot already owns the name.
  fn insert_absent(meta: &mut CacheMeta, cache: &Self, name: &str) {
    let resident = meta
      .name_index
      .get(name)
      .copied()
      .and_then(|org_id| cache.lru.peek(&org_id))
      .is_some_and(|entry| entry.name() == name);
    if resident {
      return;
    }
    let key = LocalHipStr::from(name);
    if let Some((evicted, _)) = meta.neg.insert(key.clone(), Instant::now()) {
      meta.unindex_absent(evicted.as_str());
    }
    meta.index_absent(&key);
  }

  /// Trims the cache to half its capacity and updates the name index in
  /// `O(evicted)` instead of rebuilding it.
  pub fn reclaim(&self) {
    let evicted = self.lru.reclaim();
    if !evicted.is_empty() {
      let mut meta = self.meta.borrow_mut();
      for (_, entry) in evicted {
        meta.byte_cnt = meta.byte_cnt.saturating_sub(entry.resident_bytes());
        meta.unindex_name(entry.name());
      }
    }
    self.identity.borrow_mut().reclaim();
  }

  /// Drops every resident snapshot and advances the invalidation generation.
  pub fn clear(&self) {
    self.lru.clear();
    self.identity.borrow_mut().clear();
    let mut meta = self.meta.borrow_mut();
    meta.byte_cnt = 0;
    meta.name_index.clear();
    meta.neg.clear();
    meta.pos_bucket.clear();
    meta.neg_bucket.clear();
    meta.clear_gen = meta.clear_gen.saturating_add(1);
    meta.epoch_tick = meta.epoch_tick.saturating_add(1);
  }

  /// Drops one org snapshot and its routing-name hint.
  fn remove_org(&self, meta: &mut CacheMeta, org_id: OrgId) {
    let Some(entry) = self.lru.remove(&org_id) else {
      return;
    };
    meta.byte_cnt = meta.byte_cnt.saturating_sub(entry.resident_bytes());
    meta.unindex_name(entry.name());
  }
}

impl fmt::Debug for OrgCache {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let meta = self.meta.borrow();
    f.debug_struct("OrgCache")
      .field("cap", &meta.cap)
      .field("len", &self.lru.len())
      .finish_non_exhaustive()
  }
}
