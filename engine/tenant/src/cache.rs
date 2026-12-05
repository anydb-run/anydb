//! Per-core `<prefix>_sys` tenant snapshot cache.
//!
//! One unified state owns the tenant LRU, its routing-name index and the
//! per-tenant invalidation watermark. Keeping them in one `RefCell` and one
//! reclaim hook means an eviction can remove the matching name hint in the
//! same step and no separate login cache can drift out of sync.
//!
//! A snapshot carries the `<prefix>_sys` commit timestamp that produced it. A
//! cache install below the latest invalidation watermark is rejected, so a slow
//! reload that started before a password rotation can never write the old row
//! back after the CDC message already evicted it.

use core::{array, fmt};
use std::{cell::RefCell, rc::Rc};

use anydb_base::{EngineKind, RoleId, TenantId, Tso};
use hio::{ReclaimId, r#trait::ReclaimHook, try_register_reclaim, unregister_reclaim};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use crate::{
  error::{Error, Result},
  model::{AclRecord, EngineAllocation, PlatformRoleBinding, TenantRole, TenantSnapshot},
};

/// Sentinel of an empty link.
const NIL: u32 = u32::MAX;

/// Cross-core tenant invalidation payload.
///
/// Every field is a plain integer, so one message crosses `hio` mesh channels
/// as a `Copy` POD without any allocator or atomic involvement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TenantInvalidation {
  /// Tenant whose `<prefix>_sys` rows changed.
  pub tenant_id: TenantId,
  /// Commit timestamp of the transaction that wrote the change.
  pub commit_ts: Tso,
}

/// One resident snapshot and the O(1) indices every hot path probes.
pub struct TenantEntry {
  snapshot: TenantSnapshot,
  role_name_map: HashMap<EngineKind, HashMap<LocalHipStr<'static>, RoleId>>,
  role_id_map: HashMap<EngineKind, HashMap<RoleId, usize>>,
  binding_map: HashMap<(EngineKind, RoleId), usize>,
  allocation_slot: [Option<EngineAllocation>; EngineKind::ALL.len()],
}

impl TenantEntry {
  fn new(snapshot: TenantSnapshot) -> Self {
    let mut role_name_map = HashMap::new();
    let mut role_id_map = HashMap::new();
    let mut binding_map = HashMap::new();
    let mut allocation_slot = array::from_fn(|_| None);
    for (idx, role) in snapshot.role_li.iter().enumerate() {
      role_name_map
        .entry(role.engine)
        .or_insert_with(HashMap::new)
        .insert(role.name.clone(), role.role_id);
      role_id_map
        .entry(role.engine)
        .or_insert_with(HashMap::new)
        .insert(role.role_id, idx);
    }
    for allocation in &snapshot.allocation_li {
      allocation_slot[allocation.engine as usize] = Some(allocation.clone());
    }
    for (idx, binding) in snapshot.binding_li.iter().enumerate() {
      if binding.enabled {
        binding_map.insert((binding.engine, binding.role_id), idx);
      }
    }
    Self {
      snapshot,
      role_name_map,
      role_id_map,
      binding_map,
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

  /// Commit timestamp of the snapshot transaction.
  #[inline]
  pub const fn commit_ts(&self) -> Tso {
    self.snapshot.commit_ts
  }

  /// Finds one role by engine and name in O(1).
  #[inline]
  pub fn role(&self, engine: EngineKind, name: &str) -> Option<&TenantRole> {
    let role_id = *self.role_name_map.get(&engine)?.get(name)?;
    self.role_by_id(engine, role_id)
  }

  /// Finds one role by engine and identifier in O(1).
  #[inline]
  pub fn role_by_id(&self, engine: EngineKind, role_id: RoleId) -> Option<&TenantRole> {
    let idx = *self.role_id_map.get(&engine)?.get(&role_id)?;
    self.snapshot.role_li.get(idx)
  }

  /// Finds one active platform binding by engine and role in O(1).
  #[inline]
  pub fn binding(&self, engine: EngineKind, role_id: RoleId) -> Option<&PlatformRoleBinding> {
    let idx = *self.binding_map.get(&(engine, role_id))?;
    self.snapshot.binding_li.get(idx)
  }

  /// Finds one engine allocation in O(1).
  #[inline]
  pub fn allocation(&self, engine: EngineKind) -> Option<&EngineAllocation> {
    self.allocation_slot[engine as usize].as_ref()
  }

  /// ACL records of this tenant.
  #[inline]
  pub fn acl_li(&self) -> &[AclRecord] {
    &self.snapshot.acl_li
  }
}

impl fmt::Debug for TenantEntry {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("TenantEntry")
      .field("snapshot", &self.snapshot)
      .field("allocation_slot", &self.allocation_slot)
      .finish_non_exhaustive()
  }
}

/// One occupied LRU slot.
struct CacheSlot {
  key: TenantId,
  entry: Rc<TenantEntry>,
  prev: u32,
  next: u32,
}

/// Mutable cache state shared with the single reclaim hook.
struct CacheState {
  cap: usize,
  slot_li: Vec<Option<CacheSlot>>,
  free_li: Vec<u32>,
  index: HashMap<TenantId, u32>,
  name_index: HashMap<LocalHipStr<'static>, TenantId>,
  head: u32,
  tail: u32,
  epoch_tick: u64,
  global_floor: u64,
  min_epoch: HashMap<TenantId, u64>,
}

impl CacheState {
  fn touch(&mut self, idx: u32) {
    if self.head == idx {
      return;
    }
    self.detach(idx);
    let next = self.head;
    if let Some(slot) = self.slot_mut(idx) {
      slot.prev = NIL;
      slot.next = next;
    }
    if next == NIL {
      self.tail = idx;
    } else if let Some(slot) = self.slot_mut(next) {
      slot.prev = idx;
    }
    self.head = idx;
  }

  fn detach(&mut self, idx: u32) {
    let (prev, next) = match self.slot(idx) {
      Some(slot) => (slot.prev, slot.next),
      None => return,
    };
    if prev == NIL {
      self.head = next;
    } else if let Some(slot) = self.slot_mut(prev) {
      slot.next = next;
    }
    if next == NIL {
      self.tail = prev;
    } else if let Some(slot) = self.slot_mut(next) {
      slot.prev = prev;
    }
    if let Some(slot) = self.slot_mut(idx) {
      slot.prev = NIL;
      slot.next = NIL;
    }
  }

  fn evict_tail(&mut self) -> Option<Rc<TenantEntry>> {
    let idx = self.tail;
    if idx == NIL {
      return None;
    }
    self.detach(idx);
    let slot = self.slot_li.get_mut(idx as usize)?.take()?;
    self.free_li.push(idx);
    self.index.remove(&slot.key);
    self.remove_name(&slot.entry, slot.key);
    Some(slot.entry)
  }

  fn remove(&mut self, tenant_id: TenantId) -> Option<Rc<TenantEntry>> {
    let idx = self.index.remove(&tenant_id)?;
    self.detach(idx);
    let slot = self.slot_li.get_mut(idx as usize)?.take()?;
    self.free_li.push(idx);
    self.remove_name(&slot.entry, tenant_id);
    Some(slot.entry)
  }

  fn remove_name(&mut self, entry: &TenantEntry, tenant_id: TenantId) {
    if self.name_index.get(entry.name()).copied() == Some(tenant_id) {
      self.name_index.remove(entry.name());
    }
  }

  fn slot(&self, idx: u32) -> Option<&CacheSlot> {
    self.slot_li.get(idx as usize).and_then(Option::as_ref)
  }

  fn slot_mut(&mut self, idx: u32) -> Option<&mut CacheSlot> {
    self.slot_li.get_mut(idx as usize).and_then(Option::as_mut)
  }

  fn get(&mut self, tenant_id: TenantId) -> Option<Rc<TenantEntry>> {
    let idx = *self.index.get(&tenant_id)?;
    self.touch(idx);
    self.slot(idx).map(|slot| Rc::clone(&slot.entry))
  }

  fn insert(&mut self, snapshot: TenantSnapshot) -> Rc<TenantEntry> {
    let tenant_id = snapshot.meta.tenant_id;
    let name = snapshot.meta.name.clone();
    let entry = Rc::new(TenantEntry::new(snapshot));
    // A routing name uniquely identifies one tenant. A stale mapping owned by
    // another tenant must not survive a rename or a name reuse.
    if self
      .name_index
      .get(name.as_str())
      .copied()
      .is_some_and(|owner| owner != tenant_id)
    {
      self.name_index.remove(name.as_str());
    }
    if let Some(idx) = self.index.get(&tenant_id).copied() {
      let old_name = self.slot(idx).map(|slot| slot.entry.name().to_owned());
      if old_name.as_deref() != Some(name.as_str())
        && let Some(old_name) = old_name
        && self.name_index.get(old_name.as_str()).copied() == Some(tenant_id)
      {
        self.name_index.remove(old_name.as_str());
      }
      if let Some(slot) = self.slot_mut(idx) {
        slot.entry = Rc::clone(&entry);
      }
      self.touch(idx);
    } else {
      if self.index.len() == self.cap {
        self.evict_tail();
      }
      let idx = self.alloc_slot();
      let next = self.head;
      let slot = CacheSlot {
        key: tenant_id,
        entry: Rc::clone(&entry),
        prev: NIL,
        next,
      };
      self.store_slot(idx, slot);
      self.index.insert(tenant_id, idx);
      if next == NIL {
        self.tail = idx;
      } else if let Some(next_slot) = self.slot_mut(next) {
        next_slot.prev = idx;
      }
      self.head = idx;
    }
    self.name_index.insert(name, tenant_id);
    entry
  }

  fn alloc_slot(&mut self) -> u32 {
    match self.free_li.pop() {
      Some(idx) => idx,
      None => {
        let idx = u32::try_from(self.slot_li.len()).unwrap_or(NIL);
        self.slot_li.push(None);
        idx
      }
    }
  }

  fn store_slot(&mut self, idx: u32, slot: CacheSlot) {
    if let Some(cell) = self.slot_li.get_mut(idx as usize) {
      *cell = Some(slot);
    }
  }

  fn trim_to(&mut self, target: usize) {
    while self.index.len() > target && self.evict_tail().is_some() {}
  }

  fn clear(&mut self) {
    self.slot_li.clear();
    self.free_li.clear();
    self.index.clear();
    self.name_index.clear();
    self.head = NIL;
    self.tail = NIL;
  }
}

/// Reclaim hook that trims the unified cache and keeps the name index exact.
struct CacheReclaim {
  state: Rc<RefCell<CacheState>>,
}

impl ReclaimHook for CacheReclaim {
  fn on_reclaim(&self, _now_ns: u64) {
    let mut state = self.state.borrow_mut();
    let target = state.cap / 2;
    state.trim_to(target);
  }

  fn has_reclaim(&self) -> bool {
    !self.state.borrow().index.is_empty()
  }
}

/// Fixed-capacity cache of tenant snapshots, routing names and watermarks.
pub struct TenantCache {
  state: Rc<RefCell<CacheState>>,
  reclaim: Option<ReclaimId>,
}

impl TenantCache {
  /// Creates a cache holding at most `cap` tenants.
  pub fn new(cap: usize) -> Result<Self> {
    if cap == 0 || cap >= NIL as usize {
      return Err(Error::Capacity { cap });
    }
    let state = Rc::new(RefCell::new(CacheState {
      cap,
      slot_li: Vec::with_capacity(cap),
      free_li: Vec::new(),
      index: HashMap::with_capacity(cap),
      name_index: HashMap::with_capacity(cap),
      head: NIL,
      tail: NIL,
      epoch_tick: 0,
      global_floor: 0,
      min_epoch: HashMap::new(),
    }));
    let reclaim = try_register_reclaim(Rc::new(CacheReclaim {
      state: Rc::clone(&state),
    }))
    .ok();
    Ok(Self { state, reclaim })
  }

  /// Capacity in tenants.
  #[inline]
  pub fn capacity(&self) -> usize {
    self.state.borrow().cap
  }

  /// Number of resident tenant snapshots.
  #[inline]
  pub fn len(&self) -> usize {
    self.state.borrow().index.len()
  }

  /// Whether no tenant snapshot is resident.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.state.borrow().index.is_empty()
  }

  /// Monotonic invalidation generation of the whole cache.
  ///
  /// A loader captures it before its `<prefix>_sys` read and compares it after,
  /// so any invalidation that raced the read discards the stale snapshot.
  #[inline]
  pub fn generation(&self) -> u64 {
    self.state.borrow().epoch_tick
  }

  /// Current invalidation watermark observed for `tenant_id`.
  #[inline]
  pub fn observed_epoch(&self, tenant_id: TenantId) -> u64 {
    let state = self.state.borrow();
    state
      .min_epoch
      .get(&tenant_id)
      .copied()
      .unwrap_or(state.global_floor)
  }

  /// Installs or refreshes one snapshot unconditionally.
  pub fn install(&self, snapshot: TenantSnapshot) -> Rc<TenantEntry> {
    self.state.borrow_mut().insert(snapshot)
  }

  /// Installs `snapshot` only when no newer invalidation arrived since `observed`.
  pub fn install_if_fresh(
    &self,
    snapshot: TenantSnapshot,
    observed: u64,
  ) -> Option<Rc<TenantEntry>> {
    let tenant_id = snapshot.meta.tenant_id;
    if self.observed_epoch(tenant_id) != observed {
      return None;
    }
    Some(self.install(snapshot))
  }

  /// Reads one resident tenant entry and marks it most recently used.
  #[inline]
  pub fn snapshot(&self, tenant_id: TenantId) -> Option<Rc<TenantEntry>> {
    self.state.borrow_mut().get(tenant_id)
  }

  /// Resolves one routing name to its resident tenant entry.
  ///
  /// The name index is an `ihash` map queried through `Borrow<str>`, so a hit
  /// allocates nothing and refreshes the tenant LRU exactly once.
  pub fn tenant_by_name(&self, name: &str) -> Option<Rc<TenantEntry>> {
    let mut state = self.state.borrow_mut();
    let tenant_id = *state.name_index.get(name)?;
    match state.get(tenant_id) {
      Some(entry) if entry.name() == name => Some(entry),
      _ => {
        state.name_index.remove(name);
        None
      }
    }
  }

  /// Advances the invalidation watermark and drops one tenant snapshot.
  pub fn invalidate(&self, tenant_id: TenantId, commit_ts: Tso) {
    let mut state = self.state.borrow_mut();
    let tick = state.epoch_tick.saturating_add(1).max(commit_ts.get());
    state.epoch_tick = tick;
    let max_track = state.cap.saturating_mul(4).max(1024);
    if state.min_epoch.len() >= max_track {
      state.global_floor = tick;
      state.min_epoch.clear();
    }
    state.min_epoch.insert(tenant_id, tick);
    state.remove(tenant_id);
  }

  /// Drops every resident snapshot and advances the watermark.
  pub fn clear(&self) {
    let mut state = self.state.borrow_mut();
    let tick = state.epoch_tick.saturating_add(1);
    state.epoch_tick = tick;
    state.global_floor = tick;
    state.min_epoch.clear();
    state.clear();
  }

  /// Trims the cache to half its capacity.
  pub fn reclaim(&self) {
    let mut state = self.state.borrow_mut();
    let target = state.cap / 2;
    state.trim_to(target);
  }
}

impl Drop for TenantCache {
  fn drop(&mut self) {
    if let Some(id) = self.reclaim.take() {
      unregister_reclaim(id);
    }
  }
}

impl fmt::Debug for TenantCache {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let state = self.state.borrow();
    f.debug_struct("TenantCache")
      .field("cap", &state.cap)
      .field("len", &state.index.len())
      .finish_non_exhaustive()
  }
}
