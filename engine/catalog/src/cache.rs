//! Per-core bounded LRU metadata cache and cross-core invalidation.
//!
//! The cache is a fixed-capacity intrusive list over `hio_slab::Slab` plus an
//! `ihash` index, so a hit, an insert and an eviction are O(1) and allocate
//! nothing once the capacity is reached. A reclaim hook returns half of the
//! slots when the executor is idle or shutting down.
//!
//! Invalidation travels as a plain `Copy` POD with no `Arc`, atomic or
//! thread-local storage, which keeps every SQL worker core single-owner.

use std::{
  cell::{Cell, RefCell},
  hash::Hash,
  mem::replace,
  rc::Rc,
};

use anydb_base::KeyRange;
use anydb_kv::CdcEvent;
use hio::{ReclaimId, r#trait::ReclaimHook, try_register_reclaim, unregister_reclaim};
use hio_slab::Slab;
use ihash::{HashMap, HashMapExt};

use crate::{
  error::{Error, Result},
  key::{embed_meta_key, meta_stream_range, parse_obj_key},
  model::{ObjHeader, TableKey, TableMeta},
};

/// Sentinel of an empty link.
const NIL: u32 = u32::MAX;

/// One cache entry and its recency links.
struct Slot<K, V> {
  key: K,
  value: V,
  prev: u32,
  next: u32,
}

/// Mutable LRU state shared with the reclaim hook.
struct LruState<K, V> {
  cap: usize,
  slot_li: Slab<Slot<K, V>>,
  index: HashMap<K, u32>,
  head: u32,
  tail: u32,
}

impl<K: Eq + Hash, V> LruState<K, V> {
  /// Removes the least recently used entry.
  fn evict_tail(&mut self) -> Option<(K, V)> {
    let idx = self.tail;
    if idx == NIL {
      return None;
    }
    self.detach(idx);
    let slot = self.slot_li.remove(idx)?;
    self.index.remove(&slot.key);
    Some((slot.key, slot.value))
  }

  /// Unlinks one slot from the recency list.
  fn detach(&mut self, idx: u32) {
    let Some(slot) = self.slot_li.get(idx) else {
      return;
    };
    let prev = slot.prev;
    let next = slot.next;
    if prev == NIL {
      self.head = next;
    } else if let Some(prev_slot) = self.slot_li.get_mut(prev) {
      prev_slot.next = next;
    }
    if next == NIL {
      self.tail = prev;
    } else if let Some(next_slot) = self.slot_li.get_mut(next) {
      next_slot.prev = prev;
    }
    if let Some(slot) = self.slot_li.get_mut(idx) {
      slot.prev = NIL;
      slot.next = NIL;
    }
  }

  /// Trims the recency list down to `target` residents.
  fn trim_to(&mut self, target: usize) {
    while self.index.len() > target && self.evict_tail().is_some() {}
  }
}

impl<K: Eq + Hash, V> LruState<K, V> {
  /// Moves one slot to the front.
  fn touch(&mut self, idx: u32) {
    if self.head == idx {
      return;
    }
    self.detach(idx);
    let next = self.head;
    if let Some(slot) = self.slot_li.get_mut(idx) {
      slot.prev = NIL;
      slot.next = next;
    }
    if next == NIL {
      self.tail = idx;
    } else if let Some(slot) = self.slot_li.get_mut(next) {
      slot.prev = idx;
    }
    self.head = idx;
  }
}

/// Reclaim hook that trims an idle cache.
struct LruReclaim<K, V> {
  state: Rc<RefCell<LruState<K, V>>>,
}

/// Trims one cache to half its capacity.
fn reclaim_state<K: Eq + Hash, V>(state: &mut LruState<K, V>) {
  let target = state.cap / 2;
  state.trim_to(target);
}

impl<K: Eq + Hash + 'static, V: 'static> ReclaimHook for LruReclaim<K, V> {
  fn on_reclaim(&self, _now_ns: u64) {
    reclaim_state(&mut self.state.borrow_mut());
  }

  fn has_reclaim(&self) -> bool {
    !self.state.borrow().index.is_empty()
  }
}

/// Fixed-capacity least-recently-used map.
pub struct BoundedLru<K, V> {
  state: Rc<RefCell<LruState<K, V>>>,
  reclaim: Option<ReclaimId>,
}

impl<K, V> BoundedLru<K, V>
where
  K: Eq + Hash + Clone + 'static,
  V: 'static,
{
  /// Creates a cache holding at most `cap` entries.
  pub fn new(cap: usize) -> Result<Self> {
    if cap == 0 || cap >= NIL as usize {
      return Err(Error::Capacity { cap });
    }
    let state: Rc<RefCell<LruState<K, V>>> = Rc::new(RefCell::new(LruState {
      cap,
      slot_li: Slab::with_capacity(cap),
      index: HashMap::with_capacity(cap),
      head: NIL,
      tail: NIL,
    }));
    let reclaim = try_register_reclaim(Rc::new(LruReclaim {
      state: Rc::clone(&state),
    }))
    .ok();
    Ok(Self { state, reclaim })
  }

  /// Capacity in entries.
  #[inline]
  pub fn capacity(&self) -> usize {
    self.state.borrow().cap
  }

  /// Current entry count.
  #[inline]
  pub fn len(&self) -> usize {
    self.state.borrow().index.len()
  }

  /// Whether the cache holds no entry.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.state.borrow().index.is_empty()
  }

  /// Allocated slab slots; never above the capacity.
  #[inline]
  pub fn slot_cnt(&self) -> usize {
    self.state.borrow().slot_li.slot_cnt()
  }

  /// Reads a value and marks it most recently used.
  pub fn get(&self, key: &K) -> Option<V>
  where
    V: Clone,
  {
    let mut state = self.state.borrow_mut();
    let idx = *state.index.get(key)?;
    state.touch(idx);
    state.slot_li.get(idx).map(|slot| slot.value.clone())
  }

  /// Reads a value without changing recency.
  pub fn peek(&self, key: &K) -> Option<V>
  where
    V: Clone,
  {
    let state = self.state.borrow();
    let idx = *state.index.get(key)?;
    state.slot_li.get(idx).map(|slot| slot.value.clone())
  }

  /// Whether the key is resident.
  pub fn contains(&self, key: &K) -> bool {
    self.state.borrow().index.contains_key(key)
  }

  /// Inserts or refreshes one entry and returns the evicted pair, if any.
  pub fn insert(&self, key: K, value: V) -> Option<(K, V)> {
    let mut state = self.state.borrow_mut();
    if let Some(&idx) = state.index.get(&key) {
      if let Some(slot) = state.slot_li.get_mut(idx) {
        let _old = replace(&mut slot.value, value);
      }
      state.touch(idx);
      return None;
    }
    let evicted = if state.index.len() == state.cap {
      state.evict_tail()
    } else {
      None
    };
    let next = state.head;
    let idx = state.slot_li.insert(Slot {
      key: key.clone(),
      value,
      prev: NIL,
      next,
    });
    state.index.insert(key, idx);
    if next == NIL {
      state.tail = idx;
    } else if let Some(slot) = state.slot_li.get_mut(next) {
      slot.prev = idx;
    }
    state.head = idx;
    evicted
  }

  /// Removes one entry and returns its value.
  pub fn remove(&self, key: &K) -> Option<V> {
    let mut state = self.state.borrow_mut();
    let idx = state.index.remove(key)?;
    state.detach(idx);
    state.slot_li.remove(idx).map(|slot| slot.value)
  }

  /// Trims the cache to half its capacity.
  ///
  /// This is the exact work the reclaim hook performs; exposing it lets the
  /// owner reclaim deterministically outside an executor idle tick.
  pub fn reclaim(&self) {
    reclaim_state(&mut self.state.borrow_mut());
  }

  /// Drops every entry while keeping the allocated slot table.
  pub fn clear(&self) {
    let mut state = self.state.borrow_mut();
    state.slot_li.clear();
    state.index.clear();
    state.head = NIL;
    state.tail = NIL;
  }

  /// Visits every resident entry without changing recency.
  pub fn for_each<F: FnMut(&K, &V)>(&self, mut visit: F) {
    let state = self.state.borrow();
    for idx in 0..state.slot_li.slot_cnt() {
      if let Ok(idx) = u32::try_from(idx)
        && let Some(slot) = state.slot_li.get(idx)
      {
        visit(&slot.key, &slot.value);
      }
    }
  }
}

impl<K, V> Drop for BoundedLru<K, V> {
  fn drop(&mut self) {
    if let Some(id) = self.reclaim.take() {
      unregister_reclaim(id);
    }
  }
}

/// Cross-core invalidation payload.
///
/// Every field is a plain integer, so one message is a `Copy` POD that crosses
/// `hio` mesh channels without any allocator or atomic involvement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CatalogInvalidation {
  /// Tenant identifier.
  pub tenant_id: u64,
  /// Database identifier.
  pub db_id: u64,
  /// Schema identifier.
  pub schema_id: u64,
  /// Table identifier.
  pub table_id: u64,
  /// New catalog epoch.
  pub new_epoch: u64,
}

impl CatalogInvalidation {
  /// Object identity this message invalidates.
  #[inline]
  pub fn table_key(self) -> TableKey {
    TableKey {
      tenant_id: self.tenant_id,
      db_id: self.db_id,
      schema_id: self.schema_id,
      table_id: self.table_id,
    }
  }

  /// Builds a message from one changed table.
  #[inline]
  pub fn from_table(key: TableKey, new_epoch: u64) -> Self {
    Self {
      tenant_id: key.tenant_id,
      db_id: key.db_id,
      schema_id: key.schema_id,
      table_id: key.table_id,
      new_epoch,
    }
  }
}

/// Per-core L1 metadata cache.
pub struct CatalogCache {
  entry: BoundedLru<TableKey, TableMeta>,
  epoch_tick: Cell<u64>,
  global_floor: Cell<u64>,
  min_epoch: RefCell<HashMap<TableKey, u64>>,
}

impl CatalogCache {
  /// Creates a cache with the given entry capacity.
  pub fn new(cap: usize) -> Result<Self> {
    Ok(Self {
      entry: BoundedLru::new(cap)?,
      epoch_tick: Cell::new(0),
      global_floor: Cell::new(0),
      min_epoch: RefCell::new(HashMap::new()),
    })
  }

  /// Number of resident tables.
  #[inline]
  pub fn len(&self) -> usize {
    self.entry.len()
  }

  /// Whether no table is resident.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.entry.is_empty()
  }

  /// Capacity in entries.
  #[inline]
  pub fn capacity(&self) -> usize {
    self.entry.capacity()
  }

  /// Reads one table and marks it most recently used.
  #[inline]
  pub fn get(&self, key: TableKey) -> Option<TableMeta> {
    self.entry.get(&key)
  }

  /// Returns the current invalidation watermark observed for `key`.
  #[inline]
  pub fn observed_epoch(&self, key: TableKey) -> u64 {
    self
      .min_epoch
      .borrow()
      .get(&key)
      .copied()
      .unwrap_or(self.global_floor.get())
  }

  /// Inserts or refreshes one table unconditionally.
  pub fn put(&self, meta: TableMeta) -> Option<(TableKey, TableMeta)> {
    let key = TableKey::new(meta.tenant_id, meta.db_id, meta.schema_id, meta.table_id);
    self.entry.insert(key, meta)
  }

  /// Inserts `meta` only when no newer invalidation arrived since `observed`.
  pub fn put_if_fresh(&self, meta: TableMeta, observed: u64) -> bool {
    let key = TableKey::new(meta.tenant_id, meta.db_id, meta.schema_id, meta.table_id);
    let current = self.observed_epoch(key);
    if current != observed {
      return false;
    }
    self.entry.insert(key, meta);
    true
  }

  /// Drops one table.
  #[inline]
  pub fn remove(&self, key: TableKey) -> Option<TableMeta> {
    self.entry.remove(&key)
  }

  /// Applies one cross-core invalidation message.
  ///
  /// Advances the per-key invalidation epoch so an in-flight cache-miss load
  /// that started before invalidation cannot write stale metadata back into L1.
  pub fn apply_invalidation(&mut self, msg: CatalogInvalidation) -> Option<TableMeta> {
    let key = msg.table_key();
    let tick = self.epoch_tick.get().saturating_add(1).max(msg.new_epoch);
    self.epoch_tick.set(tick);
    let max_track = self.entry.capacity().saturating_mul(4).max(1024);
    {
      let mut min_epoch = self.min_epoch.borrow_mut();
      if min_epoch.len() >= max_track {
        self.global_floor.set(tick);
        min_epoch.clear();
      }
      min_epoch.insert(key, tick);
    }
    self.entry.remove(&key)
  }

  /// Trims the cache to half its capacity.
  pub fn reclaim(&self) {
    self.entry.reclaim();
  }

  /// Drops every resident table and advances the invalidation watermark.
  pub fn clear(&self) {
    let tick = self.epoch_tick.get().saturating_add(1);
    self.epoch_tick.set(tick);
    self.global_floor.set(tick);
    self.min_epoch.borrow_mut().clear();
    self.entry.clear();
  }
}

/// CDC meta-stream helper.
///
/// The infra core is the only subscriber and watches the reserved system-table
/// window `[t{1}_r, t{64}_r)`. Every committed event is projected into one
/// `Copy` invalidation message that the mesh broadcasts to SQL worker cores.
pub struct MetaStream;

impl MetaStream {
  /// Observed key range of every system metadata table.
  #[inline]
  pub fn range() -> KeyRange {
    meta_stream_range()
  }

  /// Projects one committed CDC event into an invalidation message.
  ///
  /// Events outside the system metadata window, or rows that are neither
  /// `SYS_META_OBJ` nor `SYS_META_EMBED`, are ignored.
  pub fn invalidation(event: &CdcEvent) -> Option<CatalogInvalidation> {
    if event.key == embed_meta_key() {
      return Some(CatalogInvalidation {
        tenant_id: 0,
        db_id: 0,
        schema_id: 0,
        table_id: 0,
        new_epoch: 0,
      });
    }
    let (tenant_id, db_id, schema_id, table_id) = parse_obj_key(&event.key)?;
    // A delete carries no value; epoch zero still forces the entry out.
    let new_epoch = ObjHeader::decode(&event.value).map_or(0, |header| header.catalog_epoch);
    Some(CatalogInvalidation {
      tenant_id,
      db_id,
      schema_id,
      table_id,
      new_epoch,
    })
  }
}
