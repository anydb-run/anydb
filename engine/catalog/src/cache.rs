//! Per-core bounded LRU metadata cache and cross-core invalidation.
//!
//! The cache is a fixed-capacity intrusive list over `hio_slab::Slab` plus an
//! `ihash` index, so a hit, an insert and an eviction are O(1) and allocate
//! nothing once the capacity is reached. A reclaim hook returns half of the
//! slots when the executor is idle or shutting down. Containers start small and
//! grow lazily up to the configured bound instead of pre-allocating megabytes
//! for an idle core.
//!
//! Invalidation travels as a plain `Copy` POD with no `Arc`, atomic or
//! thread-local storage, which keeps every SQL worker core single-owner.

use std::{
  borrow,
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
  key::{is_meta_key, meta_stream_range, parse_obj_key},
  model::{ObjHeader, TableExtList, TableKey, TableMeta},
};

/// Sentinel of an empty link.
const NIL: u32 = u32::MAX;
/// Smallest container capacity allocated before the cache grows.
const INITIAL_CAP: usize = 64;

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

  /// Releases the backing containers once every entry was evicted.
  fn shrink_if_empty(&mut self) {
    if !self.index.is_empty() {
      return;
    }
    let cap = self.cap.min(INITIAL_CAP);
    self.slot_li = Slab::with_capacity(cap);
    self.index = HashMap::with_capacity(cap);
    self.head = NIL;
    self.tail = NIL;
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
  state.shrink_if_empty();
}

impl<K: Eq + Hash + 'static, V: 'static> ReclaimHook for LruReclaim<K, V> {
  fn on_reclaim(&self, _now_ns: u64) {
    reclaim_state(&mut self.state.borrow_mut());
  }

  fn has_reclaim(&self) -> bool {
    let state = self.state.borrow();
    state.index.len() > state.cap / 2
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
    let initial = cap.min(INITIAL_CAP);
    let state: Rc<RefCell<LruState<K, V>>> = Rc::new(RefCell::new(LruState {
      cap,
      slot_li: Slab::with_capacity(initial),
      index: HashMap::with_capacity(initial),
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
  pub fn get<Q>(&self, key: &Q) -> Option<V>
  where
    K: borrow::Borrow<Q>,
    Q: Eq + Hash + ?Sized,
    V: Clone,
  {
    let mut state = self.state.borrow_mut();
    let idx = *state.index.get(key)?;
    state.touch(idx);
    state.slot_li.get(idx).map(|slot| slot.value.clone())
  }

  /// Reads a value without changing recency.
  pub fn peek<Q>(&self, key: &Q) -> Option<V>
  where
    K: borrow::Borrow<Q>,
    Q: Eq + Hash + ?Sized,
    V: Clone,
  {
    let state = self.state.borrow();
    let idx = *state.index.get(key)?;
    state.slot_li.get(idx).map(|slot| slot.value.clone())
  }

  /// Whether the key is resident.
  pub fn contains<Q>(&self, key: &Q) -> bool
  where
    K: borrow::Borrow<Q>,
    Q: Eq + Hash + ?Sized,
  {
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
  pub fn remove<Q>(&self, key: &Q) -> Option<V>
  where
    K: borrow::Borrow<Q>,
    Q: Eq + Hash + ?Sized,
  {
    let mut state = self.state.borrow_mut();
    let idx = state.index.remove(key)?;
    state.detach(idx);
    state.slot_li.remove(idx).map(|slot| slot.value)
  }

  /// Trims the cache to half its capacity.
  pub fn reclaim(&self) {
    reclaim_state(&mut self.state.borrow_mut());
  }

  /// Drops every entry and releases the backing containers.
  pub fn clear(&self) {
    let mut state = self.state.borrow_mut();
    state.slot_li.clear();
    state.index.clear();
    state.head = NIL;
    state.tail = NIL;
    state.shrink_if_empty();
  }

  /// Visits every resident entry in recency order without changing it.
  pub fn for_each<F: FnMut(&K, &V)>(&self, mut visit: F) {
    let state = self.state.borrow();
    let mut cur = state.head;
    while cur != NIL {
      let Some(slot) = state.slot_li.get(cur) else {
        break;
      };
      visit(&slot.key, &slot.value);
      cur = slot.next;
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

/// One cached table descriptor and its dialect extensions.
#[derive(Debug, Clone, PartialEq)]
pub struct CachedTable {
  /// Core table descriptor.
  pub meta: Rc<TableMeta>,
  /// Optional dialect extension records.
  pub ext_li: TableExtList,
}

impl CachedTable {
  /// Wraps one descriptor and its extensions.
  #[inline]
  pub fn new(meta: TableMeta, ext_li: TableExtList) -> Self {
    Self {
      meta: Rc::new(meta),
      ext_li,
    }
  }
}

/// Cross-core invalidation payload.
///
/// Every field is a plain integer, so one message is a `Copy` POD that crosses
/// `hio` mesh channels without any allocator or atomic involvement. A zero
/// `table_id` means the whole cache must be cleared.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CatalogInvalidation {
  /// Tenant identifier.
  pub tenant_id: u64,
  /// Database identifier.
  pub db_id: u64,
  /// Schema identifier.
  pub schema_id: u64,
  /// Table identifier; zero invalidates everything.
  pub table_id: u64,
  /// Catalog epoch carried by the committed event.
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

  /// Whether this message clears the whole cache.
  #[inline]
  pub fn is_clear_all(self) -> bool {
    self.table_id == 0
  }
}

/// Per-core L1 metadata cache.
pub struct CatalogCache {
  entry: BoundedLru<TableKey, Rc<CachedTable>>,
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
  pub fn get(&self, key: TableKey) -> Option<Rc<TableMeta>> {
    self.entry.get(&key).map(|cached| Rc::clone(&cached.meta))
  }

  /// Reads one cached entry, extension list included, with zero copy.
  #[inline]
  pub fn get_cached(&self, key: TableKey) -> Option<Rc<CachedTable>> {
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
  pub fn put(&self, meta: TableMeta) -> Option<(TableKey, Rc<CachedTable>)> {
    self.put_with_ext(meta, TableExtList::default())
  }

  /// Inserts or refreshes one table with its dialect extensions.
  pub fn put_with_ext(
    &self,
    meta: TableMeta,
    ext_li: TableExtList,
  ) -> Option<(TableKey, Rc<CachedTable>)> {
    let key = TableKey::new(meta.tenant_id, meta.db_id, meta.schema_id, meta.table_id);
    self
      .entry
      .insert(key, Rc::new(CachedTable::new(meta, ext_li)))
  }

  /// Inserts `meta` only when no newer invalidation arrived since `observed`.
  pub fn put_if_fresh(&self, meta: TableMeta, observed: u64) -> bool {
    self.put_with_ext_if_fresh(meta, TableExtList::default(), observed)
  }

  /// Inserts one table and its extensions only when still fresh.
  pub fn put_with_ext_if_fresh(
    &self,
    meta: TableMeta,
    ext_li: TableExtList,
    observed: u64,
  ) -> bool {
    let key = TableKey::new(meta.tenant_id, meta.db_id, meta.schema_id, meta.table_id);
    if self.observed_epoch(key) != observed {
      return false;
    }
    self
      .entry
      .insert(key, Rc::new(CachedTable::new(meta, ext_li)));
    true
  }

  /// Drops one table.
  #[inline]
  pub fn remove(&self, key: TableKey) -> Option<Rc<CachedTable>> {
    self.remove_advancing(key)
  }

  /// Drops one table and advances its invalidation watermark.
  fn remove_advancing(&self, key: TableKey) -> Option<Rc<CachedTable>> {
    let removed = self.entry.remove(&key);
    // Advance even on a miss so an in-flight cache load that observed the old
    // watermark cannot write stale metadata back after the removal.
    self.advance_key(key);
    removed
  }

  /// Advances one key watermark and bounds the tracking map.
  fn advance_key(&self, key: TableKey) {
    let tick = self.epoch_tick.get().saturating_add(1);
    self.epoch_tick.set(tick);
    let max_track = self.entry.capacity().saturating_mul(4).max(1024);
    let mut min_epoch = self.min_epoch.borrow_mut();
    if min_epoch.len() >= max_track {
      self.global_floor.set(tick);
      min_epoch.clear();
    }
    min_epoch.insert(key, tick);
  }

  /// Applies one cross-core invalidation message.
  ///
  /// The local monotonic tick is never mixed with the remote epoch, so a
  /// corrupted `u64::MAX` epoch cannot saturate the fence.
  pub fn apply_invalidation(&self, msg: CatalogInvalidation) -> Option<Rc<CachedTable>> {
    if msg.is_clear_all() {
      self.clear();
      return None;
    }
    let key = msg.table_key();
    let removed = self.entry.remove(&key);
    self.advance_key(key);
    removed
  }

  /// Drops every table of one database and returns the evicted count.
  pub fn remove_db(&self, tenant_id: u64, db_id: u64) -> usize {
    let mut key_li = Vec::new();
    self.entry.for_each(|key, _| {
      if key.tenant_id == tenant_id && key.db_id == db_id {
        key_li.push(*key);
      }
    });
    let mut dropped = 0;
    for key in key_li {
      if self.remove_advancing(key).is_some() {
        dropped += 1;
      }
    }
    dropped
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
/// The infra core is the only subscriber and watches the reserved metadata
/// window. Every committed object event is projected into one `Copy`
/// invalidation message that the mesh broadcasts to SQL worker cores.
pub struct MetaStream;

impl MetaStream {
  /// Observed key range of every system metadata table.
  #[inline]
  pub fn range() -> KeyRange {
    meta_stream_range()
  }

  /// Projects one committed CDC event into an invalidation message.
  ///
  /// Events outside the system metadata window, or rows that are not an object
  /// descriptor, are ignored without allocating.
  pub fn invalidation(event: &CdcEvent) -> Option<CatalogInvalidation> {
    if !is_meta_key(&event.key) {
      return None;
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
