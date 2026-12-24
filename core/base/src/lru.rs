//! Fixed-capacity least-recently-used map with a compact slot table.
//!
//! A `hashbrown::HashTable<u32>` maps each key to one slot index, while the
//! slot table stores the key exactly once next to its value and intrusive
//! recency links. Insert, hit and eviction are O(1) and nothing allocates once
//! the capacity is reached. A borrow-only lookup never clones the key, so the
//! map serves per-core catalog, plan and org caches.
//!
//! The map is single-owner and uses `Rc<RefCell<_>>` so a reclaim hook can
//! trim an idle cache while the owner still borrows it as `&self`.

use core::{
  borrow::Borrow as StdBorrow,
  hash::{Hash, Hasher},
  mem::{replace, take},
};
use std::{cell::RefCell, rc::Rc};

use hashbrown::HashTable;
use hio::{ReclaimId, try_register_reclaim, unregister_reclaim};
use hio_trait::ReclaimHook;
use ihash::IHasher;

use crate::error::{Error, Result};

/// Sentinel of an empty link or free-list end.
const NIL: u32 = u32::MAX;
/// Smallest backing capacity allocated before the map grows.
const INITIAL_CAP: usize = 64;

/// One resident entry or one free slot.
#[derive(Debug)]
enum Slot<K, V> {
  /// Resident key, value and recency links.
  Occupied {
    key: K,
    value: V,
    prev: u32,
    next: u32,
  },
  /// Recycled slot linking the next free slot.
  Vacant { next_free: u32 },
}

impl<K, V> Slot<K, V> {
  /// Borrows the resident value.
  #[inline]
  fn value(&self) -> Option<&V> {
    match self {
      Self::Occupied { value, .. } => Some(value),
      Self::Vacant { .. } => None,
    }
  }

  /// Mutably borrows the resident value.
  #[inline]
  fn value_mut(&mut self) -> Option<&mut V> {
    match self {
      Self::Occupied { value, .. } => Some(value),
      Self::Vacant { .. } => None,
    }
  }

  /// Borrows the resident key.
  #[inline]
  fn key(&self) -> Option<&K> {
    match self {
      Self::Occupied { key, .. } => Some(key),
      Self::Vacant { .. } => None,
    }
  }

  /// Recency links of a resident slot.
  #[inline]
  fn link(&self) -> Option<(u32, u32)> {
    match self {
      Self::Occupied { prev, next, .. } => Some((*prev, *next)),
      Self::Vacant { .. } => None,
    }
  }
}

/// Mutable LRU state shared with the optional reclaim hook.
struct LruState<K, V> {
  cap: usize,
  slot_li: Vec<Slot<K, V>>,
  index: HashTable<u32>,
  head: u32,
  tail: u32,
  free: u32,
}

impl<K, V> LruState<K, V>
where
  K: Hash,
{
  /// Hashes one key through the shared non-cryptographic hasher.
  #[inline]
  fn hash_of<Q: Hash + ?Sized>(key: &Q) -> u64 {
    let mut hasher = IHasher::new();
    key.hash(&mut hasher);
    hasher.finish()
  }

  /// Finds the slot index of one borrowed key.
  #[inline]
  fn find<Q>(&self, key: &Q) -> Option<u32>
  where
    K: StdBorrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    self.find_hashed(key).map(|(idx, _)| idx)
  }

  /// Finds the slot index and precomputed hash of one borrowed key.
  #[inline]
  fn find_hashed<Q>(&self, key: &Q) -> Option<(u32, u64)>
  where
    K: StdBorrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    let hash = Self::hash_of(key);
    let idx = self
      .index
      .find(hash, |&idx| {
        self
          .key_at(idx)
          .is_some_and(|stored| StdBorrow::borrow(stored) == key)
      })
      .copied()?;
    Some((idx, hash))
  }

  /// Borrows the key stored at one slot.
  #[inline]
  fn key_at(&self, idx: u32) -> Option<&K> {
    self.slot_li.get(idx as usize).and_then(Slot::key)
  }

  /// Borrows the value stored at one slot.
  #[inline]
  fn value_at(&self, idx: u32) -> Option<&V> {
    self.slot_li.get(idx as usize).and_then(Slot::value)
  }

  /// Mutably borrows the value stored at one slot.
  #[inline]
  fn value_at_mut(&mut self, idx: u32) -> Option<&mut V> {
    self.slot_li.get_mut(idx as usize).and_then(Slot::value_mut)
  }

  /// Recency links of one resident slot.
  #[inline]
  fn link_at(&self, idx: u32) -> Option<(u32, u32)> {
    self.slot_li.get(idx as usize).and_then(Slot::link)
  }

  /// Inserts one slot index into the key index.
  #[inline]
  fn index_insert(&mut self, hash: u64, idx: u32) {
    let slot_li = &self.slot_li;
    self.index.insert_unique(hash, idx, |&item| {
      slot_li
        .get(item as usize)
        .and_then(Slot::key)
        .map_or(0, |key| Self::hash_of(key))
    });
  }

  /// Removes one slot index from the key index.
  #[inline]
  fn index_remove(&mut self, hash: u64, idx: u32) {
    if let Ok(entry) = self.index.find_entry(hash, |&item| item == idx) {
      entry.remove();
    }
  }

  /// Links one resident slot at the head of the recency list.
  fn push_front(&mut self, idx: u32) {
    let next = self.head;
    if let Some(Slot::Occupied {
      prev,
      next: slot_next,
      ..
    }) = self.slot_li.get_mut(idx as usize)
    {
      *prev = NIL;
      *slot_next = next;
    }
    if next == NIL {
      self.tail = idx;
    } else if let Some(Slot::Occupied { prev, .. }) = self.slot_li.get_mut(next as usize) {
      *prev = idx;
    }
    self.head = idx;
  }

  /// Moves one slot to the head of the recency list.
  fn touch(&mut self, idx: u32) {
    if self.head == idx {
      return;
    }
    self.unlink(idx);
    self.push_front(idx);
  }

  /// Unlinks one slot from the recency list.
  fn unlink(&mut self, idx: u32) {
    let Some((prev, next)) = self.link_at(idx) else {
      return;
    };
    if prev == NIL {
      self.head = next;
    } else if let Some(Slot::Occupied {
      next: prev_next, ..
    }) = self.slot_li.get_mut(prev as usize)
    {
      *prev_next = next;
    }
    if next == NIL {
      self.tail = prev;
    } else if let Some(Slot::Occupied {
      prev: next_prev, ..
    }) = self.slot_li.get_mut(next as usize)
    {
      *next_prev = prev;
    }
    if let Some(Slot::Occupied { prev, next, .. }) = self.slot_li.get_mut(idx as usize) {
      *prev = NIL;
      *next = NIL;
    }
  }

  /// Allocates one slot index from the free list or the table tail.
  fn alloc_slot(&mut self) -> u32 {
    if self.free != NIL {
      let idx = self.free;
      self.free = match self.slot_li.get(idx as usize) {
        Some(Slot::Vacant { next_free }) => *next_free,
        _ => NIL,
      };
      return idx;
    }
    let idx = self.slot_li.len() as u32;
    self.slot_li.push(Slot::Vacant { next_free: NIL });
    idx
  }

  /// Releases one slot back to the free list.
  fn release_slot(&mut self, idx: u32) {
    let next_free = self.free;
    if let Some(dst) = self.slot_li.get_mut(idx as usize) {
      *dst = Slot::Vacant { next_free };
    }
    self.free = idx;
  }

  /// Takes one resident slot out of the table.
  fn take_occupied(&mut self, idx: u32) -> Option<(K, V)> {
    let stored = self.slot_li.get_mut(idx as usize)?;
    let slot = replace(stored, Slot::Vacant { next_free: NIL });
    match slot {
      Slot::Occupied { key, value, .. } => Some((key, value)),
      Slot::Vacant { .. } => None,
    }
  }

  /// Removes the least recently used entry.
  #[inline]
  fn evict_tail(&mut self) -> Option<(K, V)> {
    self.remove_at(self.tail)
  }

  /// Removes the resident slot at `idx` and returns its key/value pair.
  fn remove_at(&mut self, idx: u32) -> Option<(K, V)> {
    let key_hash = self.key_at(idx).map(Self::hash_of)?;
    self.remove_at_hashed(idx, key_hash)
  }

  /// Removes slot `idx` with its already computed key hash.
  fn remove_at_hashed(&mut self, idx: u32, key_hash: u64) -> Option<(K, V)> {
    self.unlink(idx);
    self.index_remove(key_hash, idx);
    let pair = self.take_occupied(idx)?;
    self.release_slot(idx);
    Some(pair)
  }

  /// Removes one borrowed key with a single index lookup.
  fn remove_key<Q>(&mut self, key: &Q) -> Option<(K, V)>
  where
    K: StdBorrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    let hash = Self::hash_of(key);
    // Borrow the slots separately so the predicate and the table entry borrow
    // disjoint fields of the state.
    let slot_li = &self.slot_li;
    let entry = match self.index.find_entry(hash, |&idx| {
      slot_li
        .get(idx as usize)
        .and_then(Slot::key)
        .is_some_and(|stored| StdBorrow::borrow(stored) == key)
    }) {
      Ok(entry) => entry,
      Err(_) => return None,
    };
    let (idx, _) = entry.remove();
    self.unlink(idx);
    let pair = self.take_occupied(idx)?;
    self.release_slot(idx);
    Some(pair)
  }

  /// Releases every backing container once no entry remains.
  fn shrink_if_empty(&mut self) {
    if !self.index.is_empty() {
      return;
    }
    let cap = self.cap.min(INITIAL_CAP);
    self.slot_li = Vec::with_capacity(cap);
    self.index = HashTable::with_capacity(cap);
    self.head = NIL;
    self.tail = NIL;
    self.free = NIL;
  }

  /// Evicts one least-recently-used pair while more than `target` remain.
  ///
  /// Returning the pair keeps its destructor out of the borrow, so a reclaim
  /// hook can drop it after releasing the `RefMut`.
  #[inline]
  fn evict_above(&mut self, target: usize) -> Option<(K, V)> {
    if self.index.len() <= target {
      return None;
    }
    self.evict_tail()
  }
}

/// Reclaim hook that trims an idle cache to half its capacity.
struct LruReclaim<K, V> {
  state: Rc<RefCell<LruState<K, V>>>,
}

impl<K: Hash + 'static, V: 'static> ReclaimHook for LruReclaim<K, V> {
  fn on_reclaim(&self, _now_ns: u64) {
    let target = RefCell::borrow(&self.state).cap / 2;
    loop {
      // Drop the evicted pair only after the borrow is released, so a value
      // destructor that touches the map cannot re-enter a live `RefMut`.
      let pair = RefCell::borrow_mut(&self.state).evict_above(target);
      match pair {
        Some(pair) => drop(pair),
        None => break,
      }
    }
    RefCell::borrow_mut(&self.state).shrink_if_empty();
  }

  fn has_reclaim(&self) -> bool {
    let state = RefCell::borrow(&self.state);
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
  K: Eq + Hash + 'static,
  V: 'static,
{
  /// Creates a map holding at most `cap` entries without a reclaim hook.
  pub fn new(cap: usize) -> Result<Self> {
    Self::build(cap, false)
  }

  /// Creates a map after clamping `cap` into the addressable range.
  ///
  /// Use this only for an internally derived capacity that must never fail;
  /// externally supplied limits go through [`Self::new`] instead.
  #[must_use]
  pub fn with_capacity_clamped(cap: usize) -> Self {
    let cap = cap.clamp(1, NIL as usize - 1);
    Self {
      state: Self::state(cap),
      reclaim: None,
    }
  }

  /// Creates a map that also registers an idle reclaim hook.
  ///
  /// A core without a running executor has no reclaim registry; the map still
  /// works and [`Self::reclaim`] remains available to the owner.
  pub fn with_reclaim(cap: usize) -> Result<Self> {
    Self::build(cap, true)
  }

  /// Creates a map whose capacity is validated at compile time.
  ///
  /// A zero or unaddressable capacity fails the build instead of returning an
  /// error at run time, so a constant-capacity caller never branches.
  #[must_use]
  pub fn with_const_cap<const CAP: usize>() -> Self {
    const {
      assert!(CAP > 0 && CAP < NIL as usize);
    }
    Self {
      state: Self::state(CAP),
      reclaim: None,
    }
  }

  fn build(cap: usize, hook: bool) -> Result<Self> {
    if cap == 0 || cap >= NIL as usize {
      return Err(Error::LimitExceeded("lru capacity"));
    }
    let mut map = Self {
      state: Self::state(cap),
      reclaim: None,
    };
    if hook {
      let _ = map.ensure_reclaim()?;
    }
    Ok(map)
  }

  /// Registers the idle reclaim hook on the active `hio` executor if not yet registered.
  ///
  /// Returns `Ok(true)` once registered, `Ok(false)` when called outside a reactor.
  pub fn ensure_reclaim(&mut self) -> Result<bool> {
    if self.reclaim.is_some() {
      return Ok(true);
    }
    // A bare core has no reclaim registry, so registration reports
    // `NoExecutor`; the map still works and the owner can call `reclaim`.
    // Any other failure is a real executor error and must surface.
    match try_register_reclaim(Rc::new(LruReclaim {
      state: Rc::clone(&self.state),
    })) {
      Ok(id) => {
        self.reclaim = Some(id);
        Ok(true)
      }
      Err(_) if hio::try_current_driver().is_none() => Ok(false),
      Err(err) => Err(Error::Io(err.into())),
    }
  }

  /// Allocates the shared state of one map holding at most `cap` entries.
  fn state(cap: usize) -> Rc<RefCell<LruState<K, V>>> {
    let initial = cap.min(INITIAL_CAP);
    Rc::new(RefCell::new(LruState {
      cap,
      slot_li: Vec::with_capacity(initial),
      index: HashTable::with_capacity(initial),
      head: NIL,
      tail: NIL,
      free: NIL,
    }))
  }

  /// Capacity in entries.
  #[inline]
  pub fn capacity(&self) -> usize {
    RefCell::borrow(&self.state).cap
  }

  /// Current entry count.
  #[inline]
  pub fn len(&self) -> usize {
    RefCell::borrow(&self.state).index.len()
  }

  /// Whether the map holds no entry.
  #[inline]
  pub fn is_empty(&self) -> bool {
    RefCell::borrow(&self.state).index.is_empty()
  }

  /// Allocated slot count; never above the capacity.
  #[inline]
  pub fn slot_cnt(&self) -> usize {
    RefCell::borrow(&self.state).slot_li.len()
  }

  /// Whether a reclaim pass could release at least one entry.
  #[inline]
  pub fn needs_reclaim(&self) -> bool {
    let state = RefCell::borrow(&self.state);
    state.index.len() > state.cap / 2
  }

  /// Reads one value and marks it most recently used.
  pub fn get<Q>(&self, key: &Q) -> Option<V>
  where
    K: StdBorrow<Q>,
    Q: Hash + Eq + ?Sized,
    V: Clone,
  {
    let mut state = RefCell::borrow_mut(&self.state);
    let idx = state.find(key)?;
    state.touch(idx);
    state.value_at(idx).cloned()
  }

  /// Reads one value without changing recency.
  pub fn peek<Q>(&self, key: &Q) -> Option<V>
  where
    K: StdBorrow<Q>,
    Q: Hash + Eq + ?Sized,
    V: Clone,
  {
    let state = RefCell::borrow(&self.state);
    let idx = state.find(key)?;
    state.value_at(idx).cloned()
  }

  /// Mutably borrows one value and marks it most recently used.
  pub fn with_mut<Q, R>(&self, key: &Q, visit: impl FnOnce(&mut V) -> R) -> Option<R>
  where
    K: StdBorrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    let mut state = RefCell::borrow_mut(&self.state);
    let idx = state.find(key)?;
    state.touch(idx);
    state.value_at_mut(idx).map(visit)
  }

  /// Applies one in-place update and marks the entry most recently used.
  ///
  /// Returns `false` when the key is not resident.
  pub fn update<Q>(&self, key: &Q, visit: impl FnOnce(&mut V)) -> bool
  where
    K: StdBorrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    let mut state = RefCell::borrow_mut(&self.state);
    let Some(idx) = state.find(key) else {
      return false;
    };
    state.touch(idx);
    if let Some(value) = state.value_at_mut(idx) {
      visit(value);
      return true;
    }
    false
  }

  /// Whether the key is resident.
  pub fn contains<Q>(&self, key: &Q) -> bool
  where
    K: StdBorrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    RefCell::borrow(&self.state).find(key).is_some()
  }

  /// Hashes one key with the same hasher the map uses.
  ///
  /// A caller that already holds a key hash can combine it with
  /// [`Self::probe_hashed`] to test an equivalence predicate without hashing
  /// the key again.
  #[inline]
  pub fn hash_key<Q: Hash + ?Sized>(key: &Q) -> u64 {
    LruState::<K, V>::hash_of(key)
  }

  /// Probes one entry by a precomputed hash and key predicate without hashing
  /// or allocating, then visits its value in place.
  ///
  /// The predicate must accept exactly the stored key the external hash
  /// describes. The probe does not change recency.
  pub fn probe_hashed<R>(
    &self,
    hash: u64,
    mut eq: impl FnMut(&K) -> bool,
    visit: impl FnOnce(&V) -> R,
  ) -> Option<R> {
    let state = RefCell::borrow(&self.state);
    let idx = state
      .index
      .find(hash, |&idx| state.key_at(idx).is_some_and(&mut eq))
      .copied()?;
    state.value_at(idx).map(visit)
  }

  /// Probes one entry by a precomputed hash and key predicate, marks it most
  /// recently used and visits its value in place.
  ///
  /// This is the recency-refreshing counterpart of [`Self::probe_hashed`] for
  /// keys that only exist in borrowed form and cannot go through [`Self::get`].
  pub fn touch_hashed<R>(
    &self,
    hash: u64,
    mut eq: impl FnMut(&K) -> bool,
    visit: impl FnOnce(&V) -> R,
  ) -> Option<R> {
    let mut state = RefCell::borrow_mut(&self.state);
    let idx = state
      .index
      .find(hash, |&idx| state.key_at(idx).is_some_and(&mut eq))
      .copied()?;
    state.touch(idx);
    state.value_at(idx).map(visit)
  }

  /// Removes the least recently used entry and returns its pair.
  ///
  /// The pair leaves the map instead of being dropped in place, so a caller
  /// can run value destructors after the state borrow is released.
  pub fn pop_tail(&self) -> Option<(K, V)> {
    let pair = RefCell::borrow_mut(&self.state).evict_tail();
    if pair.is_some() {
      RefCell::borrow_mut(&self.state).shrink_if_empty();
    }
    pair
  }

  /// Inserts or refreshes one entry and returns the evicted pair, if any.
  pub fn insert(&self, key: K, value: V) -> Option<(K, V)> {
    let mut state = RefCell::borrow_mut(&self.state);
    let hash = LruState::<K, V>::hash_of(&key);
    if let Some(idx) = state
      .index
      .find(hash, |&idx| {
        state.key_at(idx).is_some_and(|stored| stored == &key)
      })
      .copied()
    {
      let old_value = state.value_at_mut(idx).map(|slot| replace(slot, value));
      state.touch(idx);
      // Release the mutable borrow before the replaced value is dropped: its
      // destructor may re-enter this map.
      drop(state);
      let _ = old_value;
      return None;
    }
    let evicted_pair = if state.index.len() == state.cap {
      state.evict_tail()
    } else {
      None
    };
    let idx = state.alloc_slot();
    if let Some(slot) = state.slot_li.get_mut(idx as usize) {
      *slot = Slot::Occupied {
        key,
        value,
        prev: NIL,
        next: NIL,
      };
    }
    state.index_insert(hash, idx);
    state.push_front(idx);
    evicted_pair
  }

  /// Removes one entry and returns its value.
  pub fn remove<Q>(&self, key: &Q) -> Option<V>
  where
    K: StdBorrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    let removed = {
      let mut state = RefCell::borrow_mut(&self.state);
      state.remove_key(key)
    };
    let (stored_key, value) = removed?;
    // The stored key may own a handle whose destructor re-enters the map, so
    // drop it after the borrow is released.
    let _ = stored_key;
    Some(value)
  }

  /// Trims the map to half its capacity and returns the evicted entries.
  ///
  /// Evicted pairs are collected into the returned vector, so no value
  /// destructor runs while the state borrow is held.
  pub fn reclaim(&self) -> Vec<(K, V)> {
    let target = RefCell::borrow(&self.state).cap / 2;
    let mut evicted_li = Vec::new();
    loop {
      let pair = RefCell::borrow_mut(&self.state).evict_above(target);
      match pair {
        Some(pair) => evicted_li.push(pair),
        None => break,
      }
    }
    RefCell::borrow_mut(&self.state).shrink_if_empty();
    evicted_li
  }

  /// Drops every entry and releases the backing containers.
  pub fn clear(&self) {
    let old_slot_li = {
      let mut state = RefCell::borrow_mut(&self.state);
      let old_slot_li = take(&mut state.slot_li);
      state.index.clear();
      state.head = NIL;
      state.tail = NIL;
      state.free = NIL;
      state.shrink_if_empty();
      old_slot_li
    };
    // Key/value destructors may re-enter the map, so drop them after the
    // mutable borrow is released.
    let _ = old_slot_li;
  }

  /// Visits every resident entry in recency order without changing it.
  pub fn for_each<F: FnMut(&K, &V)>(&self, mut visit: F) {
    let state = RefCell::borrow(&self.state);
    let mut cur = state.head;
    while cur != NIL {
      let Some(Slot::Occupied {
        key, value, next, ..
      }) = state.slot_li.get(cur as usize)
      else {
        break;
      };
      visit(key, value);
      cur = *next;
    }
  }

  /// Removes every entry matching `pred` and returns the removed pairs.
  pub fn remove_where<F: FnMut(&K, &V) -> bool>(&self, mut pred: F) -> Vec<(K, V)> {
    let mut state = RefCell::borrow_mut(&self.state);
    let mut removed_idx_li = Vec::new();
    let mut cur = state.head;
    while cur != NIL {
      let Some(Slot::Occupied {
        key, value, next, ..
      }) = state.slot_li.get(cur as usize)
      else {
        break;
      };
      if pred(key, value) {
        removed_idx_li.push(cur);
      }
      cur = *next;
    }
    let mut out = Vec::with_capacity(removed_idx_li.len());
    for idx in removed_idx_li {
      if let Some(pair) = state.remove_at(idx) {
        out.push(pair);
      }
    }
    state.shrink_if_empty();
    out
  }
}

impl<K, V> Drop for BoundedLru<K, V> {
  fn drop(&mut self) {
    if let Some(id) = self.reclaim.take() {
      unregister_reclaim(id);
    }
  }
}
