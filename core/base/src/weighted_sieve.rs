//! Dual-limit (entry count + byte weight) SIEVE cache with a compact slot table.
//!
//! A `hashbrown::HashTable<u32>` maps each key to one slot index, while the
//! slot table stores the key, value, byte weight, visited bit and FIFO links.
//! Hits only set `visited = true` with zero list churn, making the cache
//! scan-resistant and O(1) on reads. Eviction advances a hand pointer from the
//! oldest slot toward the head, giving each visited entry a second chance and
//! maintaining `len <= max_entries` and `size_bytes <= max_bytes` strictly.
//!
//! The container is single-owner and uses `Rc<RefCell<_>>` so an idle reclaim
//! hook can trim it while the owner still holds `&self`. Evicted pairs are
//! returned or dropped only after releasing `RefMut`, preventing re-entrancy
//! panics when a destructor touches the cache.

use core::{
  borrow::Borrow as StdBorrow,
  hash::{Hash, Hasher},
  mem::{replace, take},
};
use std::{cell::RefCell, rc::Rc};

use hashbrown::HashTable;
use hio::{ReclaimId, r#trait::ReclaimHook, try_register_reclaim, unregister_reclaim};
use ihash::IHasher;

use crate::error::{Error, Result};

/// Sentinel of an empty link or free-list end.
const NIL: u32 = u32::MAX;
/// Smallest backing capacity allocated before the table grows.
const INITIAL_CAP: usize = 64;

/// One resident entry or one recycled free slot.
#[derive(Debug)]
enum Slot<K, V> {
  /// Resident key, value, byte weight, visited bit and FIFO links.
  Occupied {
    key: K,
    value: V,
    weight: usize,
    visited: bool,
    prev: u32,
    next: u32,
  },
  /// Recycled slot linked onto the free list.
  Vacant { next_free: u32 },
}

impl<K, V> Slot<K, V> {
  #[inline]
  fn key(&self) -> Option<&K> {
    match self {
      Self::Occupied { key, .. } => Some(key),
      Self::Vacant { .. } => None,
    }
  }

  #[inline]
  fn value(&self) -> Option<&V> {
    match self {
      Self::Occupied { value, .. } => Some(value),
      Self::Vacant { .. } => None,
    }
  }

  #[inline]
  fn value_mut(&mut self) -> Option<&mut V> {
    match self {
      Self::Occupied { value, .. } => Some(value),
      Self::Vacant { .. } => None,
    }
  }

  #[inline]
  fn weight(&self) -> usize {
    match self {
      Self::Occupied { weight, .. } => *weight,
      Self::Vacant { .. } => 0,
    }
  }

  #[inline]
  fn link(&self) -> Option<(u32, u32)> {
    match self {
      Self::Occupied { prev, next, .. } => Some((*prev, *next)),
      Self::Vacant { .. } => None,
    }
  }
}

/// Mutable SIEVE state shared with the optional reclaim hook.
struct SieveState<K, V> {
  max_entries: usize,
  max_bytes: usize,
  size_bytes: usize,
  slot_li: Vec<Slot<K, V>>,
  index: HashTable<u32>,
  /// Most recently inserted slot (FIFO head).
  head: u32,
  /// Oldest inserted slot (FIFO tail).
  tail: u32,
  /// Eviction scan cursor moving from `tail` toward `head` via `prev`.
  hand: u32,
  free: u32,
}

impl<K, V> SieveState<K, V>
where
  K: Hash,
{
  #[inline]
  fn hash_of<Q: Hash + ?Sized>(key: &Q) -> u64 {
    let mut hasher = IHasher::new();
    key.hash(&mut hasher);
    hasher.finish()
  }

  #[inline]
  fn find<Q>(&self, key: &Q) -> Option<u32>
  where
    K: StdBorrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    let hash = Self::hash_of(key);
    self
      .index
      .find(hash, |&idx| {
        self
          .key_at(idx)
          .is_some_and(|stored| StdBorrow::borrow(stored) == key)
      })
      .copied()
  }

  #[inline]
  fn key_at(&self, idx: u32) -> Option<&K> {
    self.slot_li.get(idx as usize).and_then(Slot::key)
  }

  #[inline]
  fn value_at(&self, idx: u32) -> Option<&V> {
    self.slot_li.get(idx as usize).and_then(Slot::value)
  }

  #[inline]
  fn value_at_mut(&mut self, idx: u32) -> Option<&mut V> {
    self.slot_li.get_mut(idx as usize).and_then(Slot::value_mut)
  }

  #[inline]
  fn link_at(&self, idx: u32) -> Option<(u32, u32)> {
    self.slot_li.get(idx as usize).and_then(Slot::link)
  }

  #[inline]
  fn mark_visited(&mut self, idx: u32) {
    if let Some(Slot::Occupied { visited, .. }) = self.slot_li.get_mut(idx as usize) {
      *visited = true;
    }
  }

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

  #[inline]
  fn index_remove(&mut self, hash: u64, idx: u32) {
    if let Ok(entry) = self.index.find_entry(hash, |&item| item == idx) {
      entry.remove();
    }
  }

  /// Inserts `idx` at the FIFO head (newest position).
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

  /// Unlinks `idx` from the FIFO queue, advancing `hand` if it points at `idx`.
  fn unlink(&mut self, idx: u32) {
    let Some((prev, next)) = self.link_at(idx) else {
      return;
    };
    if self.hand == idx {
      self.hand = prev;
    }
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

  fn release_slot(&mut self, idx: u32) {
    let next_free = self.free;
    if let Some(dst) = self.slot_li.get_mut(idx as usize) {
      *dst = Slot::Vacant { next_free };
    }
    self.free = idx;
  }

  fn take_occupied(&mut self, idx: u32) -> Option<(K, V, usize)> {
    let stored = self.slot_li.get_mut(idx as usize)?;
    let slot = replace(stored, Slot::Vacant { next_free: NIL });
    match slot {
      Slot::Occupied {
        key, value, weight, ..
      } => Some((key, value, weight)),
      Slot::Vacant { .. } => None,
    }
  }

  fn remove_at(&mut self, idx: u32) -> Option<(K, V)> {
    let key_hash = self.key_at(idx).map(Self::hash_of)?;
    self.unlink(idx);
    self.index_remove(key_hash, idx);
    let (key, value, weight) = self.take_occupied(idx)?;
    self.size_bytes = self.size_bytes.saturating_sub(weight);
    self.release_slot(idx);
    Some((key, value))
  }

  fn remove_key<Q>(&mut self, key: &Q) -> Option<(K, V)>
  where
    K: StdBorrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    let hash = Self::hash_of(key);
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
    let (stored_key, value, weight) = self.take_occupied(idx)?;
    self.size_bytes = self.size_bytes.saturating_sub(weight);
    self.release_slot(idx);
    Some((stored_key, value))
  }

  /// Selects and removes one SIEVE victim, optionally skipping `exclude`.
  fn evict_one(&mut self, exclude: Option<u32>) -> Option<(K, V)> {
    let len = self.index.len();
    if len == 0 || (len == 1 && exclude.is_some()) {
      return None;
    }
    let max_step = len.saturating_mul(2).saturating_add(2);
    for _ in 0..max_step {
      if self.hand == NIL {
        self.hand = self.tail;
      }
      let cur = self.hand;
      if cur == NIL {
        return None;
      }
      let Some((prev, is_visited)) = self.slot_li.get(cur as usize).and_then(|slot| match slot {
        Slot::Occupied { prev, visited, .. } => Some((*prev, *visited)),
        Slot::Vacant { .. } => None,
      }) else {
        self.hand = self.tail;
        return None;
      };
      if exclude == Some(cur) {
        self.hand = prev;
        continue;
      }
      if is_visited {
        if let Some(Slot::Occupied { visited, .. }) = self.slot_li.get_mut(cur as usize) {
          *visited = false;
        }
        self.hand = prev;
        continue;
      }
      self.hand = prev;
      return self.remove_at(cur);
    }
    None
  }

  fn evict_above(&mut self, target_entries: usize, target_bytes: usize) -> Option<(K, V)> {
    if self.index.len() <= target_entries && self.size_bytes <= target_bytes {
      return None;
    }
    self.evict_one(None)
  }

  fn shrink_if_empty(&mut self) {
    if !self.index.is_empty() {
      return;
    }
    let cap = self.max_entries.min(INITIAL_CAP);
    self.slot_li = Vec::with_capacity(cap);
    self.index = HashTable::with_capacity(cap);
    self.size_bytes = 0;
    self.head = NIL;
    self.tail = NIL;
    self.hand = NIL;
    self.free = NIL;
  }
}

/// Idle reclaim hook trimming the cache to half of both entry and byte caps.
struct SieveReclaim<K, V> {
  state: Rc<RefCell<SieveState<K, V>>>,
}

impl<K: Hash + 'static, V: 'static> ReclaimHook for SieveReclaim<K, V> {
  fn on_reclaim(&self, _now_ns: u64) {
    let (target_entries, target_bytes) = {
      let state = RefCell::borrow(&self.state);
      (state.max_entries / 2, state.max_bytes / 2)
    };
    loop {
      let pair = RefCell::borrow_mut(&self.state).evict_above(target_entries, target_bytes);
      match pair {
        Some(pair) => drop(pair),
        None => break,
      }
    }
    RefCell::borrow_mut(&self.state).shrink_if_empty();
  }

  fn has_reclaim(&self) -> bool {
    let state = RefCell::borrow(&self.state);
    state.index.len() > state.max_entries / 2 || state.size_bytes > state.max_bytes / 2
  }
}

/// Dual-limit (entry count + byte weight) SIEVE cache.
pub struct WeightedSieve<K, V> {
  state: Rc<RefCell<SieveState<K, V>>>,
  reclaim: Option<ReclaimId>,
}

impl<K, V> WeightedSieve<K, V>
where
  K: Eq + Hash + 'static,
  V: 'static,
{
  /// Creates a cache bounded by `max_entries` and `max_bytes` without a reclaim hook.
  pub fn new(max_entries: usize, max_bytes: usize) -> Result<Self> {
    Self::build(max_entries, max_bytes, false)
  }

  /// Creates a byte-bounded cache using the maximum addressable entry limit.
  pub fn with_bytes(max_bytes: usize) -> Result<Self> {
    Self::build(NIL as usize - 1, max_bytes, false)
  }

  /// Creates a cache after clamping limits into the addressable range.
  #[must_use]
  pub fn with_limits_clamped(max_entries: usize, max_bytes: usize) -> Self {
    let max_entries = max_entries.clamp(1, NIL as usize - 1);
    let max_bytes = max_bytes.max(1);
    Self {
      state: Self::state(max_entries, max_bytes),
      reclaim: None,
    }
  }

  /// Creates a cache that registers an idle reclaim hook with the current reactor.
  pub fn with_reclaim(max_entries: usize, max_bytes: usize) -> Result<Self> {
    Self::build(max_entries, max_bytes, true)
  }

  fn build(max_entries: usize, max_bytes: usize, hook: bool) -> Result<Self> {
    if max_entries == 0 || max_entries >= NIL as usize || max_bytes == 0 {
      return Err(Error::LimitExceeded("weighted sieve capacity"));
    }
    let state = Self::state(max_entries, max_bytes);
    let reclaim = if hook {
      match try_register_reclaim(Rc::new(SieveReclaim {
        state: Rc::clone(&state),
      })) {
        Ok(id) => Some(id),
        Err(_) if hio::try_current_driver().is_none() => None,
        Err(err) => return Err(Error::Io(err.into())),
      }
    } else {
      None
    };
    Ok(Self { state, reclaim })
  }

  fn state(max_entries: usize, max_bytes: usize) -> Rc<RefCell<SieveState<K, V>>> {
    let initial = max_entries.min(INITIAL_CAP);
    Rc::new(RefCell::new(SieveState {
      max_entries,
      max_bytes,
      size_bytes: 0,
      slot_li: Vec::with_capacity(initial),
      index: HashTable::with_capacity(initial),
      head: NIL,
      tail: NIL,
      hand: NIL,
      free: NIL,
    }))
  }

  /// Entry capacity limit.
  #[inline]
  pub fn capacity(&self) -> usize {
    RefCell::borrow(&self.state).max_entries
  }

  /// Byte capacity limit.
  #[inline]
  pub fn max_bytes(&self) -> usize {
    RefCell::borrow(&self.state).max_bytes
  }

  /// Total byte weight currently resident.
  #[inline]
  pub fn size_bytes(&self) -> usize {
    RefCell::borrow(&self.state).size_bytes
  }

  /// Current entry count.
  #[inline]
  pub fn len(&self) -> usize {
    RefCell::borrow(&self.state).index.len()
  }

  /// Whether the cache is empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    RefCell::borrow(&self.state).index.is_empty()
  }

  /// Whether an idle reclaim pass would evict at least one entry.
  #[inline]
  pub fn needs_reclaim(&self) -> bool {
    let state = RefCell::borrow(&self.state);
    state.index.len() > state.max_entries / 2 || state.size_bytes > state.max_bytes / 2
  }

  /// Reads one value and marks it visited.
  pub fn get<Q>(&self, key: &Q) -> Option<V>
  where
    K: StdBorrow<Q>,
    Q: Hash + Eq + ?Sized,
    V: Clone,
  {
    let mut state = RefCell::borrow_mut(&self.state);
    let idx = state.find(key)?;
    state.mark_visited(idx);
    state.value_at(idx).cloned()
  }

  /// Reads one value without changing its visited bit.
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

  /// Returns whether `key` is resident without touching its visited bit.
  pub fn contains<Q>(&self, key: &Q) -> bool
  where
    K: StdBorrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    RefCell::borrow(&self.state).find(key).is_some()
  }

  /// Returns the recorded byte weight of `key`, if resident.
  pub fn weight_of<Q>(&self, key: &Q) -> Option<usize>
  where
    K: StdBorrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    let state = RefCell::borrow(&self.state);
    let idx = state.find(key)?;
    state.slot_li.get(idx as usize).map(Slot::weight)
  }

  /// Mutably visits one resident value and marks it visited.
  pub fn with_mut<Q, R>(&self, key: &Q, visit: impl FnOnce(&mut V) -> R) -> Option<R>
  where
    K: StdBorrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    let mut state = RefCell::borrow_mut(&self.state);
    let idx = state.find(key)?;
    state.mark_visited(idx);
    state.value_at_mut(idx).map(visit)
  }

  /// Hashes one key with the same hasher used internally.
  #[inline]
  pub fn hash_key<Q: Hash + ?Sized>(key: &Q) -> u64 {
    SieveState::<K, V>::hash_of(key)
  }

  /// Probes one entry by precomputed hash without modifying its visited bit.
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

  /// Probes one entry by precomputed hash, marks it visited, and visits its value.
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
    state.mark_visited(idx);
    state.value_at(idx).map(visit)
  }

  /// Inserts or replaces an entry with the given byte `weight`.
  ///
  /// Returns every evicted `(key, value)` pair so destructors run only after
  /// releasing the internal borrow. If `weight > max_bytes`, any previous entry
  /// for `key` is removed and the oversized entry is rejected without disturbing
  /// other resident entries, keeping `size_bytes <= max_bytes` invariant.
  pub fn insert(&self, key: K, value: V, weight: usize) -> Vec<(K, V)> {
    let mut evicted_li = Vec::new();
    let old_value = {
      let mut state = RefCell::borrow_mut(&self.state);
      if weight > state.max_bytes {
        if let Some(old_pair) = state.remove_key(&key) {
          evicted_li.push(old_pair);
        }
        evicted_li.push((key, value));
        state.shrink_if_empty();
        return evicted_li;
      }
      let hash = SieveState::<K, V>::hash_of(&key);
      if let Some(idx) = state
        .index
        .find(hash, |&idx| {
          state.key_at(idx).is_some_and(|stored| stored == &key)
        })
        .copied()
      {
        let mut prev_val = None;
        if let Some(Slot::Occupied {
          value: slot_val,
          weight: slot_weight,
          visited,
          ..
        }) = state.slot_li.get_mut(idx as usize)
        {
          let old_w = replace(slot_weight, weight);
          *visited = true;
          prev_val = Some(replace(slot_val, value));
          state.size_bytes = state
            .size_bytes
            .saturating_sub(old_w)
            .saturating_add(weight);
        }
        while state.size_bytes > state.max_bytes || state.index.len() > state.max_entries {
          match state.evict_one(Some(idx)) {
            Some(pair) => evicted_li.push(pair),
            None => break,
          }
        }
        prev_val
      } else {
        let max_size_before = state.max_bytes.saturating_sub(weight);
        while state.index.len() >= state.max_entries || state.size_bytes > max_size_before {
          match state.evict_one(None) {
            Some(pair) => evicted_li.push(pair),
            None => break,
          }
        }
        let idx = state.alloc_slot();
        if let Some(slot) = state.slot_li.get_mut(idx as usize) {
          *slot = Slot::Occupied {
            key,
            value,
            weight,
            visited: false,
            prev: NIL,
            next: NIL,
          };
        }
        state.index_insert(hash, idx);
        state.push_front(idx);
        state.size_bytes = state.size_bytes.saturating_add(weight);
        None
      }
    };
    drop(old_value);
    evicted_li
  }

  /// Removes one entry and returns its value.
  pub fn remove<Q>(&self, key: &Q) -> Option<V>
  where
    K: StdBorrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    let removed = {
      let mut state = RefCell::borrow_mut(&self.state);
      let out = state.remove_key(key);
      if out.is_some() {
        state.shrink_if_empty();
      }
      out
    };
    let (stored_key, value) = removed?;
    drop(stored_key);
    Some(value)
  }

  /// Removes one victim chosen by the SIEVE hand and returns it.
  pub fn pop_victim(&self) -> Option<(K, V)> {
    let mut state = RefCell::borrow_mut(&self.state);
    let pair = state.evict_one(None);
    if pair.is_some() {
      state.shrink_if_empty();
    }
    pair
  }

  /// Trims the cache to half of both entry and byte caps.
  pub fn reclaim(&self) -> Vec<(K, V)> {
    let (target_entries, target_bytes) = {
      let state = RefCell::borrow(&self.state);
      (state.max_entries / 2, state.max_bytes / 2)
    };
    let mut evicted_li = Vec::new();
    loop {
      let pair = RefCell::borrow_mut(&self.state).evict_above(target_entries, target_bytes);
      match pair {
        Some(pair) => evicted_li.push(pair),
        None => break,
      }
    }
    RefCell::borrow_mut(&self.state).shrink_if_empty();
    evicted_li
  }

  /// Drops every entry and shrinks the backing containers.
  pub fn clear(&self) {
    let old_slot_li = {
      let mut state = RefCell::borrow_mut(&self.state);
      let old_slot_li = take(&mut state.slot_li);
      state.index.clear();
      state.size_bytes = 0;
      state.head = NIL;
      state.tail = NIL;
      state.hand = NIL;
      state.free = NIL;
      state.shrink_if_empty();
      old_slot_li
    };
    drop(old_slot_li);
  }

  /// Visits every resident entry from newest to oldest without changing visited bits.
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

impl<K, V> Drop for WeightedSieve<K, V> {
  fn drop(&mut self) {
    if let Some(id) = self.reclaim.take() {
      unregister_reclaim(id);
    }
  }
}
