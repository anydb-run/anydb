//! Fixed-capacity least-recently-used map with a reclaim hook.
//!
//! Insert, hit and eviction are O(1) over `hio_slab::Slab` plus an `ihash`
//! index, and nothing allocates once the capacity is reached. The map is
//! single-owner: the caller keeps it behind `Rc<RefCell<_>>` only inside the
//! cache and never shares it across cores.

use std::{borrow, cell::RefCell, hash::Hash, mem::replace, rc::Rc};

use hio::{ReclaimId, r#trait::ReclaimHook, try_register_reclaim, unregister_reclaim};
use hio_slab::Slab;
use ihash::{HashMap, HashMapExt};

use crate::error::{Error, Result};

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

  /// Trims the cache to half its capacity and returns the evicted entries.
  pub fn reclaim(&self) -> Vec<(K, V)> {
    let mut state = self.state.borrow_mut();
    let target = state.cap / 2;
    let mut evicted = Vec::with_capacity(state.index.len().saturating_sub(target));
    while state.index.len() > target {
      let Some(pair) = state.evict_tail() else {
        break;
      };
      evicted.push(pair);
    }
    state.shrink_if_empty();
    evicted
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
  /// Removes every entry matching `pred` and returns the removed pairs.
  pub fn remove_where<F: FnMut(&K, &V) -> bool>(&self, mut pred: F) -> Vec<(K, V)> {
    let mut key_li = Vec::new();
    self.for_each(|key, value| {
      if pred(key, value) {
        key_li.push(key.clone());
      }
    });
    let mut out = Vec::with_capacity(key_li.len());
    for key in key_li {
      if let Some(value) = self.remove(&key) {
        out.push((key, value));
      }
    }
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
