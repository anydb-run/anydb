//! Fixed-capacity least-recently-used map with intrusive recency links.
//!
//! Insert, hit and eviction are O(1): a slot vector carries the intrusive
//! `prev`/`next` links, a hash index maps each key to its slot and a free list
//! recycles removed slots. Nothing allocates once the capacity is reached, so
//! the map is safe for a per-core catalog or plan cache.

use core::{borrow, hash::Hash, mem::replace};

use ihash::{HashMap, HashMapExt};

use crate::error::{Error, Result};

/// Sentinel of an empty link.
const NIL: u32 = u32::MAX;

/// One resident entry and its recency links.
#[derive(Debug)]
struct Slot<K, V> {
  key: K,
  value: V,
  prev: u32,
  next: u32,
}

/// Fixed-capacity least-recently-used map.
#[derive(Debug)]
pub struct BoundedLru<K, V> {
  slot_li: Vec<Option<Slot<K, V>>>,
  free_li: Vec<u32>,
  index: HashMap<K, u32>,
  head: u32,
  tail: u32,
  cap: usize,
}

impl<K, V> BoundedLru<K, V>
where
  K: Eq + Hash + Clone,
{
  /// Creates a map holding at most `cap` entries.
  pub fn new(cap: usize) -> Result<Self> {
    if cap == 0 || cap >= NIL as usize {
      return Err(Error::LimitExceeded("lru capacity"));
    }
    Ok(Self {
      slot_li: Vec::with_capacity(cap.min(64)),
      free_li: Vec::new(),
      index: HashMap::with_capacity(cap.min(64)),
      head: NIL,
      tail: NIL,
      cap,
    })
  }

  /// Capacity in entries.
  #[inline]
  pub const fn capacity(&self) -> usize {
    self.cap
  }

  /// Current entry count.
  #[inline]
  pub fn len(&self) -> usize {
    self.index.len()
  }

  /// Whether the map holds no entry.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.index.is_empty()
  }

  /// Borrows one value and marks it most recently used.
  pub fn get<Q>(&mut self, key: &Q) -> Option<&V>
  where
    K: borrow::Borrow<Q>,
    Q: Eq + Hash + ?Sized,
  {
    let idx = *self.index.get(key)?;
    self.touch(idx);
    self.slot(idx).map(|slot| &slot.value)
  }

  /// Mutably borrows one value and marks it most recently used.
  pub fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
  where
    K: borrow::Borrow<Q>,
    Q: Eq + Hash + ?Sized,
  {
    let idx = *self.index.get(key)?;
    self.touch(idx);
    self.slot_mut(idx).map(|slot| &mut slot.value)
  }

  /// Borrows one value without changing recency.
  #[inline]
  pub fn peek<Q>(&self, key: &Q) -> Option<&V>
  where
    K: borrow::Borrow<Q>,
    Q: Eq + Hash + ?Sized,
  {
    let idx = *self.index.get(key)?;
    self.slot(idx).map(|slot| &slot.value)
  }

  /// Whether the key is resident.
  #[inline]
  pub fn contains<Q>(&self, key: &Q) -> bool
  where
    K: borrow::Borrow<Q>,
    Q: Eq + Hash + ?Sized,
  {
    self.index.contains_key(key)
  }

  /// Inserts one value, returning the previous value for a resident key or the
  /// evicted tail value when the map was full.
  pub fn insert(&mut self, key: K, value: V) -> Option<V> {
    if let Some(&idx) = self.index.get(&key) {
      let slot = self.slot_mut(idx)?;
      let old = replace(&mut slot.value, value);
      self.touch(idx);
      return Some(old);
    }
    let mut evicted = None;
    while self.index.len() >= self.cap {
      let Some((_, old_value)) = self.evict_tail() else {
        break;
      };
      evicted = Some(old_value);
    }
    let idx = self.alloc_slot();
    self.init_slot(
      idx,
      Slot {
        key: key.clone(),
        value,
        prev: NIL,
        next: NIL,
      },
    );
    self.index.insert(key, idx);
    self.push_front(idx);
    evicted
  }

  /// Removes one entry and returns its value.
  pub fn remove<Q>(&mut self, key: &Q) -> Option<V>
  where
    K: borrow::Borrow<Q>,
    Q: Eq + Hash + ?Sized,
  {
    let idx = self.index.remove(key)?;
    self.unlink(idx);
    let slot = self.take_slot(idx)?;
    self.free_li.push(idx);
    Some(slot.value)
  }

  /// Evicts entries down to half the capacity, releasing every backing
  /// container once the map becomes empty.
  pub fn reclaim(&mut self) {
    let target = self.cap / 2;
    while self.index.len() > target && self.evict_tail().is_some() {}
    if self.index.is_empty() {
      self.slot_li = Vec::with_capacity(self.cap.min(64));
      self.free_li.clear();
      self.index = HashMap::with_capacity(self.cap.min(64));
      self.head = NIL;
      self.tail = NIL;
    }
  }

  /// Whether a reclaim pass could release at least one entry.
  #[inline]
  pub fn needs_reclaim(&self) -> bool {
    self.index.len() > self.cap / 2
  }

  /// Drops every entry while keeping the capacity.
  pub fn clear(&mut self) {
    self.slot_li.clear();
    self.free_li.clear();
    self.index.clear();
    self.head = NIL;
    self.tail = NIL;
  }

  /// Removes the least recently used entry.
  fn evict_tail(&mut self) -> Option<(K, V)> {
    let idx = self.tail;
    if idx == NIL {
      return None;
    }
    self.unlink(idx);
    let slot = self.take_slot(idx)?;
    self.index.remove(&slot.key);
    self.free_li.push(idx);
    Some((slot.key, slot.value))
  }

  /// Returns one slot by index.
  #[inline]
  fn slot(&self, idx: u32) -> Option<&Slot<K, V>> {
    self.slot_li.get(idx as usize).and_then(Option::as_ref)
  }

  /// Returns one slot by index.
  #[inline]
  fn slot_mut(&mut self, idx: u32) -> Option<&mut Slot<K, V>> {
    self.slot_li.get_mut(idx as usize).and_then(Option::as_mut)
  }

  /// Removes one slot from the vector, leaving a reusable hole.
  #[inline]
  fn take_slot(&mut self, idx: u32) -> Option<Slot<K, V>> {
    self.slot_li.get_mut(idx as usize).and_then(Option::take)
  }

  /// Fills a freshly allocated or recycled slot.
  #[inline]
  fn init_slot(&mut self, idx: u32, slot: Slot<K, V>) {
    if let Some(dst) = self.slot_li.get_mut(idx as usize) {
      *dst = Some(slot);
    }
  }

  /// Allocates one slot index from the free list or the tail of the vector.
  fn alloc_slot(&mut self) -> u32 {
    if let Some(idx) = self.free_li.pop() {
      return idx;
    }
    let idx = self.slot_li.len() as u32;
    self.slot_li.push(None);
    idx
  }

  /// Links one slot at the head of the recency list.
  fn push_front(&mut self, idx: u32) {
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
    let Some((prev, next)) = self.slot(idx).map(|slot| (slot.prev, slot.next)) else {
      return;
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
}
