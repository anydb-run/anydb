//! Fixed-capacity O(1) LRU cache backed by `ihash::HashMap` and an arena list.

use ihash::{HashMap, HashMapExt};

/// Default per-core control-plane cache bound, sized above the 10k-child subtree fanout.
pub const DEFAULT_CACHE_CAP: usize = 16_384;

const NONE: usize = usize::MAX;

struct CacheNode<V> {
  key: u64,
  val: V,
  prev: usize,
  next: usize,
}

/// Bounded O(1) LRU cache indexed by `u64` tenant identifiers.
pub(crate) struct BoundedCache<V> {
  cap: usize,
  map: HashMap<u64, usize>,
  nodes: Vec<Option<CacheNode<V>>>,
  free: Vec<usize>,
  head: usize,
  tail: usize,
}

impl<V> BoundedCache<V> {
  /// Creates an empty cache with capacity `cap` (0 disables caching).
  pub(crate) fn new(cap: usize) -> Self {
    Self {
      cap,
      map: HashMap::new(),
      nodes: Vec::new(),
      free: Vec::new(),
      head: NONE,
      tail: NONE,
    }
  }

  /// Returns the number of cached entries.
  #[inline]
  pub(crate) fn len(&self) -> usize {
    self.map.len()
  }

  /// Returns whether `key` is currently cached without changing recency.
  #[inline]
  pub(crate) fn contains_key(&self, key: u64) -> bool {
    self.map.contains_key(&key)
  }

  /// Returns an immutable reference to `key` without modifying recency order.
  #[inline]
  pub(crate) fn peek(&self, key: u64) -> Option<&V> {
    let &idx = self.map.get(&key)?;
    self.nodes.get(idx)?.as_ref().map(|n| &n.val)
  }

  /// Looks up `key` and promotes it to the MRU head in O(1).
  #[inline]
  pub(crate) fn get(&mut self, key: u64) -> Option<&V> {
    let &idx = self.map.get(&key)?;
    self.touch(idx);
    self.nodes.get(idx)?.as_ref().map(|n| &n.val)
  }

  /// Looks up `key` mutably and promotes it to the MRU head in O(1).
  #[inline]
  pub(crate) fn get_mut(&mut self, key: u64) -> Option<&mut V> {
    let &idx = self.map.get(&key)?;
    self.touch(idx);
    self.nodes.get_mut(idx)?.as_mut().map(|n| &mut n.val)
  }

  /// Inserts or updates `key`, returning any LRU entry evicted to satisfy `cap`.
  pub(crate) fn insert(&mut self, key: u64, val: V) -> Option<(u64, V)> {
    if self.cap == 0 {
      return None;
    }
    if let Some(&idx) = self.map.get(&key) {
      if let Some(node) = self.nodes.get_mut(idx).and_then(|slot| slot.as_mut()) {
        node.val = val;
      }
      self.touch(idx);
      return None;
    }
    let evicted = if self.map.len() >= self.cap {
      self.pop_tail()
    } else {
      None
    };
    let idx = if let Some(slot_idx) = self.free.pop() {
      self.nodes[slot_idx] = Some(CacheNode {
        key,
        val,
        prev: NONE,
        next: NONE,
      });
      slot_idx
    } else {
      let slot_idx = self.nodes.len();
      self.nodes.push(Some(CacheNode {
        key,
        val,
        prev: NONE,
        next: NONE,
      }));
      slot_idx
    };
    self.map.insert(key, idx);
    self.push_head(idx);
    evicted
  }

  /// Removes `key` from the cache if present.
  pub(crate) fn remove(&mut self, key: u64) -> Option<V> {
    let idx = self.map.remove(&key)?;
    self.unlink(idx);
    let node = self.nodes.get_mut(idx)?.take()?;
    self.free.push(idx);
    Some(node.val)
  }

  /// Adjusts capacity and returns all evicted LRU entries.
  pub(crate) fn set_cap(&mut self, cap: usize) -> Vec<(u64, V)> {
    self.cap = cap;
    let mut evicted = Vec::new();
    while self.map.len() > self.cap {
      let Some(pair) = self.pop_tail() else {
        break;
      };
      evicted.push(pair);
    }
    evicted
  }

  fn touch(&mut self, idx: usize) {
    if self.head == idx {
      return;
    }
    self.unlink(idx);
    self.push_head(idx);
  }

  fn unlink(&mut self, idx: usize) {
    let Some(node) = self.nodes.get(idx).and_then(|slot| slot.as_ref()) else {
      return;
    };
    let prev = node.prev;
    let next = node.next;
    if prev != NONE {
      if let Some(prev_node) = self.nodes.get_mut(prev).and_then(|slot| slot.as_mut()) {
        prev_node.next = next;
      }
    } else {
      self.head = next;
    }
    if next != NONE {
      if let Some(next_node) = self.nodes.get_mut(next).and_then(|slot| slot.as_mut()) {
        next_node.prev = prev;
      }
    } else {
      self.tail = prev;
    }
    if let Some(node) = self.nodes.get_mut(idx).and_then(|slot| slot.as_mut()) {
      node.prev = NONE;
      node.next = NONE;
    }
  }

  fn push_head(&mut self, idx: usize) {
    let old_head = self.head;
    if let Some(node) = self.nodes.get_mut(idx).and_then(|slot| slot.as_mut()) {
      node.prev = NONE;
      node.next = old_head;
    }
    if old_head != NONE {
      if let Some(head_node) = self.nodes.get_mut(old_head).and_then(|slot| slot.as_mut()) {
        head_node.prev = idx;
      }
    } else {
      self.tail = idx;
    }
    self.head = idx;
  }

  fn pop_tail(&mut self) -> Option<(u64, V)> {
    let idx = self.tail;
    if idx == NONE {
      return None;
    }
    self.unlink(idx);
    let node = self.nodes.get_mut(idx)?.take()?;
    self.map.remove(&node.key);
    self.free.push(idx);
    Some((node.key, node.val))
  }
}
