//! Private intrusive bounded LRU slot table shared by control primitives.
//!
//! Keys are stored in an arena with a hash bucket chain for lookup and an
//! intrusive doubly linked LRU list for O(1) eviction of the oldest key.
//! Slots freed by removal are recycled through an intrusive free list.

use core::{
  borrow::Borrow,
  hash::{BuildHasher, Hash},
};

use ihash::{Entry, HashMap, HashMapExt, IBuildHasher, seed};

/// Sentinel index for empty intrusive links.
pub(crate) const NONE_IDX: u32 = u32::MAX;

/// Bounded keyed slot table with O(1) lookup, insert, removal, and LRU eviction.
#[derive(Debug)]
pub(crate) struct LruSlotMap<K, V> {
  max_keys: usize,
  hasher: IBuildHasher,
  buckets: HashMap<u64, u32>,
  slots: Vec<Slot<K, V>>,
  live_len: usize,
  lru_head: u32,
  lru_tail: u32,
  free_head: u32,
}

#[derive(Debug)]
struct Slot<K, V> {
  data: Option<Node<K, V>>,
  free_next: u32,
}

#[derive(Debug)]
struct Node<K, V> {
  key: K,
  hash: u64,
  value: V,
  bucket_next: u32,
  lru_prev: u32,
  lru_next: u32,
}

impl<K: Eq + Hash, V> LruSlotMap<K, V> {
  /// Builds an empty table tracking at most `max_keys` keys.
  #[must_use]
  pub(crate) fn new(max_keys: usize) -> Self {
    let max_keys = max_keys.min((u32::MAX - 1) as usize);
    Self {
      max_keys,
      hasher: seed::build_hasher(fastrand::u64(..)),
      buckets: HashMap::new(),
      slots: Vec::new(),
      live_len: 0,
      lru_head: NONE_IDX,
      lru_tail: NONE_IDX,
      free_head: NONE_IDX,
    }
  }

  /// Maximum number of simultaneously tracked keys before LRU eviction.
  #[inline]
  #[must_use]
  pub(crate) const fn max_keys(&self) -> usize {
    self.max_keys
  }

  /// Number of live keys.
  #[inline]
  #[must_use]
  pub(crate) const fn len(&self) -> usize {
    self.live_len
  }

  /// Whether no key is live.
  #[inline]
  #[must_use]
  pub(crate) const fn is_empty(&self) -> bool {
    self.live_len == 0
  }

  /// Slots currently held by the arena, live plus recycled.
  #[inline]
  #[must_use]
  pub(crate) const fn slot_len(&self) -> usize {
    self.slots.len()
  }

  /// Capacity the slot arena holds.
  #[inline]
  #[must_use]
  pub(crate) fn slot_capacity(&self) -> usize {
    self.slots.capacity()
  }

  /// Capacity the hash bucket table holds.
  #[inline]
  #[must_use]
  pub(crate) fn bucket_capacity(&self) -> usize {
    self.buckets.capacity()
  }

  /// Looks up `key`, returning its hash and live slot index when present.
  #[inline]
  pub(crate) fn find<Q>(&self, key: &Q) -> (u64, Option<u32>)
  where
    K: Borrow<Q>,
    Q: ?Sized + Eq + Hash,
  {
    let hash = self.hasher.hash_one(key);
    let mut curr = self.buckets.get(&hash).copied().unwrap_or(NONE_IDX);
    while curr != NONE_IDX {
      let Some(node) = self.node(curr) else {
        break;
      };
      if node.key.borrow() == key {
        return (hash, Some(curr));
      }
      curr = node.bucket_next;
    }
    (hash, None)
  }

  /// Returns the stored value at `idx`.
  #[inline]
  pub(crate) fn get(&self, idx: u32) -> Option<&V> {
    self.node(idx).map(|node| &node.value)
  }

  /// Returns a mutable reference to the stored value at `idx`.
  #[inline]
  pub(crate) fn get_mut(&mut self, idx: u32) -> Option<&mut V> {
    self.node_mut(idx).map(|node| &mut node.value)
  }

  /// First live slot index in LRU order, or `None` when the table is empty.
  #[inline]
  pub(crate) fn head(&self) -> Option<u32> {
    (self.lru_head != NONE_IDX).then_some(self.lru_head)
  }

  /// Next live slot index in LRU order after `idx`.
  #[inline]
  pub(crate) fn next_lru(&self, idx: u32) -> Option<u32> {
    let next = self.node(idx)?.lru_next;
    (next != NONE_IDX).then_some(next)
  }

  /// Inserts `key` with `value`, evicting the least recently used key when full.
  ///
  /// Does nothing when `max_keys` is zero; callers normally reject insertions
  /// before reaching this point.
  pub(crate) fn insert(&mut self, key: K, hash: u64, value: V) {
    if self.max_keys == 0 {
      return;
    }
    if self.live_len >= self.max_keys {
      let evict_idx = self.lru_head;
      if evict_idx != NONE_IDX {
        self.reuse_oldest(evict_idx, key, hash, value);
        return;
      }
    }

    let idx = if self.free_head != NONE_IDX {
      let free = self.free_head;
      self.free_head = self.slots[free as usize].free_next;
      free
    } else {
      let next_idx = self.slots.len() as u32;
      self.slots.push(Slot {
        data: None,
        free_next: NONE_IDX,
      });
      next_idx
    };

    let bucket_next = self.bucket_insert(hash, idx);
    self.slots[idx as usize].data = Some(Node {
      key,
      hash,
      value,
      bucket_next,
      lru_prev: NONE_IDX,
      lru_next: NONE_IDX,
    });
    self.slots[idx as usize].free_next = NONE_IDX;
    self.live_len += 1;
    self.link_tail(idx);
  }

  /// Removes the slot at `idx` and returns its value.
  #[inline]
  pub(crate) fn remove_at(&mut self, idx: u32) -> Option<V> {
    self.take_node(idx).map(|node| node.value)
  }

  /// Removes the slot at `idx`, discarding its value.
  #[inline]
  pub(crate) fn discard_at(&mut self, idx: u32) {
    let _node = self.take_node(idx);
  }

  /// Marks `idx` as most recently used.
  #[inline]
  pub(crate) fn move_to_tail(&mut self, idx: u32) {
    if self.lru_tail == idx {
      return;
    }
    self.unlink_lru(idx);
    self.link_tail(idx);
  }

  /// Drops every key and slot.
  #[inline]
  pub(crate) fn clear(&mut self) {
    self.buckets.clear();
    self.slots.clear();
    self.live_len = 0;
    self.lru_head = NONE_IDX;
    self.lru_tail = NONE_IDX;
    self.free_head = NONE_IDX;
  }

  /// Packs live slots to the arena front, rewires every link, and shrinks the
  /// arena and bucket table so a burst cannot pin peak memory.
  pub(crate) fn compact(&mut self) {
    self.buckets.shrink_to_fit();
    self.free_head = NONE_IDX;
    if self.live_len == 0 {
      self.slots.clear();
      self.slots.shrink_to_fit();
      return;
    }
    if self.slots.len() == self.live_len {
      self.slots.shrink_to_fit();
      return;
    }
    let mut remap = vec![NONE_IDX; self.slots.len()];
    let mut write = 0_u32;
    for read in 0..self.slots.len() {
      if self.slots[read].data.is_some() {
        remap[read] = write;
        if read != write as usize {
          self.slots.swap(read, write as usize);
        }
        write += 1;
      }
    }
    self.slots.truncate(self.live_len);
    self.slots.shrink_to_fit();

    let map = |idx: u32| -> u32 {
      if idx == NONE_IDX {
        NONE_IDX
      } else {
        remap[idx as usize]
      }
    };
    for slot in &mut self.slots {
      let Some(node) = slot.data.as_mut() else {
        continue;
      };
      node.bucket_next = map(node.bucket_next);
      node.lru_prev = map(node.lru_prev);
      node.lru_next = map(node.lru_next);
    }
    for head in self.buckets.values_mut() {
      *head = map(*head);
    }
    self.lru_head = map(self.lru_head);
    self.lru_tail = map(self.lru_tail);
  }

  /// Iterates over live `(key, value)` pairs in LRU-to-MRU order.
  pub(crate) fn iter(&self) -> impl Iterator<Item = (&K, &V)> + '_ {
    LruIter {
      table: self,
      curr: self.lru_head,
    }
  }

  #[inline]
  fn node(&self, idx: u32) -> Option<&Node<K, V>> {
    self.slots.get(idx as usize).and_then(|s| s.data.as_ref())
  }

  #[inline]
  fn node_mut(&mut self, idx: u32) -> Option<&mut Node<K, V>> {
    self
      .slots
      .get_mut(idx as usize)
      .and_then(|s| s.data.as_mut())
  }

  #[inline]
  fn bucket_insert(&mut self, hash: u64, idx: u32) -> u32 {
    match self.buckets.entry(hash) {
      Entry::Occupied(mut occ) => {
        let head = *occ.get();
        *occ.get_mut() = idx;
        head
      }
      Entry::Vacant(vac) => {
        vac.insert(idx);
        NONE_IDX
      }
    }
  }

  #[inline]
  fn take_node(&mut self, idx: u32) -> Option<Node<K, V>> {
    let hash = self.node(idx)?.hash;
    self.unlink_bucket(idx, hash);
    self.unlink_lru(idx);
    let removed = self.slots[idx as usize].data.take();
    if removed.is_some() {
      self.slots[idx as usize].free_next = self.free_head;
      self.free_head = idx;
      self.live_len -= 1;
    }
    removed
  }

  #[inline]
  fn reuse_oldest(&mut self, idx: u32, key: K, hash: u64, value: V) {
    let Some(old_hash) = self.node(idx).map(|node| node.hash) else {
      return;
    };
    self.unlink_bucket(idx, old_hash);
    self.move_to_tail(idx);
    let bucket_next = self.bucket_insert(hash, idx);
    if let Some(node) = self.node_mut(idx) {
      node.key = key;
      node.hash = hash;
      node.value = value;
      node.bucket_next = bucket_next;
    }
  }

  #[inline]
  fn unlink_bucket(&mut self, target_idx: u32, hash: u64) {
    let target_next = self
      .node(target_idx)
      .map_or(NONE_IDX, |node| node.bucket_next);
    let Entry::Occupied(mut occ) = self.buckets.entry(hash) else {
      return;
    };
    let mut curr = *occ.get();
    if curr == target_idx {
      if target_next == NONE_IDX {
        occ.remove();
      } else {
        *occ.get_mut() = target_next;
      }
      return;
    }
    while curr != NONE_IDX {
      let next = self.node(curr).map_or(NONE_IDX, |node| node.bucket_next);
      if next == target_idx {
        if let Some(prev) = self.node_mut(curr) {
          prev.bucket_next = target_next;
        }
        return;
      }
      curr = next;
    }
  }

  #[inline]
  fn link_tail(&mut self, idx: u32) {
    let old_tail = self.lru_tail;
    if let Some(node) = self.node_mut(idx) {
      node.lru_prev = old_tail;
      node.lru_next = NONE_IDX;
    }
    if old_tail == NONE_IDX {
      self.lru_head = idx;
      self.lru_tail = idx;
    } else {
      if let Some(tail) = self.node_mut(old_tail) {
        tail.lru_next = idx;
      }
      self.lru_tail = idx;
    }
  }

  #[inline]
  fn unlink_lru(&mut self, idx: u32) {
    let Some((prev, next)) = self.node(idx).map(|node| (node.lru_prev, node.lru_next)) else {
      return;
    };
    if prev == NONE_IDX {
      self.lru_head = next;
    } else if let Some(prev_node) = self.node_mut(prev) {
      prev_node.lru_next = next;
    }
    if next == NONE_IDX {
      self.lru_tail = prev;
    } else if let Some(next_node) = self.node_mut(next) {
      next_node.lru_prev = prev;
    }
    if let Some(node) = self.node_mut(idx) {
      node.lru_prev = NONE_IDX;
      node.lru_next = NONE_IDX;
    }
  }
}

struct LruIter<'a, K, V> {
  table: &'a LruSlotMap<K, V>,
  curr: u32,
}

impl<'a, K: Eq + Hash, V> Iterator for LruIter<'a, K, V> {
  type Item = (&'a K, &'a V);

  fn next(&mut self) -> Option<Self::Item> {
    let node = self.table.node(self.curr)?;
    self.curr = node.lru_next;
    Some((&node.key, &node.value))
  }
}
