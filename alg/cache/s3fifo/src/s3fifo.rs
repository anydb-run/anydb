//! S3-FIFO eviction cache with explicit byte-weight accounting.
//!
//! Layout follows Yang et al. (SOSP 2023):
//! - `small` queue (~10% of capacity) absorbs one-hit scans;
//! - `main` queue (~90% of capacity) retains frequently accessed entries;
//! - `ghost` queue remembers hashes recently evicted from `small` so re-hits
//!   promote directly into `main`.

use core::{
  hash::{BuildHasher, Hash},
  mem::{ManuallyDrop, needs_drop, replace},
};

use hashbrown::HashTable;
use ihash::IBuildHasher;

use crate::ghost::Ghost;

const MAX_FREQ: u8 = 3;
const EMPTY: u32 = u32::MAX;
const DEFAULT_MIN_MAX_ENTRY: usize = 64;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum QueueKind {
  Small = 0,
  Main = 1,
  Free = 2,
}

#[derive(Clone, Copy)]
struct QueueHead {
  head: u32,
  tail: u32,
}

impl QueueHead {
  const EMPTY: Self = Self {
    head: EMPTY,
    tail: EMPTY,
  };

  #[inline(always)]
  const fn is_empty(self) -> bool {
    self.head == EMPTY
  }

  #[inline(always)]
  fn push_back<K, V>(&mut self, slot_li: &mut [Slot<K, V>], idx: u32) {
    let tail = self.tail;
    // SAFETY: `idx` and `tail` (when != `EMPTY`) are valid indices in `slot_li`.
    unsafe {
      let slot = slot_li.get_unchecked_mut(idx as usize);
      slot.prev = tail;
      slot.next = EMPTY;
      if tail != EMPTY {
        slot_li.get_unchecked_mut(tail as usize).next = idx;
      } else {
        self.head = idx;
      }
    }
    self.tail = idx;
  }

  #[inline(always)]
  fn pop_front<K, V>(&mut self, slot_li: &mut [Slot<K, V>]) -> Option<u32> {
    let idx = self.head;
    if idx == EMPTY {
      return None;
    }
    // SAFETY: `idx` and `next` (when != `EMPTY`) are valid indices in `slot_li`.
    unsafe {
      let slot = slot_li.get_unchecked_mut(idx as usize);
      let next = slot.next;
      slot.prev = EMPTY;
      slot.next = EMPTY;
      self.head = next;
      if next != EMPTY {
        slot_li.get_unchecked_mut(next as usize).prev = EMPTY;
      } else {
        self.tail = EMPTY;
      }
    }
    Some(idx)
  }

  #[inline(always)]
  fn unlink<K, V>(&mut self, slot_li: &mut [Slot<K, V>], idx: u32) {
    // SAFETY: `idx`, `prev`, and `next` (when != `EMPTY`) are valid indices in `slot_li`.
    unsafe {
      let slot = slot_li.get_unchecked_mut(idx as usize);
      let prev = slot.prev;
      let next = slot.next;
      slot.prev = EMPTY;
      slot.next = EMPTY;
      if prev != EMPTY {
        slot_li.get_unchecked_mut(prev as usize).next = next;
      } else {
        self.head = next;
      }
      if next != EMPTY {
        slot_li.get_unchecked_mut(next as usize).prev = prev;
      } else {
        self.tail = prev;
      }
    }
  }
}

struct Slot<K, V> {
  hash: u64,
  weight: usize,
  prev: u32,
  next: u32,
  freq: u8,
  queue: QueueKind,
  kv: ManuallyDrop<(K, V)>,
}

/// Single-threaded byte-bounded S3-FIFO cache.
pub struct S3Fifo<K, V> {
  max_byte: usize,
  small_max: usize,
  max_entry: usize,
  small_max_len: usize,
  used_byte: usize,
  small_byte: usize,
  main_byte: usize,
  len: usize,
  small_len: usize,
  small_q: QueueHead,
  main_q: QueueHead,
  free_head: u32,
  index: HashTable<u32>,
  build: IBuildHasher,
  slot_li: Vec<Slot<K, V>>,
  ghost: Ghost,
}

impl<K, V> Drop for Slot<K, V> {
  fn drop(&mut self) {
    if needs_drop::<(K, V)>() && self.queue != QueueKind::Free {
      // SAFETY: Only free slots have had their payload moved out by removal or eviction.
      unsafe { ManuallyDrop::drop(&mut self.kv) };
    }
  }
}

impl<K, V> S3Fifo<K, V> {
  #[inline]
  fn enqueue_slot(&mut self, idx: u32) {
    let slot = &self.slot_li[idx as usize];
    let queue = slot.queue;
    let weight_byte = slot.weight;
    self.used_byte += weight_byte;
    match queue {
      QueueKind::Small => {
        self.small_byte += weight_byte;
        self.small_len += 1;
        self.small_q.push_back(&mut self.slot_li, idx);
      }
      QueueKind::Main => {
        self.main_byte += weight_byte;
        self.main_q.push_back(&mut self.slot_li, idx);
      }
      QueueKind::Free => {}
    }
  }
}

/// Relinks the old slot on unwind, or its replacement after successful eviction.
struct DetachedSlot<'a, K, V> {
  cache: &'a mut S3Fifo<K, V>,
  idx: u32,
}

impl<K, V> Drop for DetachedSlot<'_, K, V> {
  fn drop(&mut self) {
    self.cache.enqueue_slot(self.idx);
  }
}

impl<K: Hash + Eq, V> S3Fifo<K, V> {
  /// Creates a cache bounded to `max_byte` bytes (minimum 1) and a default entry cap.
  #[must_use]
  pub fn new(max_byte: usize) -> Self {
    let clamped_byte = max_byte.max(1);
    let max_entry = clamped_byte.clamp(DEFAULT_MIN_MAX_ENTRY, EMPTY as usize);
    Self::with_limits(clamped_byte, max_entry)
  }

  /// Creates a cache bounded to both `max_byte` bytes and `max_entry` entries (each minimum 1).
  #[must_use]
  pub fn with_limits(max_byte: usize, max_entry: usize) -> Self {
    let max_byte = max_byte.max(1);
    let small_max = (max_byte / 10).max(1);
    let max_entry = max_entry.clamp(1, EMPTY as usize);
    let small_max_len = (max_entry / 10).max(1);
    Self {
      max_byte,
      small_max,
      max_entry,
      small_max_len,
      used_byte: 0,
      small_byte: 0,
      main_byte: 0,
      len: 0,
      small_len: 0,
      small_q: QueueHead::EMPTY,
      main_q: QueueHead::EMPTY,
      free_head: EMPTY,
      index: HashTable::new(),
      build: IBuildHasher::new(),
      slot_li: Vec::new(),
      ghost: Ghost::new(0),
    }
  }

  /// Maximum configured byte budget.
  #[must_use]
  #[inline]
  pub fn max_byte(&self) -> usize {
    self.max_byte
  }

  /// Maximum configured entry count.
  #[must_use]
  #[inline]
  pub fn max_entry(&self) -> usize {
    self.max_entry
  }

  /// Total bytes currently held by cached entries.
  #[must_use]
  #[inline]
  pub fn used_byte(&self) -> usize {
    self.used_byte
  }

  /// Number of live entries in the cache.
  #[must_use]
  #[inline]
  pub fn len(&self) -> usize {
    self.len
  }

  /// Returns `true` when the cache holds no entries.
  #[must_use]
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Number of evicted-from-small hashes currently tracked in the ghost queue.
  #[must_use]
  #[inline]
  pub fn ghost_len(&self) -> usize {
    self.ghost.len()
  }

  /// Updates the byte budget and immediately evicts until `used_byte <= max_byte`.
  pub fn set_max_byte(&mut self, max_byte: usize) {
    self.set_max_byte_with(max_byte, |_| {});
  }

  /// Updates the byte budget, forwarding each evicted key to `on_evict` before release.
  pub fn set_max_byte_with<F: FnMut(&K)>(&mut self, max_byte: usize, mut on_evict: F) {
    let max_byte = max_byte.max(1);
    let small_max = (max_byte / 10).max(1);
    // Use the new eviction thresholds, but commit them only after all drops succeed.
    self.evict_to(
      max_byte,
      self.max_entry,
      small_max,
      self.small_max_len,
      &mut on_evict,
    );
    self.ghost.set_cap(self.len);
    self.max_byte = max_byte;
    self.small_max = small_max;
  }

  /// Updates the entry count budget and immediately evicts until `len <= max_entry`.
  pub fn set_max_entry(&mut self, max_entry: usize) {
    self.set_max_entry_with(max_entry, |_| {});
  }

  /// Updates the entry count budget, forwarding each evicted key to `on_evict` before release.
  pub fn set_max_entry_with<F: FnMut(&K)>(&mut self, max_entry: usize, mut on_evict: F) {
    let max_entry = max_entry.clamp(1, EMPTY as usize);
    let small_max_len = (max_entry / 10).max(1);
    // Use the new eviction thresholds, but commit them only after all drops succeed.
    self.evict_to(
      self.max_byte,
      max_entry,
      self.small_max,
      small_max_len,
      &mut on_evict,
    );
    self.ghost.set_cap(self.len);
    self.max_entry = max_entry;
    self.small_max_len = small_max_len;
  }

  /// Looks up `key`, bumping its access counter up to `MAX_FREQ`.
  #[inline]
  pub fn get(&mut self, key: &K) -> Option<&V> {
    let hash = self.build.hash_one(key);
    let slot_li = &mut self.slot_li;
    let idx = *self.index.find(hash, |&i| {
      // SAFETY: `index` only holds valid live slot indices in `slot_li`.
      unsafe { slot_li.get_unchecked(i as usize) }.kv.0 == *key
    })?;
    // SAFETY: `idx` returned from `index.find` is a live slot in `slot_li`.
    let slot = unsafe { slot_li.get_unchecked_mut(idx as usize) };
    slot.freq = slot.freq.saturating_add(1).min(MAX_FREQ);
    Some(&slot.kv.1)
  }

  /// Looks up `key` without modifying access frequency.
  #[must_use]
  #[inline]
  pub fn peek(&self, key: &K) -> Option<&V> {
    let hash = self.build.hash_one(key);
    let idx = *self.index.find(hash, |&i| {
      // SAFETY: `index` only holds valid live slot indices in `slot_li`.
      unsafe { self.slot_li.get_unchecked(i as usize) }.kv.0 == *key
    })?;
    // SAFETY: `idx` returned from `index.find` is a live slot in `slot_li`.
    Some(&unsafe { self.slot_li.get_unchecked(idx as usize) }.kv.1)
  }

  /// Inserts or replaces `key` with explicit `weight_byte` accounting.
  ///
  /// Zero-weight entries contribute 0 bytes to `used_byte`, yet still count
  /// toward `max_entry` so zero-weight items are evicted once the entry budget
  /// is reached.
  ///
  /// Returns `false` when `weight_byte` alone exceeds `max_byte` (not inserted).
  pub fn insert(&mut self, key: K, val: V, weight_byte: usize) -> bool {
    self.insert_with(key, val, weight_byte, |_| {})
  }

  /// Inserts or replaces `key`, forwarding each evicted key to `on_evict` before release.
  ///
  /// Oversized entries still explicitly remove any existing value without invoking
  /// `on_evict`, so callers keep responsibility for invalidating that same key.
  pub fn insert_with<F: FnMut(&K)>(
    &mut self,
    key: K,
    val: V,
    weight_byte: usize,
    mut on_evict: F,
  ) -> bool {
    if weight_byte > self.max_byte {
      drop(self.remove(&key));
      return false;
    }

    let hash = self.build.hash_one(&key);
    let existing = self
      .index
      .find(hash, |&i| {
        // SAFETY: `index` only holds valid live slot indices in `slot_li`.
        unsafe { self.slot_li.get_unchecked(i as usize) }.kv.0 == key
      })
      .copied();

    if let Some(idx) = existing {
      let slot = &self.slot_li[idx as usize];
      let (old_w, queue) = (slot.weight, slot.queue);
      self.used_byte = self.used_byte.saturating_sub(old_w);
      match queue {
        QueueKind::Small => {
          self.small_byte = self.small_byte.saturating_sub(old_w);
          self.small_len -= 1;
          self.small_q.unlink(&mut self.slot_li, idx);
        }
        QueueKind::Main => {
          self.main_byte = self.main_byte.saturating_sub(old_w);
          self.main_q.unlink(&mut self.slot_li, idx);
        }
        QueueKind::Free => {}
      }
      let old_v = {
        let detached = DetachedSlot { cache: self, idx };
        // Another entry's destructor can panic. Keep the old payload and weight
        // untouched until the space for the new value has actually been freed.
        detached.cache.evict_to_fit(weight_byte, 0, &mut on_evict);
        let slot = &mut detached.cache.slot_li[idx as usize];
        slot.weight = weight_byte;
        slot.freq = slot.freq.saturating_add(1).min(MAX_FREQ);
        replace(&mut slot.kv.1, val)
      };
      drop(old_v);
      return true;
    }

    if self.free_head == EMPTY && self.slot_li.len() >= EMPTY as usize {
      return false;
    }
    let in_ghost = self.ghost.take(hash);
    self.evict_to_fit(weight_byte, 1, &mut on_evict);

    let queue = if in_ghost {
      QueueKind::Main
    } else {
      QueueKind::Small
    };

    let idx = if self.free_head != EMPTY {
      let idx = self.free_head;
      // SAFETY: `free_head` points to a free slot in `slot_li` whose `kv` is uninitialized.
      let slot = unsafe { self.slot_li.get_unchecked_mut(idx as usize) };
      self.free_head = slot.next;
      slot.hash = hash;
      slot.weight = weight_byte;
      slot.prev = EMPTY;
      slot.next = EMPTY;
      slot.freq = 0;
      slot.queue = queue;
      slot.kv = ManuallyDrop::new((key, val));
      idx
    } else {
      let Ok(idx) = u32::try_from(self.slot_li.len()) else {
        return false;
      };
      if idx == EMPTY {
        return false;
      }
      self.slot_li.push(Slot {
        hash,
        weight: weight_byte,
        prev: EMPTY,
        next: EMPTY,
        freq: 0,
        queue,
        kv: ManuallyDrop::new((key, val)),
      });
      idx
    };

    let slot_li = &self.slot_li;
    // SAFETY: every live `i` in `index` is in bounds of `slot_li`.
    self.index.insert_unique(
      hash,
      idx,
      |&i| unsafe { slot_li.get_unchecked(i as usize) }.hash,
    );
    self.len += 1;
    self.enqueue_slot(idx);
    true
  }

  /// Removes `key` from the cache and releases its accounted bytes.
  pub fn remove(&mut self, key: &K) -> Option<V> {
    if self.len == 0 {
      return None;
    }
    let hash = self.build.hash_one(key);
    let slot_li = &mut self.slot_li;
    let Ok(entry) = self.index.find_entry(hash, |&i| {
      // SAFETY: `index` only holds valid live slot indices in `slot_li`.
      unsafe { slot_li.get_unchecked(i as usize) }.kv.0 == *key
    }) else {
      return None;
    };
    let (idx, _) = entry.remove();
    // SAFETY: `idx` returned from `index.find_entry` is a live slot in `slot_li`.
    let slot = unsafe { slot_li.get_unchecked_mut(idx as usize) };
    let weight = slot.weight;
    let queue = slot.queue;
    slot.queue = QueueKind::Free;
    // SAFETY: `slot` was live before marking `QueueKind::Free`; `kv` is moved out once.
    let (old_k, val) = unsafe { ManuallyDrop::take(&mut slot.kv) };
    self.used_byte = self.used_byte.saturating_sub(weight);
    match queue {
      QueueKind::Small => {
        self.small_byte = self.small_byte.saturating_sub(weight);
        self.small_len -= 1;
        self.small_q.unlink(&mut self.slot_li, idx);
      }
      QueueKind::Main => {
        self.main_byte = self.main_byte.saturating_sub(weight);
        self.main_q.unlink(&mut self.slot_li, idx);
      }
      QueueKind::Free => {}
    }
    // SAFETY: `idx` is a valid slot in `slot_li`.
    unsafe { self.slot_li.get_unchecked_mut(idx as usize) }.next = self.free_head;
    self.free_head = idx;
    self.len -= 1;
    self.ghost.set_cap(self.len);
    drop(old_k);
    Some(val)
  }

  /// Clears all live entries and ghost history.
  pub fn clear(&mut self) {
    self.index.clear();
    self.ghost.clear();
    self.small_q = QueueHead::EMPTY;
    self.main_q = QueueHead::EMPTY;
    self.free_head = EMPTY;
    self.len = 0;
    self.small_len = 0;
    self.used_byte = 0;
    self.small_byte = 0;
    self.main_byte = 0;
    // Vec clears its length before dropping slots. Slice drop glue handles the
    // remaining slots on unwind, and the allocation stays available for reuse.
    self.slot_li.clear();
  }

  #[inline]
  fn evict_to_fit<F: FnMut(&K)>(
    &mut self,
    incoming_byte: usize,
    incoming_len: usize,
    on_evict: &mut F,
  ) {
    // Insertion rejects incoming weights > max_byte and clamps max_entry >= 1.
    self.evict_to(
      self.max_byte - incoming_byte,
      self.max_entry - incoming_len,
      self.small_max,
      self.small_max_len,
      on_evict,
    );
  }

  #[inline]
  fn evict_to<F: FnMut(&K)>(
    &mut self,
    target_byte: usize,
    target_len: usize,
    small_max: usize,
    small_max_len: usize,
    on_evict: &mut F,
  ) {
    while self.used_byte > target_byte || self.len > target_len {
      let prefer_small =
        self.small_byte >= small_max || self.small_len >= small_max_len || self.main_q.is_empty();
      let evicted = if prefer_small {
        self.evict_small(on_evict) || self.evict_main(on_evict)
      } else {
        self.evict_main(on_evict)
      };
      if !evicted {
        break;
      }
    }
  }

  fn evict_small<F: FnMut(&K)>(&mut self, on_evict: &mut F) -> bool {
    while let Some(idx) = self.small_q.pop_front(&mut self.slot_li) {
      self.small_len -= 1;
      // SAFETY: `idx` came from `small_q` which only holds valid indices into `slot_li`.
      let slot = unsafe { self.slot_li.get_unchecked_mut(idx as usize) };
      if slot.freq > 0 {
        // Promote accessed item into main queue with reset frequency.
        let weight = slot.weight;
        slot.freq = 0;
        slot.queue = QueueKind::Main;
        self.small_byte = self.small_byte.saturating_sub(weight);
        self.main_byte += weight;
        self.main_q.push_back(&mut self.slot_li, idx);
        continue;
      }
      self.evict_slot(idx, true, on_evict);
      return true;
    }
    false
  }

  fn evict_main<F: FnMut(&K)>(&mut self, on_evict: &mut F) -> bool {
    while let Some(idx) = self.main_q.pop_front(&mut self.slot_li) {
      // SAFETY: `idx` came from `main_q` which only holds valid indices into `slot_li`.
      let slot = unsafe { self.slot_li.get_unchecked_mut(idx as usize) };
      if slot.freq > 0 {
        slot.freq -= 1;
        self.main_q.push_back(&mut self.slot_li, idx);
        continue;
      }
      self.evict_slot(idx, false, on_evict);
      return true;
    }
    false
  }

  #[inline]
  fn evict_slot<F: FnMut(&K)>(&mut self, idx: u32, from_small: bool, on_evict: &mut F) {
    // SAFETY: `idx` came from `small_q` or `main_q`, so it is a live slot in `slot_li`.
    let (hash, weight) = unsafe {
      let slot = self.slot_li.get_unchecked(idx as usize);
      (slot.hash, slot.weight)
    };
    if let Ok(entry) = self.index.find_entry(hash, |&i| i == idx) {
      entry.remove();
    }
    // SAFETY: `slot` was live before marking `QueueKind::Free`; invariants are restored
    // before dropping `kv` so a panicking destructor never leaves a dangling index entry.
    let kv = unsafe {
      let slot = self.slot_li.get_unchecked_mut(idx as usize);
      slot.queue = QueueKind::Free;
      slot.next = self.free_head;
      ManuallyDrop::take(&mut slot.kv)
    };
    self.free_head = idx;
    self.len -= 1;
    self.used_byte = self.used_byte.saturating_sub(weight);
    if from_small {
      self.small_byte = self.small_byte.saturating_sub(weight);
      self.ghost.set_cap(self.len.saturating_add(1));
      self.ghost.push(hash);
    } else {
      self.main_byte = self.main_byte.saturating_sub(weight);
      self.ghost.set_cap(self.len);
    }
    on_evict(&kv.0);
    drop(kv);
  }
}
