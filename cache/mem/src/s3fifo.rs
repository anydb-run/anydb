//! S3-FIFO eviction cache with explicit byte-weight accounting.
//!
//! Layout follows Yang et al. (SOSP 2023):
//! - `small` queue (~10% of capacity) absorbs one-hit scans;
//! - `main` queue (~90% of capacity) retains frequently accessed entries;
//! - `ghost` queue remembers hashes recently evicted from `small` so re-hits
//!   promote directly into `main`.

use std::{collections::VecDeque, hash::Hash};

use ihash::{HashMap, HashMapExt, HashSet, HashSetExt, IHasher, hash64};

const MAX_FREQ: u8 = 3;

#[derive(Clone, Copy, PartialEq, Eq)]
enum QueueKind {
  Small,
  Main,
}

struct Entry<V> {
  val: V,
  weight: usize,
  freq: u8,
  queue: QueueKind,
}

/// Single-threaded byte-bounded S3-FIFO cache.
pub struct S3Fifo<K, V> {
  max_byte: usize,
  small_max: usize,
  used_byte: usize,
  small_byte: usize,
  main_byte: usize,
  ghost_cap: usize,
  map: HashMap<K, Entry<V>>,
  small_q: VecDeque<K>,
  main_q: VecDeque<K>,
  ghost_q: VecDeque<u64>,
  ghost_set: HashSet<u64>,
}

impl<K: Hash + Eq + Clone, V> S3Fifo<K, V> {
  /// Creates a cache bounded to `max_byte` bytes (minimum 1).
  pub fn new(max_byte: usize) -> Self {
    let max_byte = max_byte.max(1);
    let small_max = (max_byte / 10).max(1);
    Self {
      max_byte,
      small_max,
      used_byte: 0,
      small_byte: 0,
      main_byte: 0,
      ghost_cap: 1024,
      map: HashMap::new(),
      small_q: VecDeque::new(),
      main_q: VecDeque::new(),
      ghost_q: VecDeque::new(),
      ghost_set: HashSet::new(),
    }
  }

  /// Maximum configured byte budget.
  #[inline]
  pub fn max_byte(&self) -> usize {
    self.max_byte
  }

  /// Total bytes currently held by cached entries.
  #[inline]
  pub fn used_byte(&self) -> usize {
    self.used_byte
  }

  /// Number of live entries in the cache.
  #[inline]
  pub fn len(&self) -> usize {
    self.map.len()
  }

  /// Returns `true` when the cache holds no entries.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.map.is_empty()
  }

  /// Updates the byte budget and immediately evicts until `used_byte <= max_byte`.
  pub fn set_max_byte(&mut self, max_byte: usize) {
    let max_byte = max_byte.max(1);
    self.max_byte = max_byte;
    self.small_max = (max_byte / 10).max(1);
    self.evict_to_fit(0);
  }

  /// Looks up `key`, bumping its access counter up to [`MAX_FREQ`].
  pub fn get(&mut self, key: &K) -> Option<&V> {
    let entry = self.map.get_mut(key)?;
    entry.freq = entry.freq.saturating_add(1).min(MAX_FREQ);
    Some(&entry.val)
  }

  /// Looks up `key` without modifying access frequency.
  pub fn peek(&self, key: &K) -> Option<&V> {
    self.map.get(key).map(|entry| &entry.val)
  }

  /// Inserts or replaces `key` with explicit `weight_byte` accounting.
  ///
  /// Returns `false` when `weight_byte` alone exceeds `max_byte` (not inserted).
  pub fn insert(&mut self, key: K, val: V, weight_byte: usize) -> bool {
    if weight_byte > self.max_byte {
      let _ = self.remove(&key);
      return false;
    }

    if let Some(existing) = self.map.get_mut(&key) {
      let old_w = existing.weight;
      existing.val = val;
      existing.weight = weight_byte;
      existing.freq = existing.freq.saturating_add(1).min(MAX_FREQ);
      let queue = existing.queue;
      self.adjust_bytes(queue, old_w, weight_byte);
      self.evict_to_fit(0);
      return true;
    }

    self.evict_to_fit(weight_byte);

    let key_hash = key_digest(&key);
    let queue = if self.ghost_set.remove(&key_hash) {
      QueueKind::Main
    } else {
      QueueKind::Small
    };
    let entry = Entry {
      val,
      weight: weight_byte,
      freq: 0,
      queue,
    };
    self.map.insert(key.clone(), entry);
    self.used_byte += weight_byte;
    match queue {
      QueueKind::Small => {
        self.small_byte += weight_byte;
        self.small_q.push_back(key);
      }
      QueueKind::Main => {
        self.main_byte += weight_byte;
        self.main_q.push_back(key);
      }
    }
    true
  }

  /// Removes `key` from the cache and releases its accounted bytes.
  pub fn remove(&mut self, key: &K) -> Option<V> {
    let entry = self.map.remove(key)?;
    self.used_byte = self.used_byte.saturating_sub(entry.weight);
    match entry.queue {
      QueueKind::Small => self.small_byte = self.small_byte.saturating_sub(entry.weight),
      QueueKind::Main => self.main_byte = self.main_byte.saturating_sub(entry.weight),
    }
    Some(entry.val)
  }

  /// Clears all live entries and ghost history.
  pub fn clear(&mut self) {
    self.map.clear();
    self.small_q.clear();
    self.main_q.clear();
    self.ghost_q.clear();
    self.ghost_set.clear();
    self.used_byte = 0;
    self.small_byte = 0;
    self.main_byte = 0;
  }

  fn adjust_bytes(&mut self, queue: QueueKind, old_w: usize, new_w: usize) {
    self.used_byte = self.used_byte.saturating_sub(old_w) + new_w;
    match queue {
      QueueKind::Small => {
        self.small_byte = self.small_byte.saturating_sub(old_w) + new_w;
      }
      QueueKind::Main => {
        self.main_byte = self.main_byte.saturating_sub(old_w) + new_w;
      }
    }
  }

  fn evict_to_fit(&mut self, incoming: usize) {
    while self.used_byte.saturating_add(incoming) > self.max_byte {
      let prefer_small = self.small_byte >= self.small_max || self.main_q.is_empty();
      let evicted = (prefer_small && self.evict_small()) || self.evict_main() || self.evict_small();
      if !evicted {
        break;
      }
    }
  }

  fn evict_small(&mut self) -> bool {
    while let Some(key) = self.small_q.pop_front() {
      let Some(entry) = self.map.get_mut(&key) else {
        continue;
      };
      if entry.queue != QueueKind::Small {
        continue;
      }
      if entry.freq > 0 {
        // Promote accessed item into main queue with reset frequency.
        let weight = entry.weight;
        entry.freq = 0;
        entry.queue = QueueKind::Main;
        self.small_byte = self.small_byte.saturating_sub(weight);
        self.main_byte += weight;
        self.main_q.push_back(key);
        continue;
      }
      if let Some(removed) = self.map.remove(&key) {
        self.used_byte = self.used_byte.saturating_sub(removed.weight);
        self.small_byte = self.small_byte.saturating_sub(removed.weight);
        self.push_ghost(key_digest(&key));
        return true;
      }
    }
    false
  }

  fn evict_main(&mut self) -> bool {
    while let Some(key) = self.main_q.pop_front() {
      let Some(entry) = self.map.get_mut(&key) else {
        continue;
      };
      if entry.queue != QueueKind::Main {
        continue;
      }
      if entry.freq > 0 {
        entry.freq -= 1;
        self.main_q.push_back(key);
        continue;
      }
      if let Some(removed) = self.map.remove(&key) {
        self.used_byte = self.used_byte.saturating_sub(removed.weight);
        self.main_byte = self.main_byte.saturating_sub(removed.weight);
        return true;
      }
    }
    false
  }

  fn push_ghost(&mut self, hash: u64) {
    if !self.ghost_set.insert(hash) {
      return;
    }
    self.ghost_q.push_back(hash);
    while self.ghost_q.len() > self.ghost_cap {
      if let Some(old) = self.ghost_q.pop_front() {
        self.ghost_set.remove(&old);
      }
    }
  }
}

fn key_digest<K: Hash>(key: &K) -> u64 {
  use std::hash::Hasher;

  let mut hasher = IHasher::new();
  key.hash(&mut hasher);
  hash64(&hasher.finish().to_le_bytes())
}
