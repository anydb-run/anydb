//! Bounded FIFO deduplication window backed by a hash set and insertion order.

#![forbid(unsafe_code)]

use core::hash::Hash;
use std::collections::VecDeque;

use ihash::{HashSet, HashSetExt};

/// Bounded first-in-first-out membership window.
///
/// A capacity of `0` disables retention: [`insert`](Self::insert) always returns
/// `false`, [`contains`](Self::contains) always returns `false`, and no key is
/// stored. For positive capacities, inserting a new key while full evicts the
/// oldest retained key; inserting an existing key returns `false` without
/// refreshing its position.
#[derive(Debug, Clone)]
pub struct BoundedDedup<K> {
  cap: usize,
  set: HashSet<K>,
  order: VecDeque<K>,
}

impl<K: Eq + Hash + Clone> BoundedDedup<K> {
  /// Creates an empty window retaining at most `cap` recent keys.
  #[must_use]
  pub fn new(cap: usize) -> Self {
    Self {
      cap,
      set: HashSet::new(),
      order: VecDeque::new(),
    }
  }

  /// Returns the configured retention capacity (`0` disables retention).
  #[inline]
  #[must_use]
  pub fn capacity(&self) -> usize {
    self.cap
  }

  /// Returns the number of currently retained keys.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.set.len()
  }

  /// Returns `true` when no key is retained.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.set.is_empty()
  }

  /// Returns `true` when `key` is currently retained.
  #[inline]
  #[must_use]
  pub fn contains(&self, key: &K) -> bool {
    self.set.contains(key)
  }

  /// Inserts `key`, evicting the oldest entry when the window is full.
  ///
  /// Returns `true` when `key` was newly retained, or `false` when it was
  /// already present or retention is disabled (`capacity() == 0`).
  #[inline]
  pub fn insert(&mut self, key: K) -> bool {
    if self.cap == 0 || self.set.contains(&key) {
      return false;
    }
    if self.order.len() >= self.cap
      && let Some(oldest) = self.order.pop_front()
    {
      self.set.remove(&oldest);
    }
    self.order.push_back(key.clone());
    self.set.insert(key);
    true
  }

  /// Iterates retained keys in FIFO eviction order.
  #[inline]
  pub fn iter(&self) -> impl Iterator<Item = &K> {
    self.order.iter()
  }
}
