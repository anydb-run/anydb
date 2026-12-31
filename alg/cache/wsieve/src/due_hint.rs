//! Handle-owned bounded earliest-due hint cache built on [`WSieve`].

use alloc::rc::Rc;
use core::{cell::RefCell, hash::Hash};

use crate::WSieve;

/// Default maximum number of per-tenant earliest-due hints kept by one cache handle.
pub const DEFAULT_DUE_HINT_CAP: usize = 8_192;

/// Shared bounded map from key to cached earliest due timestamp.
///
/// Clones share the same underlying cache, so a mutation through any handle
/// invalidates the hint visible to sibling handles on the same core. A value of
/// `Some(None)` means the key was probed and no deadline was found, while an
/// absent entry means the key still needs a fresh probe.
#[derive(Clone)]
pub struct DueHintCache<K> {
  inner: Rc<RefCell<WSieve<K, Option<u64>>>>,
}

impl<K> Default for DueHintCache<K>
where
  K: Hash + Eq,
{
  fn default() -> Self {
    Self::new(DEFAULT_DUE_HINT_CAP)
  }
}

impl<K> DueHintCache<K>
where
  K: Hash + Eq,
{
  /// Creates an empty cache bounded by `max_entries` entries.
  #[must_use]
  pub fn new(max_entries: usize) -> Self {
    Self {
      inner: Rc::new(RefCell::new(WSieve::with_capacity_clamped(max_entries))),
    }
  }

  /// Returns the cached hint for `key`, or `None` when `key` needs a fresh probe.
  #[must_use]
  pub fn get(&self, key: &K) -> Option<Option<u64>> {
    self.inner.borrow_mut().get(key).copied()
  }

  /// Stores the probed earliest due timestamp for `key`, evicting under SIEVE when full.
  pub fn put(&self, key: K, due_ms: Option<u64>) {
    let mut cache = self.inner.borrow_mut();
    let _ = cache.insert_on_evict(key, due_ms, 1, |_, _, _| {});
  }

  /// Drops the cached hint for `key`, forcing the next lookup to probe storage.
  pub fn invalidate(&self, key: &K) {
    self.inner.borrow_mut().remove(key);
  }

  /// Drops every cached hint.
  pub fn clear(&self) {
    self.inner.borrow_mut().clear();
  }

  /// Number of resident hint entries, never above the configured capacity.
  #[must_use]
  pub fn len(&self) -> usize {
    self.inner.borrow().len()
  }

  /// Returns `true` when no hint is cached.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.inner.borrow().is_empty()
  }

  /// Configured maximum number of resident hint entries.
  #[must_use]
  pub fn capacity(&self) -> usize {
    self.inner.borrow().max_entry()
  }
}
