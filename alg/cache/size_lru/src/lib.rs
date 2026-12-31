//! Size-aware LRU cache using LHD eviction.
//!
//! LHD estimates each entry's hit density from access history and evicts the
//! lowest-density entry per byte. With well-distributed fixed-size keys, lookup
//! and removal take expected O(1) time. A write evicting e entries costs
//! expected amortized O(1 + e), excluding callbacks and destructors.
//!
//! # Example
//!
//! ```
//! use size_lru::Lhd;
//!
//! let mut cache: Lhd<String, Vec<u8>> = Lhd::new(1024);
//! cache.set("key".into(), vec![1, 2, 3], 3);
//! assert_eq!(cache.get("key"), Some(&vec![1, 2, 3]));
//! assert_eq!(cache.peek("key"), Some(&vec![1, 2, 3]));
//! cache.rm("key");
//! assert!(cache.is_empty());
//! ```

use std::{borrow::Borrow, hash::Hash};

mod lhd;
mod mem;
mod no;

#[cfg(all(feature = "wasm", target_arch = "wasm32", target_os = "unknown"))]
mod wasm;

pub use lhd::{ENTRY_OVERHEAD, Lhd};
#[cfg(feature = "sys-probe")]
pub use mem::SysMemProbe;
pub use mem::{AdaptiveBudget, AdaptiveCfg, MemProbe};
pub use no::NoCache;

/// Callback invoked before an entry is removed or evicted.
///
/// An in-budget overwrite does not call it. An oversized overwrite removes
/// the old entry and invokes the callback.
pub trait OnRm<K, C> {
  /// Receives the removed key and a read-only cache used to peek its value.
  fn call(&mut self, key: &K, cache: &C);
}

/// No-op removal callback.
pub struct NoOnRm;

impl<K, C> OnRm<K, C> for NoOnRm {
  #[inline(always)]
  fn call(&mut self, _: &K, _: &C) {}
}

/// Common interface for size-aware caches.
pub trait SizeLru<K, V> {
  /// Gets a value and updates access statistics.
  fn get<Q>(&mut self, key: &Q) -> Option<&V>
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized;

  /// Peeks at a value without updating access statistics.
  fn peek<Q>(&self, key: &Q) -> Option<&V>
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized;

  /// Inserts or updates an entry with an explicit payload size.
  fn set(&mut self, key: K, val: V, size: u32);

  /// Removes an entry by key.
  fn rm<Q>(&mut self, key: &Q)
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized;

  /// Total bytes currently accounted.
  fn size(&self) -> usize;

  /// Current maximum byte budget.
  fn max(&self) -> usize;

  /// Updates the maximum byte budget, immediately evicting entries if needed.
  fn set_max(&mut self, max: usize);

  /// Number of entries.
  fn len(&self) -> usize;

  /// Returns `true` when there are no entries.
  #[inline]
  fn is_empty(&self) -> bool {
    self.len() == 0
  }
}
