//! Shared idle-time reclaim adapter for bounded caches.

use core::{cell::RefCell, hash::Hash};
use std::rc::Rc;

use hio_trait::ReclaimHook;
use wsieve::WSieve;

/// Cache operations required by [`CacheReclaimHook`].
pub trait ReclaimCache {
  /// Entry produced by trimming and passed to an optional eviction observer.
  type Evicted;

  /// Maximum number of resident entries.
  fn max_entry(&self) -> usize;

  /// Current number of resident entries.
  fn len(&self) -> usize;

  /// Whether the cache currently holds no entries.
  #[inline]
  fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Evicts entries until `len() <= target`, returning the evicted entries.
  fn trim_to_len(&mut self, target: usize) -> Vec<Self::Evicted>;

  /// Releases backing allocations once the cache is empty.
  fn shrink_to_fit(&mut self);
}

impl<K: Hash + Eq, V> ReclaimCache for WSieve<K, V> {
  type Evicted = (K, V, usize);

  #[inline]
  fn max_entry(&self) -> usize {
    WSieve::max_entry(self)
  }

  #[inline]
  fn len(&self) -> usize {
    WSieve::len(self)
  }

  fn trim_to_len(&mut self, target: usize) -> Vec<Self::Evicted> {
    WSieve::trim_to_len(self, target)
  }

  fn shrink_to_fit(&mut self) {
    WSieve::shrink_to_fit(self);
  }
}

/// Idle reclaim hook trimming a bounded cache to half its capacity.
///
/// The optional observer receives one slice per reclaim pass, so hot callers
/// pay nothing when no secondary index needs to follow the evicted keys.
pub struct CacheReclaimHook<C, F> {
  cache: Rc<RefCell<C>>,
  on_evict: Option<F>,
}

impl<C: ReclaimCache> CacheReclaimHook<C, fn(&[C::Evicted])> {
  /// Creates a hook without an eviction observer.
  pub fn new(cache: Rc<RefCell<C>>) -> Self {
    Self {
      cache,
      on_evict: None,
    }
  }
}

impl<C: ReclaimCache, F: Fn(&[C::Evicted])> CacheReclaimHook<C, F> {
  /// Creates a hook that notifies `on_evict` after each non-empty trim.
  pub fn with_on_evict(cache: Rc<RefCell<C>>, on_evict: F) -> Self {
    Self {
      cache,
      on_evict: Some(on_evict),
    }
  }
}

impl<C, F> ReclaimHook for CacheReclaimHook<C, F>
where
  C: ReclaimCache,
  F: Fn(&[C::Evicted]),
{
  fn on_reclaim(&self, _now_ns: u64) {
    let evicted = {
      let mut cache = self.cache.borrow_mut();
      let target = cache.max_entry() / 2;
      let evicted = cache.trim_to_len(target);
      if cache.is_empty() {
        cache.shrink_to_fit();
      }
      evicted
    };
    if let Some(on_evict) = &self.on_evict
      && !evicted.is_empty()
    {
      on_evict(&evicted);
    }
  }

  fn has_reclaim(&self) -> bool {
    let cache = self.cache.borrow();
    cache.len() > cache.max_entry() / 2
  }
}
