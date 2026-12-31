//! Thin per-core control-plane cache adapter backed by `size_lru::Lhd`.
//!
//! Entry capacity maps to a byte budget of one `ENTRY_OVERHEAD` share per
//! cached key, so eviction policy and removal callbacks come from `size_lru`.

use std::rc::Rc;

use size_lru::{ENTRY_OVERHEAD, Lhd, NoOnRm, OnRm};

use crate::gate::GateSlot;

/// Default per-core control-plane cache bound, sized above the 10k-child subtree fanout.
pub const DEFAULT_CACHE_CAP: usize = 16_384;

/// Converts an entry capacity into the byte budget charged by `size_lru::Lhd`.
#[inline]
fn cap_budget(cap: usize) -> usize {
  cap.saturating_mul(ENTRY_OVERHEAD as usize)
}

/// Bounded per-core cache wrapping `size_lru::Lhd` with unit-size entries.
pub(crate) struct PlaneCache<V, F = NoOnRm> {
  inner: Lhd<u64, V, F>,
}

impl<V> PlaneCache<V, NoOnRm> {
  /// Creates an empty cache bounded to `cap` entries (`0` disables caching).
  pub(crate) fn new(cap: usize) -> Self {
    Self {
      inner: Lhd::new(cap_budget(cap)),
    }
  }
}

impl<V, F> PlaneCache<V, F> {
  /// Returns the number of cached entries.
  #[inline]
  pub(crate) fn len(&self) -> usize {
    self.inner.len()
  }

  /// Returns whether `key` is currently cached without updating recency.
  #[inline]
  pub(crate) fn contains_key(&self, key: u64) -> bool {
    self.inner.peek(&key).is_some()
  }

  /// Returns an immutable reference to `key` without updating recency.
  #[inline]
  pub(crate) fn peek(&self, key: u64) -> Option<&V> {
    self.inner.peek(&key)
  }

  /// Looks up `key` and updates access statistics.
  #[inline]
  pub(crate) fn get(&mut self, key: u64) -> Option<&V> {
    self.inner.get(&key)
  }
}

impl<V, F> PlaneCache<V, F>
where
  F: OnRm<u64, Lhd<u64, V, F>>,
{
  /// Inserts or updates `key`; evicted entries are reported through `F`.
  #[inline]
  pub(crate) fn insert(&mut self, key: u64, val: V) {
    self.inner.set(key, val, 0);
  }

  /// Removes `key` from the cache if present, reporting through `F`.
  #[inline]
  pub(crate) fn remove(&mut self, key: u64) {
    self.inner.rm(&key);
  }

  /// Adjusts the entry capacity, evicting excess entries through `F`.
  #[inline]
  pub(crate) fn set_cap(&mut self, cap: usize) {
    self.inner.set_max(cap_budget(cap));
  }
}

/// Removal callback that invalidates cached gate slots on eviction or removal.
pub(crate) struct GateEvict;

impl OnRm<u64, Lhd<u64, Rc<GateSlot>, GateEvict>> for GateEvict {
  fn call(&mut self, key: &u64, cache: &Lhd<u64, Rc<GateSlot>, GateEvict>) {
    if let Some(slot) = cache.peek(key) {
      slot.invalidate();
    }
  }
}

/// Per-core gate cache that invalidates every slot it drops.
pub(crate) type GateCache = PlaneCache<Rc<GateSlot>, GateEvict>;

impl PlaneCache<Rc<GateSlot>, GateEvict> {
  /// Creates an empty gate cache bounded to `cap` entries (`0` disables caching).
  pub(crate) fn new_gate(cap: usize) -> Self {
    Self {
      inner: Lhd::with_on_rm(cap_budget(cap), GateEvict),
    }
  }
}
