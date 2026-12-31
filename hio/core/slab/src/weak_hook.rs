//! Weak hook registry shared by pools and loops.
//!
//! A long-lived owner registers a [`Weak`] handle instead of a strong one, so
//! the hook never extends the life of the object it names. The list upgrades a
//! hook only while running a turn and prunes the ones whose owner already
//! dropped, which keeps the registry allocation bounded by the number of live
//! hooks rather than by the number ever registered. One scratch buffer keeps
//! the strong handles of the current drain, so a steady turn allocates nothing.

use alloc::{
  rc::{Rc, Weak},
  vec::Vec,
};
use core::mem::take;

use hio_trait::ReclaimHook;

/// Capacity an idle list keeps before releasing its allocations.
pub const IDLE_CAP: usize = 8;

/// Registry of `Weak<T>` hooks with dead-entry pruning.
///
/// `T` may be unsized, so one list can hold `Weak<dyn Trait>` hooks. The list
/// is `no_std` + `alloc` compatible and stays single-core via `alloc::rc`.
pub struct WeakHookList<T: ?Sized> {
  /// Hooks registered by the owners of one loop.
  hook_li: Vec<Weak<T>>,
  /// Strong handles of the current drain, kept between turns.
  live_li: Vec<Rc<T>>,
}

impl<T: ?Sized> WeakHookList<T> {
  /// Creates an empty registry that allocates nothing.
  #[inline]
  pub const fn new() -> Self {
    Self {
      hook_li: Vec::new(),
      live_li: Vec::new(),
    }
  }

  /// Registers one weak hook.
  #[inline]
  pub fn register(&mut self, hook: Weak<T>) {
    self.hook_li.push(hook);
  }

  /// Registers one hook through its strong handle.
  #[inline]
  pub fn register_rc(&mut self, hook: &Rc<T>) {
    self.register(Rc::downgrade(hook));
  }

  /// Whether no hook is registered, live or stale.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.hook_li.is_empty()
  }

  /// Number of registered entries, live or stale.
  #[inline]
  pub fn len(&self) -> usize {
    self.hook_li.len()
  }

  /// Upgrades every live hook into `out` while keeping live entries registered.
  ///
  /// Dead hooks are pruned in place during the same pass, so live owners stay
  /// registered across turns without `Weak` re-insertion or scratch allocation.
  pub fn upgrade_into(&mut self, out: &mut Vec<Rc<T>>) {
    out.clear();
    self.hook_li.retain(|hook| match hook.upgrade() {
      Some(live) => {
        out.push(live);
        true
      }
      None => false,
    });
  }

  /// Upgrades every live hook into a fresh list while keeping live entries registered.
  ///
  /// Useful when the caller only upgrades occasionally (such as idle reclaim)
  /// and runs the upgraded hooks after dropping the registry borrow.
  pub fn upgrade_all(&mut self) -> Vec<Rc<T>> {
    // Lazy growth: every hook may already be dead, so the count is only an
    // upper bound and a zero-capacity start avoids a wasted allocation.
    let mut live_li = Vec::new();
    self.upgrade_into(&mut live_li);
    live_li
  }

  /// Upgrades every live hook into the reusable scratch buffer and prunes dead ones.
  ///
  /// The caller runs the returned hooks after the owning loop borrow ended,
  /// clears the buffer there and only then hands it back with
  /// [`Self::give_back`]. Clearing outside any borrow means dropping the last
  /// `Rc` cannot re-enter a loop that still holds this list borrowed. Live
  /// entries remain registered in place, so a re-entrant registration or the
  /// next turn sees the complete registry without re-inserting handles.
  pub fn take_live(&mut self) -> Vec<Rc<T>> {
    let mut live_li = take(&mut self.live_li);
    self.upgrade_into(&mut live_li);
    live_li
  }

  /// Returns a drained buffer to the list.
  ///
  /// The caller must clear the buffer outside any borrow before calling this.
  /// A callback may have entered the loop and installed its own scratch buffer,
  /// so the larger of the two is kept and a smaller returned buffer never
  /// replaces it.
  pub fn give_back(&mut self, live_li: Vec<Rc<T>>) {
    debug_assert!(
      live_li.is_empty(),
      "give_back expects the caller-cleared buffer"
    );
    if self.live_li.capacity() < live_li.capacity() {
      self.live_li = live_li;
    }
  }

  /// Drops stale hooks and runs `run` on every live hook.
  ///
  /// The hook stays registered while its callback runs, so the next turn sees
  /// it again without re-insertion. The scratch buffer is taken out and put
  /// back, so a steady turn performs no heap allocation. A callback that needs
  /// to re-enter the loop must use [`Self::take_live`] and [`Self::give_back`]
  /// instead, so the list is not borrowed across the callback.
  pub fn drain_with(&mut self, mut run: impl FnMut(&T)) {
    let mut live_li = self.take_live();
    for hook in &live_li {
      run(hook);
    }
    live_li.clear();
    self.give_back(live_li);
  }

  /// Drops stale hooks and shrinks allocations that dwarf `cap` and the live set.
  pub fn reclaim_idle_with(&mut self, cap: usize) {
    self.hook_li.retain(|hook| hook.strong_count() != 0);
    let len = self.hook_li.len();
    let cap_now = self.hook_li.capacity();
    // Keep `cap` slack for churn, but never retain a peak-sized buffer once the
    // live set shrinks below a quarter of it.
    if cap_now > cap && cap_now > len.saturating_mul(4) {
      self.hook_li.shrink_to(cap.max(len.saturating_mul(2)));
    }
    // The snapshot is cleared after every dispatch, so its length always reads
    // zero and says nothing about the next turn. Keep the capacity the live
    // hooks need and shrink only when the buffer dwarfs the live set.
    let live_cap = self.live_li.capacity();
    if live_cap > cap && live_cap > len.saturating_mul(4) {
      self.live_li.shrink_to(cap.max(len.saturating_mul(2)));
    }
  }

  /// Drops stale hooks and shrinks allocations far beyond [`IDLE_CAP`] and the live set.
  #[inline]
  pub fn reclaim_idle(&mut self) {
    self.reclaim_idle_with(IDLE_CAP);
  }

  /// Whether an allocation exceeds `cap` and dwarfs the live hook set.
  ///
  /// Mirrors the threshold of [`Self::reclaim_idle_with`], so a registry sized
  /// to its live hooks reports no idle capacity and the loop skips a reclaim.
  #[inline]
  pub fn has_idle_capacity_with(&self, cap: usize) -> bool {
    let live_len = self
      .hook_li
      .iter()
      .filter(|hook| hook.strong_count() != 0)
      .count();
    let max_keep = live_len.saturating_mul(4);
    let hook_cap = self.hook_li.capacity();
    let live_cap = self.live_li.capacity();
    (hook_cap > cap && hook_cap > max_keep) || (live_cap > cap && live_cap > max_keep)
  }

  /// Whether an allocation exceeds [`IDLE_CAP`] and dwarfs the live hook set.
  #[inline]
  pub fn has_idle_capacity(&self) -> bool {
    self.has_idle_capacity_with(IDLE_CAP)
  }

  /// Drops every hook, live or stale.
  #[inline]
  pub fn clear(&mut self) {
    self.hook_li.clear();
    self.live_li.clear();
  }
}

impl<T: ReclaimHook + ?Sized> WeakHookList<T> {
  /// Whether any live hook still owns reclaimable memory.
  ///
  /// Stale entries are skipped without pruning, so the common clean state costs
  /// one failed upgrade per registered hook and nothing else.
  pub fn has_reclaim(&self) -> bool {
    self
      .hook_li
      .iter()
      .any(|hook| hook.upgrade().is_some_and(|live| live.has_reclaim()))
  }
}

impl<T: ?Sized> Default for WeakHookList<T> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}
