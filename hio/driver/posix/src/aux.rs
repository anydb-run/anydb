//! Auxiliary drain hooks shared by the readiness loops.
//!
//! A pool owned by a loop registers a weak hook instead of arming a timer:
//! the loop drains every hook before it sleeps and again after it wakes, so an
//! item pushed on the loop thread never waits for a timeout, and an item pushed
//! from another thread rides the wake-up that arrives anyway.

use std::{
  rc::{Rc, Weak},
  task::Waker,
};

use hio_slab::WeakHookList;
pub(crate) use hio_trait::AuxDrain;

/// Weak registry of auxiliary drains owned by one loop.
///
/// The registry, the upgrade scratch buffer and the idle reclaim policy are the
/// shared [`WeakHookList`], so this type only names the unsized hook and keeps
/// the capacity threshold an idle loop is woken with. The hooks are upgraded
/// and the dead ones pruned into the scratch buffer, so a callback runs after
/// the loop borrow ended and may enter the loop again.
pub struct AuxList {
  /// Hooks registered by the pools of the loop.
  hook_li: WeakHookList<dyn AuxDrain>,
}

impl AuxList {
  /// Empty registry with an unallocated scratch buffer.
  #[inline]
  pub const fn new() -> Self {
    Self {
      hook_li: WeakHookList::new(),
    }
  }

  /// Adds one weak hook.
  #[inline]
  pub fn register(&mut self, hook: Weak<dyn AuxDrain>) {
    self.hook_li.register(hook);
  }

  /// Whether no hook was ever registered.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.hook_li.is_empty()
  }

  /// Whether a buffer of the registry grew past `cap` while idle.
  #[inline]
  pub fn has_idle_capacity(&self, cap: usize) -> bool {
    self.hook_li.has_idle_capacity_with(cap)
  }

  /// Drops dead hooks and releases allocations grown past `cap`.
  #[inline]
  pub fn reclaim_idle(&mut self, cap: usize) {
    self.hook_li.reclaim_idle_with(cap);
  }

  /// Upgrades every live hook into the scratch buffer and prunes dead ones.
  ///
  /// The caller runs the returned hooks after the loop borrow ended, clears
  /// the buffer there and only then hands it back with [`Self::give_back`], so
  /// dropping the last hook cannot re-enter a loop that still holds this
  /// registry borrowed. Live entries remain registered in place so a re-entrant
  /// registration or subsequent turn sees the complete registry without
  /// re-inserting handles.
  #[inline]
  pub fn take_live(&mut self) -> Vec<Rc<dyn AuxDrain>> {
    self.hook_li.take_live()
  }

  /// Returns the drained buffer to the registry.
  ///
  /// The caller must clear the buffer outside any borrow before calling this.
  /// A callback may have entered the loop and installed its own scratch buffer,
  /// so the larger of the two is kept and a smaller returned buffer never
  /// replaces it.
  #[inline]
  pub fn give_back(&mut self, live_li: Vec<Rc<dyn AuxDrain>>) {
    self.hook_li.give_back(live_li);
  }
}

impl Default for AuxList {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Wakes every task collected by one loop turn.
///
/// Wakers run after the loop borrow ends, so a woken task may enter the loop
/// again; the emptied list keeps its allocation for the next turn.
pub fn wake_li(waker_li: &mut Vec<Waker>) {
  for waker in waker_li.drain(..) {
    waker.wake();
  }
}
