//! Core-local ready-slot waker multiplexer for non-`'static` futures.
//!
//! A parent task driving multiple non-`'static` futures inside a single
//! `poll_fn` (for example per-connection futures borrowing a zone table or
//! abort token) allocates one [`WakeSlot`] per active slot. Each slot hands its
//! own [`Waker`] to its child future so only slots whose waker fired are
//! polled on the next wakeup, avoiding `O(N)` full-set scans over idle slots.
//!
//! The ready queue, the slot flags and the `RawWaker` vtable come from
//! [`hio_exec::sync_wake`], the one implementation the future combinators use
//! as well, so a child future may clone its waker and wake it from another core
//! or a blocking worker pool without the two layers diverging.

use alloc::vec::Vec;
use core::task::Waker;

use hio_exec::sync_wake::{self, Hub, Slot};

/// Per-slot wakeup handle owned alongside its child future.
///
/// Dropping the slot marks it dead so any outstanding waker clones held by
/// drivers, timers, or worker threads become no-ops before the child future is
/// dropped.
pub struct WakeSlot {
  target: Slot,
  waker: Waker,
}

impl WakeSlot {
  /// Returns the [`Waker`] bound to this slot.
  #[inline]
  pub fn waker(&self) -> &Waker {
    &self.waker
  }
}

impl Drop for WakeSlot {
  #[inline]
  fn drop(&mut self) {
    self.target.mark_dead();
  }
}

/// Ready-slot multiplexer tracking which child slots woke since the last parent
/// poll while permitting cross-thread wakeups through child [`Waker`] clones.
pub struct LocalWakeSet {
  hub: Hub,
}

impl LocalWakeSet {
  /// Creates an empty ready-slot multiplexer.
  #[inline]
  pub fn new() -> Self {
    Self {
      hub: sync_wake::new_hub(0),
    }
  }

  /// Stores `parent_waker` if changed so the next child wake notifies the
  /// parent task.
  #[inline]
  pub fn arm_parent(&self, parent_waker: &Waker) {
    self.hub.arm_parent(parent_waker);
  }

  /// Allocates a [`WakeSlot`] bound to `slot` index.
  pub fn alloc_slot(&self, slot: usize) -> WakeSlot {
    let (target, waker) = sync_wake::new_slot(&self.hub, slot);
    WakeSlot { target, waker }
  }

  /// Clears the queued flag on `slot` immediately before polling its child
  /// future so a wake arriving during the poll is preserved.
  #[inline]
  pub fn prepare_poll(slot: &WakeSlot) {
    slot.target.clear_queued();
  }

  /// Drains all currently ready slot indices into `out` and returns the count.
  #[inline]
  pub fn drain_ready(&self, out: &mut Vec<usize>) -> usize {
    out.clear();
    self.hub.drain_into(out)
  }
}

impl Default for LocalWakeSet {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}
