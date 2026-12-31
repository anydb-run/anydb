//! Async and blocking wait nodes.

use core::{
  cell::{Cell, UnsafeCell},
  marker::PhantomPinned,
  mem::offset_of,
  sync::atomic::{AtomicU8, Ordering},
  task::Waker,
};
use std::thread::{self, Thread};

use hio_slab::{LinkNode, LinkTarget};

use super::NODE_INIT;

/// Owner still parked: a waker may still hand it the wake token.
pub(crate) const BLOCK_WAITING: u8 = 0;
/// Waker handed the token over: the owner must pass it on unless it consumes an item.
pub(crate) const BLOCK_WOKEN: u8 = 1;

/// Stack-pinned blocking waiter node handed to a registry.
///
/// The waker copies the thread handle out under the registry mutex and then only
/// stores `BLOCK_WOKEN`, so no reference to this node survives that lock: the
/// owner may return as soon as it observes the state, with no second handshake.
#[repr(C)]
pub struct BlockNode {
  /// Intrusive links, touched only while the registry mutex is held.
  pub(crate) link: LinkNode,
  /// `BLOCK_WAITING` until a waker publishes `BLOCK_WOKEN`.
  pub(crate) state: AtomicU8,
  /// Handle unparked by the waker; copied out under the registry mutex.
  pub(crate) wake: Thread,
  _pin: PhantomPinned,
}

// SAFETY: links are mutated only under the registry mutex; `state` is atomic and
// `wake` is copied out under that mutex before the owner may leave.
unsafe impl Send for BlockNode {}
// SAFETY: concurrent access follows the registry mutex plus the `BLOCK_WOKEN`
// publish handshake above.
unsafe impl Sync for BlockNode {}

impl BlockNode {
  /// Builds an unregistered node bound to the calling thread.
  #[inline]
  pub fn new() -> Self {
    Self {
      link: LinkNode::new(),
      state: AtomicU8::new(BLOCK_WAITING),
      wake: thread::current(),
      _pin: PhantomPinned,
    }
  }

  /// Prepares the node for a fresh registration; call under the registry mutex.
  #[inline]
  pub(crate) fn reset(&self) {
    self.state.store(BLOCK_WAITING, Ordering::Release);
  }

  /// `true` once a waker claimed the handoff.
  #[inline]
  pub(crate) fn woken(&self) -> bool {
    self.state.load(Ordering::Acquire) == BLOCK_WOKEN
  }

  /// Publishes the handoff a waker prepared under the registry mutex.
  #[inline]
  pub(crate) fn publish_wake(&self) {
    self.state.store(BLOCK_WOKEN, Ordering::Release);
  }
}

impl Default for BlockNode {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Uniform wake handle routing `hio_exec` tasks to 0-atomic LIFO push when on home core.
pub(crate) enum WaitHandle {
  Std(Waker),
  #[cfg(feature = "rt")]
  Hio(hio_exec::TaskWakeRef),
}

impl WaitHandle {
  #[inline]
  pub(crate) fn from_waker(waker: &Waker) -> Self {
    #[cfg(feature = "rt")]
    if let Some(twr) = hio_exec::TaskWakeRef::try_from_waker(waker) {
      return Self::Hio(twr);
    }
    Self::Std(waker.clone())
  }

  #[inline]
  pub(crate) fn will_wake(&self, waker: &Waker) -> bool {
    match self {
      Self::Std(w) => w.will_wake(waker),
      #[cfg(feature = "rt")]
      Self::Hio(twr) => twr.will_wake(waker),
    }
  }

  #[inline]
  pub(crate) fn wake(self) {
    match self {
      Self::Std(w) => w.wake(),
      #[cfg(feature = "rt")]
      Self::Hio(twr) => twr.wake(),
    }
  }
}

#[inline]
pub(crate) fn replace_wait_handle(
  slot: &mut Option<WaitHandle>,
  waker: &Waker,
) -> Option<WaitHandle> {
  match slot.as_ref() {
    Some(existing) if existing.will_wake(waker) => None,
    _ => slot.replace(WaitHandle::from_waker(waker)),
  }
}

#[inline]
pub(crate) unsafe fn node_waker(node: *mut WaitNode) -> *mut Option<WaitHandle> {
  // SAFETY: caller holds `MultiWait`'s mutex cleanly while `node` is pinned.
  unsafe { (*node).waker.get() }
}

/// Stack-pinned or future-pinned intrusive async wait node requiring zero heap allocation.
#[repr(C)]
pub struct WaitNode {
  pub(crate) link: LinkNode,
  pub(crate) state: AtomicU8,
  waker: UnsafeCell<Option<WaitHandle>>,
  /// Thread that registered this node, valid while it stays linked under the
  /// registry mutex.
  pub(crate) tid: Cell<u64>,
  _pin: PhantomPinned,
}

// SAFETY: `link`, `waker` and the non-atomic `tid` cell are touched only under
// `MultiWait::inner`'s mutex: `reg_async` writes `tid`, `wake_one` reads it, and
// both hold that lock; `state` uses atomic synchronization across threads.
unsafe impl Send for WaitNode {}
// SAFETY: shared access is serialized by `MultiWait::inner`'s mutex for `link`,
// `waker` and `tid`, while `state` is atomic and the `NODE_WOKEN` / `NODE_CLOSED`
// handoff is published under that mutex before the pinned owner may drop the node.
unsafe impl Sync for WaitNode {}

impl WaitNode {
  /// Creates an unlinked wait node for stack-pinned async `Future` registration.
  #[inline]
  pub const fn new_async() -> Self {
    Self {
      link: LinkNode::new(),
      state: AtomicU8::new(NODE_INIT),
      waker: UnsafeCell::new(None),
      tid: Cell::new(0),
      _pin: PhantomPinned,
    }
  }

  /// Reads the current node state (`NODE_INIT`, `NODE_WAIT`, `NODE_WOKEN`, `NODE_CLOSED`).
  #[inline]
  pub fn status(&self) -> u8 {
    self.state.load(Ordering::Acquire)
  }
}

// SAFETY: `link` is the first field of both `#[repr(C)]` nodes, so its offset is
// fixed at zero and matches the pointer cast the list performs.
unsafe impl LinkTarget for BlockNode {
  const NODE_OFFSET: usize = offset_of!(BlockNode, link);
}

// SAFETY: `link` is the first field of the `#[repr(C)]` node as well.
unsafe impl LinkTarget for WaitNode {
  const NODE_OFFSET: usize = offset_of!(WaitNode, link);
}
