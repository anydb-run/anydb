//! Per-worker shutdown completion signal observed by [`crate::Sharded::stop`].

use core::{
  sync::atomic::{AtomicBool, Ordering, fence},
  task::{Poll, Waker},
};

use crate::wake_slot::WakeSlot;

/// One worker's shutdown completion signal observed by [`crate::Sharded::stop`].
///
/// `done` is published before the waiter is taken, and a poll rechecks it after
/// storing its waker, so a completion that lands between the two reads either
/// wakes the stored waker or is observed by the second read. Re-polling the
/// same signal is therefore always safe.
pub(super) struct DoneSignal {
  done: AtomicBool,
  /// Waker registered by the poll that is still waiting, shared with the
  /// [`WakeSlot`] adapter used by the shard loops.
  waiter: WakeSlot,
}

impl DoneSignal {
  pub(super) fn new() -> Self {
    Self {
      done: AtomicBool::new(false),
      waiter: WakeSlot::new(),
    }
  }

  pub(super) fn mark_done(&self) {
    self.done.store(true, Ordering::Release);
    // Store-then-load Dekker edge with `poll_done`: the fence orders this
    // publish before the waiter take, so a poll that registered its waker
    // either observes `done` or leaves a waker for this take to wake.
    fence(Ordering::SeqCst);
    self.waiter.notify();
  }

  pub(super) fn poll_done(&self, waker: &Waker) -> Poll<()> {
    if self.done.load(Ordering::Acquire) {
      return Poll::Ready(());
    }
    self.waiter.register(waker);
    // See `mark_done`: the fence makes the second read a SeqCst load in the
    // two-variable Dekker protocol, so a concurrent completion can neither be
    // observed as `false` here nor miss the stored waker above.
    fence(Ordering::SeqCst);
    if self.done.load(Ordering::Acquire) {
      self.waiter.disarm();
      return Poll::Ready(());
    }
    Poll::Pending
  }
}

/// Marks its shard's [`DoneSignal`] when the worker thread leaves.
///
/// Living longer than the executor and the service, it runs on the normal path
/// and during an unwind, so `stop` can never wait on a thread that already left.
pub(super) struct DoneGuard<'a> {
  sig: &'a DoneSignal,
}

impl<'a> DoneGuard<'a> {
  pub(super) fn new(sig: &'a DoneSignal) -> Self {
    Self { sig }
  }
}

impl Drop for DoneGuard<'_> {
  fn drop(&mut self) {
    self.sig.mark_done();
  }
}
