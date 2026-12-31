//! Waker a bare-metal waiter keeps for its own drop path.

use core::task::Waker;

/// A pending poll stores the task waker so a drop can clear exactly that waker
/// from its driver. Re-storing the same task's waker skips the clone, so an
/// idle re-poll costs no atomic reference-count traffic.
pub(crate) struct OwnWaker {
  /// Waker of the task the current wait belongs to.
  w: Option<Waker>,
}

impl OwnWaker {
  /// An empty guard for a future that has not parked yet.
  #[inline]
  pub(crate) const fn new() -> Self {
    Self { w: None }
  }

  /// Stores `waker`, skipping the clone when it already names the same task.
  #[inline]
  pub(crate) fn track(&mut self, waker: &Waker) {
    if !self.w.as_ref().is_some_and(|own| own.will_wake(waker)) {
      self.w = Some(waker.clone());
    }
  }

  /// Forgets the waker after a poll resolved.
  #[inline]
  pub(crate) fn clear(&mut self) {
    self.w = None;
  }

  /// Takes the waker for the drop path.
  #[inline]
  pub(crate) fn take(&mut self) -> Option<Waker> {
    self.w.take()
  }
}
