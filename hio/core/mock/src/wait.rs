//! Cancellation guard and event-slot machinery shared by the mock watch waits.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  io,
  rc::{Rc, Weak},
  task::Waker,
};

use hio_slab::{GenSlab, ReadyKey, wait::WaitSet};
use hio_trait::IoError;

use crate::{
  driver::{MockDriver, MockInner, wake_all},
  error::err,
};

/// Runs one cleanup action when a wait future is dropped before completing.
///
/// Every mock watch wait parks its waker in a [`WaitSet`] under a stable wait id,
/// so the cleanup removes exactly that registration. The guard owns no driver
/// borrow itself; the closure it runs takes a short-lived `borrow_mut` and
/// returns any displaced waker, which then drops outside the borrow.
pub(crate) struct WaitGuard<F: FnOnce()> {
  /// Cleanup still owed, or `None` after the wait completed.
  cleanup: Option<F>,
}

impl<F: FnOnce()> WaitGuard<F> {
  /// Arms the guard around one wait registration.
  pub(crate) fn new(cleanup: F) -> Self {
    Self {
      cleanup: Some(cleanup),
    }
  }

  /// Keeps the registration because the wait already delivered its result.
  pub(crate) fn disarm(&mut self) {
    self.cleanup = None;
  }
}

impl<F: FnOnce()> Drop for WaitGuard<F> {
  fn drop(&mut self) {
    if let Some(cleanup) = self.cleanup.take() {
      cleanup();
    }
  }
}

/// Queued events and parked waits of one simulated event watch.
pub(crate) struct EventSlot<T> {
  /// Events routed to this watch and not drained yet.
  pub(crate) queue: VecDeque<T>,
  /// Tasks parked in the matching `*_watch_next`, one registration per wait.
  pub(crate) wait: WaitSet,
}

impl<T> EventSlot<T> {
  /// Creates an empty slot.
  pub(crate) fn new() -> Self {
    Self {
      queue: VecDeque::new(),
      wait: WaitSet::new(),
    }
  }

  /// Opens one empty slot in `slab`.
  pub(crate) fn insert(slab: &mut GenSlab<Self>) -> ReadyKey {
    slab.insert(Self::new())
  }

  /// Releases one slot and hands back every parked waker.
  ///
  /// The caller wakes the wakers after the borrow ends: closing the watch must
  /// release the task parked in the matching wait, or it would hang forever.
  pub(crate) fn remove(slab: &mut GenSlab<Self>, key: ReadyKey) -> Vec<Waker> {
    let Some(mut slot) = slab.remove(key) else {
      return Vec::new();
    };
    let mut waker_li = Vec::new();
    slot.wait.drain(&mut waker_li);
    waker_li
  }

  /// Appends one event.
  pub(crate) fn push(&mut self, ev: T) {
    self.queue.push_back(ev);
  }

  /// Moves every parked waker of this watch to `out_li`.
  pub(crate) fn drain_wait(&mut self, out_li: &mut Vec<Waker>) {
    self.wait.drain(out_li);
  }
}

/// One generation-tagged mock watch handle over an [`EventSlot`].
pub(crate) struct WatchHandle {
  /// Slot key, so a reused index never aliases an old watch.
  pub(crate) key: ReadyKey,
  /// Idempotent close flag.
  closed: Cell<bool>,
  /// Loop this handle belongs to, or empty once it was dropped.
  inner: Weak<RefCell<MockInner>>,
  /// Detaches the key from the table that owns it.
  remove: fn(&mut MockInner, ReadyKey) -> Vec<Waker>,
}

impl WatchHandle {
  /// Wraps `key` in a handle that detaches itself through `remove`.
  pub(crate) fn new(
    key: ReadyKey,
    inner: &Rc<RefCell<MockInner>>,
    remove: fn(&mut MockInner, ReadyKey) -> Vec<Waker>,
  ) -> Self {
    Self {
      key,
      closed: Cell::new(false),
      inner: Rc::downgrade(inner),
      remove,
    }
  }

  /// Detaches the slot, waking every task parked in the matching wait.
  pub(crate) fn close_inner(&self) {
    if self.closed.get() {
      return;
    }
    let waker_li = if let Some(inner_rc) = self.inner.upgrade() {
      let mut inner = inner_rc.borrow_mut();
      self.closed.set(true);
      (self.remove)(&mut inner, self.key)
    } else {
      self.closed.set(true);
      Vec::new()
    };
    // Closing the watch must wake every task parked in the matching wait: a real
    // backend reports HUP when the watch descriptor closes, so dropping the
    // wakers would park the waiters forever. The state borrow already ended
    // above, so waking cannot re-enter the borrowed state.
    wake_all(waker_li);
  }

  /// Reports why this handle cannot be polled on `driver`, if it cannot.
  pub(crate) fn check_open(
    &self,
    driver: &MockDriver,
    foreign_msg: &'static str,
  ) -> Result<(), IoError> {
    if self.closed.get() {
      return Err(IoError::closed());
    }
    let Some(owner) = self.inner.upgrade() else {
      // The driver itself is gone, so the handle it handed out is dead too.
      return Err(IoError::closed());
    };
    if !Rc::ptr_eq(&owner, driver.inner()) {
      return Err(err(io::ErrorKind::InvalidInput, foreign_msg));
    }
    Ok(())
  }
}

impl Drop for WatchHandle {
  fn drop(&mut self) {
    self.close_inner();
  }
}
