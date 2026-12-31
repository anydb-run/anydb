//! In-memory signal watch state of the chaos backend.
//!
//! Every watch lives in one slot of a free list, so opening and closing a
//! handle touches only plain memory. Deliveries and errors are latched per
//! slot, which keeps a transient signal from being lost between two awaits,
//! and the whole module stays on one thread without atomics so Miri can check
//! it under Tree Borrows.

use std::{
  cell::{Cell, RefCell},
  io,
  rc::{Rc, Weak},
  task::{Poll, Waker},
};

use hio_slab::{ReadyKey, SignalPoll, SignalTable};
use hio_trait::{
  IoError, IoResult, SignalKind, SignalSet, TXT_SIGNAL_EMPTY_SET, TXT_SIGNAL_UNSUPPORTED,
};

use crate::{driver::MockInner, error::err};

/// Builds the empty-selection error.
fn empty_err() -> IoError {
  err(io::ErrorKind::InvalidInput, TXT_SIGNAL_EMPTY_SET)
}

/// Builds the unsupported-kind error.
fn unsupported_err() -> IoError {
  err(io::ErrorKind::Unsupported, TXT_SIGNAL_UNSUPPORTED)
}

/// Signal bookkeeping shared by the driver and its watch handles via [`SignalTable`].
pub(crate) struct SignalState {
  /// Kinds the backend claims to deliver.
  supported: SignalSet,
  /// Shared slot table, local arm refcounts, generation tags and pending masks.
  table: SignalTable<io::ErrorKind>,
}

impl Default for SignalState {
  fn default() -> Self {
    Self {
      supported: SignalSet::ALL,
      table: SignalTable::new(),
    }
  }
}

impl SignalState {
  /// Replaces the set of kinds the backend reports as supported.
  pub(crate) fn set_supported(&mut self, set: SignalSet) {
    self.supported = set;
  }

  /// Union of the kinds covered by every live watch.
  pub(crate) fn armed_set(&self) -> SignalSet {
    self.table.armed_set()
  }

  /// Registers a watch over `set` and returns its generation-guarded key.
  pub(crate) fn open(&mut self, set: SignalSet) -> IoResult<ReadyKey> {
    if set.is_empty() {
      return Err(empty_err());
    }
    if !set.difference(self.supported).is_empty() {
      return Err(unsupported_err());
    }
    Ok(self.table.open(set))
  }

  /// Releases `key` when it still names a live watch.
  ///
  /// The waker registered by the released watch is handed back so the caller
  /// can wake it after the shared state borrow ends: releasing the watch must
  /// release the task parked in `signal_next`, or it would hang forever.
  pub(crate) fn close(&mut self, key: ReadyKey) -> Option<Waker> {
    self.table.release(key).1
  }

  /// Latches `kind` on every watch covering it and takes their wakers.
  pub(crate) fn inject(&mut self, kind: SignalKind) -> Vec<Waker> {
    let mut waker_li = Vec::new();
    self.table.deliver_signal(kind, &mut waker_li);
    waker_li
  }

  /// Latches `err_kind` on the watches covering `kind` and takes their wakers.
  ///
  /// The first fault latched before a watch drains wins; a later injection does
  /// not replace it, and among the watches the first one without an unconsumed
  /// fault receives the value.
  pub(crate) fn inject_err(&mut self, kind: SignalKind, err_kind: io::ErrorKind) -> Vec<Waker> {
    let mut waker_li = Vec::new();
    self.table.deliver_err(kind, err_kind, false, &mut waker_li);
    waker_li
  }

  /// Polls one watch, registering `waker` while it has nothing to report.
  ///
  /// The waker the slot no longer needs is handed back beside the result: it
  /// is stale once the await finishes and replaced once a different waker is
  /// registered, so the caller drops it after the shared state borrow ends.
  pub(crate) fn poll_next(
    &mut self,
    key: ReadyKey,
    waker: &Waker,
  ) -> (Poll<IoResult<SignalKind>>, Option<Waker>) {
    let (outcome, stale) = self.table.poll_next(key, waker);
    let poll = match outcome {
      SignalPoll::Ready(kind) => Poll::Ready(Ok(kind)),
      SignalPoll::Err(err_kind) => Poll::Ready(Err(IoError::from(io::Error::from(err_kind)))),
      SignalPoll::Pending => Poll::Pending,
      SignalPoll::Closed => Poll::Ready(Err(IoError::closed())),
    };
    (poll, stale)
  }

  /// Clears the waker of a cancelled await when it is still the registered one.
  ///
  /// The cleared waker is handed back so the caller can drop it after the
  /// shared state borrow ends.
  pub(crate) fn clear_waker(&mut self, key: ReadyKey, own: &Waker) -> Option<Waker> {
    self.table.clear_waker(key, own)
  }
}

/// Persistent in-memory watch handed out by [`crate::MockDriver`].
///
/// The handle holds only a weak reference, so a watch dropped after its driver
/// releases nothing and wakes nobody. Only one [`hio_trait::SignalDriver::signal_next`]
/// may be outstanding per handle; a second await replaces the registered waker.
pub struct MockSignal {
  /// Shared state of the owning driver.
  pub(crate) inner: Weak<RefCell<MockInner>>,
  /// Generation-guarded slot this handle owns.
  pub(crate) key: ReadyKey,
  /// Kinds requested when the watch was opened.
  set: SignalSet,
  /// Set once the slot has been released, so `Drop` stays idempotent.
  pub(crate) closed: Cell<bool>,
}

impl MockSignal {
  /// Creates a handle owning the already registered slot.
  pub(crate) fn new(inner: Weak<RefCell<MockInner>>, key: ReadyKey, set: SignalSet) -> Self {
    Self {
      inner,
      key,
      set,
      closed: Cell::new(false),
    }
  }

  /// Kinds requested when this watch was opened.
  pub fn set(&self) -> SignalSet {
    self.set
  }

  /// Shared state of the owning driver, when it is still alive.
  pub(crate) fn upgrade(&self) -> Option<Rc<RefCell<MockInner>>> {
    self.inner.upgrade()
  }

  /// Releases the slot through the owning driver and marks the handle closed.
  pub(crate) fn close(&self) {
    if self.closed.replace(true) {
      return;
    }
    let Some(inner) = self.inner.upgrade() else {
      return;
    };
    let mut inner = inner.borrow_mut();
    let stale = inner.signal.close(self.key);
    drop(inner);
    // Closing the watch must wake the task parked in `signal_next`: a real
    // backend reports EPOLLHUP when the signalfd closes, so dropping the
    // waker would park the waiter forever. The waker may own the task that
    // is dropping this handle, so it runs only after the borrow ends.
    if let Some(stale) = stale {
      stale.wake();
    }
  }
}

impl Drop for MockSignal {
  fn drop(&mut self) {
    self.close();
  }
}
