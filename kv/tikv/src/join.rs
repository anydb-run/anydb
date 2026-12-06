//! Abort-on-drop guard for fan-out task handles.

use std::collections::VecDeque;

use hio::JoinHandle;

/// Aborts every task handle that was not consumed when the guard drops.
///
/// Async fan-out paths return early on `AlreadyCommitted`, a failed sibling or
/// a cancelled caller; without the guard the remaining [`JoinHandle`]s are
/// merely detached and their remote RPCs keep running for nobody.
pub(crate) struct JoinGuard<T> {
  handle_li: VecDeque<JoinHandle<T>>,
}

impl<T> JoinGuard<T> {
  /// Creates an empty guard.
  pub(crate) fn new() -> Self {
    Self {
      handle_li: VecDeque::new(),
    }
  }

  /// Adds one spawned task to the guard.
  pub(crate) fn push(&mut self, handle: JoinHandle<T>) {
    self.handle_li.push_back(handle);
  }

  /// Takes the next task in spawn order, leaving the rest guarded.
  pub(crate) fn next_handle(&mut self) -> Option<JoinHandle<T>> {
    self.handle_li.pop_front()
  }
}

impl<T> Drop for JoinGuard<T> {
  fn drop(&mut self) {
    for handle in self.handle_li.drain(..) {
      handle.abort();
    }
  }
}

impl<T> Default for JoinGuard<T> {
  fn default() -> Self {
    Self::new()
  }
}
