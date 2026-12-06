//! Abort-on-drop guard for fan-out task handles.

use std::{collections::VecDeque, io};

use hio::JoinHandle;

/// Aborts every task handle that was not consumed when the guard drops.
///
/// Async fan-out paths return early on `AlreadyCommitted`, a failed sibling or
/// a cancelled caller; without the guard the remaining [`JoinHandle`]s are
/// merely detached and their remote RPCs keep running for nobody.
pub(crate) struct JoinGuard<T> {
  handle_li: VecDeque<JoinHandle<T>>,
}

impl<T: 'static> JoinGuard<T> {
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

  /// Awaits the next task in spawn order without removing it first.
  ///
  /// The handle stays in the queue until its output is taken. A caller that is
  /// cancelled while waiting therefore drops a guard that still owns the
  /// in-flight task, and `Drop` aborts it instead of detaching it.
  pub(crate) async fn join_next(&mut self) -> Option<io::Result<T>> {
    let joined = self.handle_li.front_mut()?.await;
    drop(self.handle_li.pop_front());
    Some(joined)
  }
}

impl<T> Drop for JoinGuard<T> {
  fn drop(&mut self) {
    for handle in self.handle_li.drain(..) {
      handle.abort();
    }
  }
}

impl<T: 'static> Default for JoinGuard<T> {
  fn default() -> Self {
    Self::new()
  }
}
