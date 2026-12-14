//! Abort-on-drop guard for fan-out task handles.

use core::{
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
};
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

  /// Awaits the next completed task in any order.
  ///
  /// Polling every resident handle instead of awaiting the front one removes
  /// head-of-line blocking: a slow first region no longer hides a sibling that
  /// already finished. A handle stays in the queue until its output is taken,
  /// so a caller cancelled while waiting drops a guard that still owns every
  /// in-flight task and `Drop` aborts them.
  pub(crate) async fn join_next(&mut self) -> Option<io::Result<T>> {
    if self.handle_li.is_empty() {
      return None;
    }
    if let Some(idx) = self.handle_li.iter().position(JoinHandle::is_finished) {
      let handle = self.handle_li.remove(idx)?;
      return Some(handle.await);
    }
    let (idx, joined) = poll_fn(|cx| {
      for (idx, handle) in self.handle_li.iter_mut().enumerate() {
        if let Poll::Ready(joined) = Pin::new(handle).poll(cx) {
          return Poll::Ready((idx, joined));
        }
      }
      Poll::Pending
    })
    .await;
    drop(self.handle_li.remove(idx));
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
