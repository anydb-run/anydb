//! Cooperative single-yield helper shared by every hio layer.

use core::{future::poll_fn, task::Poll};

/// Yields once to the caller's executor.
///
/// The first poll wakes the current task and returns [`Poll::Pending`], so the
/// executor gets one scheduling turn for its siblings; the next poll completes
/// with [`Poll::Ready`].
pub async fn yield_once() {
  let mut yielded = false;
  poll_fn(move |cx| {
    if yielded {
      Poll::Ready(())
    } else {
      yielded = true;
      cx.waker().wake_by_ref();
      Poll::Pending
    }
  })
  .await;
}
