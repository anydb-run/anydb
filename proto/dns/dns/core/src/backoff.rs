//! Bounded jittered backoff shared by conflict retry loops.

use core::{future::poll_fn, task::Poll};

/// Waits one bounded jittered delay before retrying a `KvErr::Conflict` commit.
///
/// An active `hio_exec` context reuses the shared controller backoff timer;
/// manual pollers without an executor context yield once while notifying the
/// polling waker so the competing transaction can progress.
pub async fn conflict_backoff_wait(attempt: u32) {
  if hio_exec::try_now_ns().is_ok() {
    let _ = hio_ctrl::cas_backoff_wait_ns(attempt, None).await;
    return;
  }
  yield_once().await;
}

async fn yield_once() {
  let mut yielded = false;
  poll_fn(|cx| {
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
