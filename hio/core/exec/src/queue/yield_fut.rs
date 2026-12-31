use super::*;

/// Future returned by [`yield_now`].
///
/// The future is `!Send`: it only marks a task header on the thread that polls
/// it. It reports `Pending` exactly once, so the task is re-polled after the
/// scheduler ran its siblings. When no task owns the polling waker, it reports
/// `Ready` immediately and touches no state.

#[derive(Debug)]

pub struct YieldNow {
  /// Set after the first poll, which is the one that yields.
  pub(crate) yielded: bool,
  /// Keeps the future `!Send + !Sync`.
  pub(crate) _marker: PhantomData<*mut ()>,
}

impl Unpin for YieldNow {}

impl Future for YieldNow {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let this = self.get_mut();
    if this.yielded {
      return Poll::Ready(());
    }
    this.yielded = true;
    let Some(hdr) = local_waker_hdr(cx.waker()).or_else(current_polled_task) else {
      if is_root_waker(cx.waker()) {
        cx.waker().wake_by_ref();
        return Poll::Pending;
      }
      // Polled outside any task, for example with `Waker::noop`.
      return Poll::Ready(());
    };
    // The flag survives the poll on purpose: the task is re-queued by the
    // scheduler after this method returned `Pending`, and that re-queue is the
    // moment the FIFO end must be chosen.
    slot_flag_set(hdr, slot_flag_get(hdr) | FLAG_YIELD_FIFO);
    cx.waker().wake_by_ref();
    Poll::Pending
  }
}
