use super::*;

/// Returns `true` if `waker` is a no-op waker.
///
/// `core::task::Waker::noop()` promotes a `const` `RawWakerVTable` per CGU/crate,
/// so `will_wake(Waker::noop())` returns `false` across crate boundaries;
/// checking `waker.data().is_null()` identifies `Waker::noop()` reliably
/// (all real executor and test wakers carry a non-null pointer).
#[inline]
fn is_noop_waker(waker: &Waker) -> bool {
  waker.will_wake(Waker::noop()) || waker.data().is_null()
}

/// Future returned by [`yield_now`].
///
/// The future is `!Send`: it marks a task header when polled directly inside an
/// executor task, and falls back to waking the supplied non-noop waker (for
/// example a combinator slot waker or root future waker) so nested combinators
/// can interleave sibling futures. It reports `Pending` exactly once; when
/// polled with `Waker::noop()`, it reports `Ready` immediately and touches no
/// state.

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
      if is_noop_waker(cx.waker()) {
        // Polled with a no-op waker outside any task; yielding cannot re-schedule.
        return Poll::Ready(());
      }
      cx.waker().wake_by_ref();
      return Poll::Pending;
    };
    // The flag survives the poll on purpose: the task is re-queued by the
    // scheduler after this method returned `Pending`, and that re-queue is the
    // moment the FIFO end must be chosen.
    slot_flag_set(hdr, slot_flag_get(hdr) | FLAG_YIELD_FIFO);
    cx.waker().wake_by_ref();
    Poll::Pending
  }
}
