//! No-op futures of the completion loop.

use std::mem::replace;

use super::*;

/// Progress of one [`NopBufFuture`].
enum NopBufState<B> {
  /// Posting the entry failed up front; the first poll hands the error and payload back.
  PostErr { err: IoError, buf: B },
  /// Entry posted to the completion port, awaiting its slot.
  Pending { key: SlotKey, buf: B },
  /// Resolved; the future must not be polled again.
  Done,
}

/// Future of one posted no-op that returns the payload on completion.
///
/// Dropping the future before the completion is harvested abandons the slot:
/// the inline overlay stays with the kernel, and only the payload is carried to
/// the harvest that releases it.
pub(super) struct NopBufFuture<'a, B: 'static> {
  /// Loop that owns the slot and the port.
  driver: &'a WinDriver,
  /// Current statemachine progress and payload.
  state: NopBufState<B>,
}

impl<'a, B: 'static> NopBufFuture<'a, B> {
  /// Wraps a posted slot or its immediate post failure together with `buf`.
  #[inline]
  pub(super) fn new(driver: &'a WinDriver, post: IoResult<SlotKey>, buf: B) -> Self {
    let state = match post {
      Ok(key) => NopBufState::Pending { key, buf },
      Err(err) => NopBufState::PostErr { err, buf },
    };
    Self { driver, state }
  }
}

// The future never pins the payload, a payload that is moved out is never used
// again, so the whole future may move even after it was pinned.
impl<B: 'static> Unpin for NopBufFuture<'_, B> {}

impl<B: 'static> Future for NopBufFuture<'_, B> {
  type Output = (IoResult<()>, B);

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    match replace(&mut this.state, NopBufState::Done) {
      NopBufState::PostErr { err, buf } => Poll::Ready((Err(err), buf)),
      NopBufState::Pending { key, buf } => match this.driver.poll_slot(key, cx) {
        Poll::Ready(res) => Poll::Ready((res.map(|_| ()), buf)),
        Poll::Pending => {
          this.state = NopBufState::Pending { key, buf };
          Poll::Pending
        }
      },
      NopBufState::Done => panic!("a no-op future is not polled after it completed"),
    }
  }
}

impl<B: 'static> Drop for NopBufFuture<'_, B> {
  fn drop(&mut self) {
    let NopBufState::Pending { key, buf } = replace(&mut self.state, NopBufState::Done) else {
      return;
    };
    // The kernel may still reference the inline overlay, so the context stays
    // untouched and only the payload travels to the completion.
    self.driver.abandon_slot(key, CancelTarget::None, buf);
  }
}

/// Future of one posted no-op that reports only the outcome.
pub(super) struct NopFuture<F>(pub(super) F);

impl<F> Future for NopFuture<F>
where
  F: Future<Output = (IoResult<()>, ())> + Unpin,
{
  type Output = IoResult<()>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    match Pin::new(&mut this.0).poll(cx) {
      Poll::Ready((res, ())) => Poll::Ready(res),
      Poll::Pending => Poll::Pending,
    }
  }
}
