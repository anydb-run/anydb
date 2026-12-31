//! Async receive futures for the bounded single-core MPSC channel.

use alloc::vec::Vec;
use core::{
  fmt::{Debug, Formatter, Result as FmtResult},
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use super::{FLD_LIMIT, Inner};

/// Future returned by [`super::Receiver::recv`].
#[must_use = "a receive future does nothing unless awaited"]
pub struct RecvFut<'a, T> {
  /// Shared channel state.
  pub(super) inner: &'a Inner<T>,
}

impl<T> Debug for RecvFut<'_, T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("RecvFut").finish_non_exhaustive()
  }
}

impl<T> Future for RecvFut<'_, T> {
  type Output = Option<T>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
    let inner = self.get_mut().inner;
    if let Some(val) = inner.pop_one() {
      // A stale waker from an earlier poll must not survive completion, and
      // `val` stays on this frame so a panicking destructor drops it once.
      drop(inner.rx_waker.take());
      return Poll::Ready(Some(val));
    }
    if inner.is_closed() {
      drop(inner.rx_waker.take());
      return Poll::Ready(None);
    }
    let old = inner.rx_waker.refresh(cx.waker());
    // The old waker may run a destructor that sends a value or drops the last
    // sender.
    drop(old);
    if let Some(val) = inner.pop_one() {
      // A waker stored by the refresh above must not linger after completion.
      drop(inner.rx_waker.take());
      return Poll::Ready(Some(val));
    }
    if inner.is_closed() {
      drop(inner.rx_waker.take());
      return Poll::Ready(None);
    }
    Poll::Pending
  }
}

/// Future returned by [`super::Receiver::recv_many`].
#[must_use = "a batch receive future does nothing unless awaited"]
pub struct RecvManyFut<'a, T> {
  /// Shared channel state.
  pub(super) inner: &'a Inner<T>,
  /// Destination that receives the drained values.
  pub(super) out: &'a mut Vec<T>,
  /// Maximum number of values this future may move.
  pub(super) limit: usize,
}

impl<T> Debug for RecvManyFut<'_, T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    // Only the limit is read; the buffer and destination are never inspected.
    f.debug_struct("RecvManyFut")
      .field(FLD_LIMIT, &self.limit)
      .finish_non_exhaustive()
  }
}

impl<T> Future for RecvManyFut<'_, T> {
  type Output = usize;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<usize> {
    let this = self.get_mut();
    if this.limit == 0 {
      return Poll::Ready(0);
    }
    let inner = this.inner;
    let n = inner.drain_into(this.out, this.limit);
    if n > 0 {
      // A stale waker from an earlier poll must not survive completion.
      drop(inner.rx_waker.take());
      return Poll::Ready(n);
    }
    if inner.is_closed() {
      drop(inner.rx_waker.take());
      return Poll::Ready(0);
    }
    let old = inner.rx_waker.refresh(cx.waker());
    // The old waker may run a destructor that sends a value or drops the last
    // sender.
    drop(old);
    let n = inner.drain_into(this.out, this.limit);
    if n > 0 {
      // A waker stored by the refresh above must not linger after completion.
      drop(inner.rx_waker.take());
      return Poll::Ready(n);
    }
    if inner.is_closed() {
      drop(inner.rx_waker.take());
      return Poll::Ready(0);
    }
    Poll::Pending
  }
}
