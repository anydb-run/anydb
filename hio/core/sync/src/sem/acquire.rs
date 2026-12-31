//! Async acquire future for [`Semaphore`](super::Semaphore).

use core::{
  fmt::{Debug, Formatter, Result as FmtResult},
  future::Future,
  pin::Pin,
  ptr::NonNull,
  task::{Context, Poll},
};

use super::{SemWaiter, Semaphore, SemaphorePermit};
use crate::{
  error::ClosedError,
  waiter::{Enqueue, Settle, WaiterState, unlink_node},
};

/// Future returned by [`Semaphore::acquire`].
#[must_use = "a permit future does nothing unless awaited"]
pub struct AcquireFut<'a> {
  /// Semaphore this future waits on.
  pub(super) sem: &'a Semaphore,
  /// Stack-pinned wait node.
  pub(super) waiter: SemWaiter,
}

impl Debug for AcquireFut<'_> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    // Only plain cells are read; the intrusive link is never inspected.
    f.debug_struct("AcquireFut")
      .field("state", &self.waiter.node.state.get())
      .field("needed", &self.waiter.needed.get())
      .field("assigned", &self.waiter.assigned.get())
      .finish()
  }
}

impl<'a> Future for AcquireFut<'a> {
  type Output = Result<SemaphorePermit<'a>, ClosedError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // Only shared access is taken, so no `&mut AcquireFut` ever aliases the
    // wait-chain write into the pinned node.
    let this = self.as_ref().get_ref();
    let sem = this.sem;
    if let Some(settled) = this.poll_settled() {
      return settled;
    }
    if this.waiter.node.state.get() == WaiterState::Queued {
      this
        .waiter
        .node
        .poll_queued(cx, || this.waiter.node.state.get().is_settled());
      if let Some(settled) = this.poll_settled() {
        return settled;
      }
      if sem.closed.get() {
        // A close aborted before reaching this waiter (a panicking waker or a
        // re-entrant callback), so leave the chain now instead of staying
        // pending on a closed semaphore.
        Self::cancel_queued(this);
        drop(this.waiter.node.waker.take());
        return Poll::Ready(Err(ClosedError));
      }
      return Poll::Pending;
    }
    // Idle: `needed` still holds the original request.
    // SAFETY: the waiter is pinned inside this future while it may be linked.
    match unsafe {
      this.waiter.node.enqueue(
        cx,
        || {
          if sem.closed.get() {
            return Settle::Ready(Err(ClosedError));
          }
          let n = this.waiter.needed.get();
          if n == 0 {
            return Settle::Ready(Ok(SemaphorePermit { sem, cnt: 0 }));
          }
          if sem.waiter_cnt.get() == 0 && sem.permit.get() >= n {
            sem.permit.set(sem.permit.get() - n);
            return Settle::Ready(Ok(SemaphorePermit { sem, cnt: n }));
          }
          Settle::Pending
        },
        || {
          // Only an unqueued request may take a partial grant: with waiters
          // ahead, it would let this request starve the front waiter.
          let n = this.waiter.needed.get();
          let take = if sem.waiter_cnt.get() == 0 {
            let take = sem.permit.get().min(n);
            sem.permit.set(sem.permit.get() - take);
            take
          } else {
            0
          };
          this.waiter.assigned.set(take);
          this.waiter.needed.set(n - take);
        },
        |cloned| {
          sem.waiter_cnt.set(sem.waiter_cnt.get() + 1);
          // SAFETY: covered by the enclosing `unsafe` block: the waiter is
          // pinned inside this future while it may be linked, and `node` embeds
          // it.
          this
            .waiter
            .node
            .link(NonNull::from(&this.waiter), &sem.waiter_li, Some(cloned));
        },
      )
    } {
      Enqueue::Ready(res, waker) => {
        // Build the lease before dropping the redundant waker, so a panicking
        // destructor still returns the permits through the ready value.
        drop(waker);
        Poll::Ready(res)
      }
      Enqueue::Queued => Poll::Pending,
    }
  }
}

impl<'a> AcquireFut<'a> {
  /// Resolves a waiter the semaphore already granted or closed.
  ///
  /// Returns `None` while the waiter is still idle or queued, so the caller
  /// keeps driving the acquisition. Shared access is enough because the state
  /// and grant counters are `Cell`s and the waker slot is interior-mutable.
  fn poll_settled(&self) -> Option<Poll<Result<SemaphorePermit<'a>, ClosedError>>> {
    match self.waiter.node.state.get() {
      WaiterState::Granted => {
        self.waiter.node.state.set(WaiterState::Idle);
        let permit = SemaphorePermit {
          sem: self.sem,
          cnt: self.waiter.assigned.replace(0),
        };
        // The grant took the queued waker; a re-entrant refresh may have put a
        // new one back, so release it here instead of leaking it.
        drop(self.waiter.node.waker.take());
        Some(Poll::Ready(Ok(permit)))
      }
      WaiterState::Closed => {
        drop(self.waiter.node.waker.take());
        Some(Poll::Ready(Err(ClosedError)))
      }
      _ => None,
    }
  }

  /// Unlinks a queued waiter and returns its partial grant to the semaphore.
  ///
  /// Shared access is enough: every mutated field is a `Cell` and the link
  /// rewires raw pointers, so no `&mut AcquireFut` is formed.
  fn cancel_queued(this: &Self) {
    let sem = this.sem;
    let waiter = NonNull::from(&this.waiter);
    // SAFETY: the waiter is pinned inside this future while it may be linked.
    let removed = unsafe { unlink_node(waiter, &this.waiter.node.state, &sem.waiter_li) };
    // The count follows the link: a node another drain already took has
    // already been subtracted, so subtracting again would underflow.
    if removed {
      sem.waiter_cnt.set(sem.waiter_cnt.get() - 1);
    }
    this.waiter.needed.set(0);
    // Return a partial grant before waking the next waiter, so the refund is
    // visible to the front waiter that inherits it.
    let refund = this.waiter.assigned.replace(0);
    sem.refund_permit(refund);
  }
}

impl Drop for AcquireFut<'_> {
  fn drop(&mut self) {
    // Only shared access is taken, so the pinned node may be unlinked and its
    // `Cell` fields updated while the chain still holds its raw pointer.
    let this = &*self;
    let sem = this.sem;
    match this.waiter.node.state.get() {
      WaiterState::Queued => Self::cancel_queued(this),
      WaiterState::Granted => {
        // The grant arrived but this future is being cancelled, so return the
        // permits to the wait chain.
        this.waiter.node.state.set(WaiterState::Idle);
        let refund = this.waiter.assigned.replace(0);
        sem.refund_permit(refund);
      }
      _ => {}
    }
    // Dropping a waker may run a destructor, so it happens after every chain
    // and permit update.
    drop(this.waiter.node.waker.take());
  }
}
