//! Single-core zero-allocation async barrier.
//!
//! Each participant calls [`Barrier::wait`] once per round. The future arrives
//! when it is first polled and resolves once `total` participants arrived, so
//! the last arriver resolves immediately and every earlier waiter is granted
//! through its stack-pinned wait node. Registration, wakeup and cancellation
//! never allocate, and a future dropped before its round completes refunds its
//! arrival so the remaining participants can still finish the round.

use core::{
  cell::{Cell, RefCell},
  fmt::{Debug, Formatter, Result as FmtResult},
  future::Future,
  pin::Pin,
  ptr::NonNull,
  task::{Context, Poll},
};

use hio_slab::IntrusiveList;

use crate::waiter::{Enqueue, Settle, WaiterNode, WaiterState, grant_all};

/// Single-core barrier collecting `total` arrivals per round.
pub struct Barrier {
  /// Participants one round collects; a zero total behaves like one.
  total: usize,
  /// Participants that already arrived in the current round.
  arrived: Cell<usize>,
  /// Completed rounds; every completed round advances this count by one.
  round: Cell<u64>,
  /// Waiters of the current round in FIFO order.
  waiter_li: RefCell<IntrusiveList<WaiterNode>>,
}

impl Barrier {
  /// Creates a barrier that completes a round once `total` participants arrive.
  ///
  /// A zero total is treated as one, so a barrier never waits for a participant
  /// that cannot exist.
  #[inline]
  pub const fn new(total: usize) -> Self {
    Self {
      total: if total == 0 { 1 } else { total },
      arrived: Cell::new(0),
      round: Cell::new(0),
      waiter_li: RefCell::new(IntrusiveList::new()),
    }
  }

  /// Creates a future that arrives in the current round and resolves with the
  /// remaining round once the barrier completes.
  #[inline]
  pub fn wait(&self) -> BarrierFut<'_> {
    BarrierFut {
      barrier: self,
      waiter: WaiterNode::new(),
      round: Cell::new(0),
      done: Cell::new(false),
    }
  }

  /// Participants one round collects.
  #[inline]
  pub fn total(&self) -> usize {
    self.total
  }

  /// Participants that arrived in the current round.
  #[inline]
  pub fn arrived(&self) -> usize {
    self.arrived.get()
  }

  /// Number of completed rounds.
  #[inline]
  pub fn round(&self) -> u64 {
    self.round.get()
  }

  /// Grants every waiter queued for the round that just completed.
  #[inline]
  fn wake_all(&self) {
    grant_all(&self.waiter_li);
  }
}

impl Default for Barrier {
  #[inline]
  fn default() -> Self {
    Self::new(1)
  }
}

impl Debug for Barrier {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("Barrier")
      .field("total", &self.total)
      .field("arrived", &self.arrived.get())
      .field("round", &self.round.get())
      .finish()
  }
}

/// Future returned by [`Barrier::wait`].
#[must_use = "a barrier future does nothing unless awaited"]
pub struct BarrierFut<'a> {
  /// Barrier this future arrives at.
  barrier: &'a Barrier,
  /// Stack-pinned wait node.
  waiter: WaiterNode,
  /// Round this future arrived in.
  round: Cell<u64>,
  /// Set once the future resolved, so a repeated poll never arrives again.
  done: Cell<bool>,
}

impl Debug for BarrierFut<'_> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("BarrierFut")
      .field("state", &self.waiter.state.get())
      .field("round", &self.round.get())
      .finish()
  }
}

impl BarrierFut<'_> {
  /// Ends the wait: releases the stored waker outside any chain borrow.
  #[inline]
  fn settle(&self) {
    self.waiter.settle();
  }
}

impl Future for BarrierFut<'_> {
  type Output = bool;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<bool> {
    // Only shared access is taken, so no `&mut BarrierFut` ever aliases the
    // wait-chain write into the pinned node.
    let this = self.as_ref().get_ref();
    let barrier = this.barrier;
    if this.done.get() {
      return Poll::Ready(false);
    }
    match this.waiter.state.get() {
      WaiterState::Granted => {
        this.done.set(true);
        this.settle();
        return Poll::Ready(false);
      }
      WaiterState::Queued => {
        let ready = this.waiter.poll_queued(cx, || {
          barrier.round.get() != this.round.get() || this.waiter.state.get() == WaiterState::Granted
        });
        if !ready {
          return Poll::Pending;
        }
        // Detach whether the waiter was granted or its round ended meanwhile, so
        // a node left linked by an interrupted drain never lingers into a later
        // round. The barrier itself is not woken here: a round that already
        // completed must not release the waiters of the round that follows it.
        // SAFETY: the waiter is pinned inside this future while it may be
        // linked.
        unsafe { this.waiter.unlink(&barrier.waiter_li) };
        this.done.set(true);
        this.settle();
        return Poll::Ready(false);
      }
      _ => {}
    }
    // Idle: arrive in the current round.
    let round = barrier.round.get();
    let arrived = barrier.arrived.get() + 1;
    this.round.set(round);
    if arrived >= barrier.total {
      barrier.arrived.set(0);
      barrier.round.set(round + 1);
      barrier.wake_all();
      this.done.set(true);
      this.settle();
      return Poll::Ready(true);
    }
    barrier.arrived.set(arrived);
    // SAFETY: the waiter is pinned inside this future while it may be linked.
    match unsafe {
      this.waiter.enqueue(
        cx,
        || {
          if barrier.round.get() != round {
            Settle::Ready(())
          } else {
            Settle::Pending
          }
        },
        || {},
        |cloned| {
          // SAFETY: covered by the enclosing `unsafe` block: the waiter is
          // pinned inside this future while it may be linked, and `node` embeds
          // it.
          this.waiter.link(
            NonNull::from(&this.waiter),
            &barrier.waiter_li,
            Some(cloned),
          );
        },
      )
    } {
      Enqueue::Ready((), waker) => {
        drop(waker);
        this.done.set(true);
        this.settle();
        Poll::Ready(false)
      }
      Enqueue::Queued => Poll::Pending,
    }
  }
}

impl Drop for BarrierFut<'_> {
  fn drop(&mut self) {
    // Only shared access is taken, so the pinned node may be unlinked and its
    // `Cell` fields updated while the chain still holds its raw pointer.
    let this = &*self;
    let barrier = this.barrier;
    if this.waiter.state.get() == WaiterState::Queued && barrier.round.get() == this.round.get() {
      // The arrival never completed its round, so refund it, otherwise the
      // remaining participants would wait for a participant that is gone.
      barrier.arrived.set(barrier.arrived.get().saturating_sub(1));
    }
    // SAFETY: the waiter is pinned inside this future while it may be linked.
    unsafe { this.waiter.unlink(&barrier.waiter_li) };
    this.settle();
  }
}
