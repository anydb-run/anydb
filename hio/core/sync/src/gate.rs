//! Single-core zero-allocation shutdown gate.
//!
//! Tasks call [`Gate::enter`] before entering asynchronous work, holding a
//! [`GateGuard`] for the lifetime of the operation. Calling [`Gate::close`]
//! marks the gate closed immediately so new entries fail with [`GateClosed`],
//! and awaits completion of every currently active guard without heap
//! allocation on the wait path.

use alloc::rc::Rc;
use core::{
  cell::{Cell, RefCell},
  fmt::{Debug, Formatter, Result as FmtResult},
  future::Future,
  pin::Pin,
  ptr::NonNull,
  task::{Context, Poll},
};

use hio_slab::IntrusiveList;

use crate::{
  error::GateClosed,
  waiter::{Enqueue, Settle, WaiterNode, WaiterState, grant_all},
};

/// Single-core in-flight work tracker for ordered drain and shutdown.
pub struct Gate {
  active_cnt: Cell<usize>,
  closed: Cell<bool>,
  waiter_li: RefCell<IntrusiveList<WaiterNode>>,
}

impl Gate {
  /// Creates an open gate with zero active guards.
  #[inline]
  pub const fn new() -> Self {
    Self {
      active_cnt: Cell::new(0),
      closed: Cell::new(false),
      waiter_li: RefCell::new(IntrusiveList::new()),
    }
  }

  /// Enters the gate, returning a guard while still open or [`GateClosed`] afterwards.
  #[inline]
  pub fn enter(&self) -> Result<GateGuard<'_>, GateClosed> {
    if self.closed.get() {
      return Err(GateClosed);
    }
    self.active_cnt.set(self.active_cnt.get() + 1);
    Ok(GateGuard { gate: self })
  }

  /// Enters the gate through a shared `Rc`, returning a guard that owns its
  /// reference so it can be moved into a spawned task.
  ///
  /// Use this when the guard outlives the borrow of the gate, for example a
  /// task enqueued before the runtime closes: acquiring the guard at spawn time
  /// lets [`Self::close`] observe the task instead of racing its first poll.
  #[inline]
  pub fn enter_owned(self: &Rc<Self>) -> Result<GateGuardOwned, GateClosed> {
    if self.closed.get() {
      return Err(GateClosed);
    }
    self.active_cnt.set(self.active_cnt.get() + 1);
    Ok(GateGuardOwned {
      gate: Rc::clone(self),
    })
  }

  /// Whether [`Self::close`] has been called on this gate.
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.closed.get()
  }

  /// Number of [`GateGuard`] handles currently alive.
  #[inline]
  pub fn active_cnt(&self) -> usize {
    self.active_cnt.get()
  }

  /// Closes the gate immediately and waits until every active [`GateGuard`] drops.
  #[inline]
  pub fn close(&self) -> GateCloseFut<'_> {
    self.closed.set(true);
    GateCloseFut {
      gate: self,
      waiter: WaiterNode::new(),
    }
  }

  /// Decrements the active guard count and wakes close waiters when drained.
  fn leave(&self) {
    let rem = self.active_cnt.get() - 1;
    self.active_cnt.set(rem);
    if rem == 0 && self.closed.get() {
      self.wake_all();
    }
  }

  /// Wakes every queued close waiter outside the chain borrow.
  ///
  /// Each waiter is popped and marked granted before its waker runs, so a
  /// re-entrant `close` poll or a waker destructor sees a consistent chain, and
  /// a waker that panics leaves the remaining waiters linked for the next poll
  /// of any close future to drain.
  fn wake_all(&self) {
    grant_all(&self.waiter_li);
  }
}

impl Default for Gate {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl Debug for Gate {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("Gate")
      .field("active_cnt", &self.active_cnt.get())
      .field("closed", &self.closed.get())
      .finish()
  }
}

/// RAII token proving one active operation inside a [`Gate`].
pub struct GateGuard<'a> {
  gate: &'a Gate,
}

impl Debug for GateGuard<'_> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("GateGuard")
      .field("active_cnt", &self.gate.active_cnt.get())
      .finish()
  }
}

impl Drop for GateGuard<'_> {
  #[inline]
  fn drop(&mut self) {
    self.gate.leave();
  }
}

/// Owning counterpart of [`GateGuard`] returned by [`Gate::enter_owned`].
pub struct GateGuardOwned {
  gate: Rc<Gate>,
}

impl Debug for GateGuardOwned {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("GateGuardOwned")
      .field("active_cnt", &self.gate.active_cnt.get())
      .finish()
  }
}

impl Drop for GateGuardOwned {
  #[inline]
  fn drop(&mut self) {
    self.gate.leave();
  }
}

/// Future returned by [`Gate::close`].
#[must_use = "a gate close future does nothing unless awaited"]
pub struct GateCloseFut<'a> {
  gate: &'a Gate,
  waiter: WaiterNode,
}

impl Debug for GateCloseFut<'_> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("GateCloseFut")
      .field("state", &self.waiter.state.get())
      .field("active_cnt", &self.gate.active_cnt.get())
      .finish()
  }
}

impl GateCloseFut<'_> {
  /// Unlinks the waiter when it is still queued, restoring the idle state.
  ///
  /// A drain marks a waiter granted before dropping the chain borrow, so a
  /// queued waiter is always still linked: the removal succeeds.
  #[inline]
  fn detach(&self) {
    // SAFETY: the waiter is pinned inside this future while it may be linked.
    unsafe { self.waiter.unlink(&self.gate.waiter_li) };
  }

  /// Clears the wait state and releases the stored waker.
  ///
  /// The waker drop happens outside any chain borrow, so a waker destructor may
  /// re-enter the gate.
  #[inline]
  fn settle(&self) {
    self.waiter.settle();
  }
}

impl Future for GateCloseFut<'_> {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let this = self.as_ref().get_ref();
    let gate = this.gate;
    if this.waiter.state.get() == WaiterState::Granted {
      this.settle();
      return Poll::Ready(());
    }
    if gate.active_cnt.get() == 0 {
      // Detach before draining so the drain cannot wake this future from its
      // own poll, then resume any drain that a panicking waker interrupted.
      this.detach();
      gate.wake_all();
      this.settle();
      return Poll::Ready(());
    }
    if this.waiter.state.get() == WaiterState::Queued {
      let ready = this.waiter.poll_queued(cx, || {
        gate.active_cnt.get() == 0 || this.waiter.state.get() == WaiterState::Granted
      });
      if !ready {
        return Poll::Pending;
      }
      // The refresh above ran user code, which may have drained the gate.
      let drained = gate.active_cnt.get() == 0;
      this.detach();
      if drained {
        gate.wake_all();
      }
      this.settle();
      return Poll::Ready(());
    }
    // SAFETY: the waiter is pinned inside this future while it may be linked.
    match unsafe {
      this.waiter.enqueue(
        cx,
        || {
          if gate.active_cnt.get() == 0 {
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
          this
            .waiter
            .link(NonNull::from(&this.waiter), &gate.waiter_li, Some(cloned));
        },
      )
    } {
      Enqueue::Ready((), waker) => {
        drop(waker);
        this.settle();
        Poll::Ready(())
      }
      Enqueue::Queued => Poll::Pending,
    }
  }
}

impl Drop for GateCloseFut<'_> {
  fn drop(&mut self) {
    let this = &*self;
    this.detach();
    this.settle();
  }
}
