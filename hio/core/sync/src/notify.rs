//! Zero-allocation single-core one-shot and broadcast notification.
//!
//! [`Notify::notify_one`] wakes the front waiter, or stores one permit when no
//! waiter is registered, so a notification sent before the first poll is never
//! lost. [`Notify::notify_waiter_li`] wakes every waiter queued at the time of
//! the call through a [`DrainGuard`] cursor, which keeps waiters queued by a
//! re-entrant callback out of the current round instead of looping forever.
//!
//! Every waiter is a stack-pinned node inside its [`Notified`] future, so
//! registration and cancellation never allocate. All state is `Cell` based, and
//! a [`RefCell`] borrow never spans a user waker call.

use core::{
  cell::{Cell, RefCell},
  fmt::{Debug, Formatter, Result as FmtResult},
  future::Future,
  pin::Pin,
  ptr::NonNull,
  task::{Context, Poll},
};

use hio_slab::IntrusiveList;

use crate::waiter::{self, Enqueue, Settle, WaiterNode, WaiterState, unlink_node, wake_front};

/// Single-core notification primitive.
///
/// The notifier is neither `Sync` nor cross-core: `Cell` and `RefCell` forbid
/// sharing it between threads, which matches the thread-per-core runtime.
pub struct Notify {
  /// A one-shot permit sent while no waiter was registered.
  stored_permit: Cell<bool>,
  /// `true` while [`Notify::notify_waiter_li`] holds a drain cursor.
  drain_active: Cell<bool>,
  /// A broadcast arrived during a drain and needs another round.
  pending_broadcast: Cell<bool>,
  /// Waiters in FIFO order.
  waiter_li: RefCell<IntrusiveList<WaiterNode>>,
}

impl Notify {
  /// Creates a notifier with no stored permit and no waiter.
  #[inline]
  pub const fn new() -> Self {
    Self {
      stored_permit: Cell::new(false),
      drain_active: Cell::new(false),
      pending_broadcast: Cell::new(false),
      waiter_li: RefCell::new(IntrusiveList::new()),
    }
  }

  /// Creates a [`Notified`] future waiting for this notifier.
  #[inline]
  pub fn notified(&self) -> Notified<'_> {
    Notified {
      notify: self,
      waiter: WaiterNode::new(),
    }
  }

  /// Notifies the front waiter, or stores one permit when none is queued.
  ///
  /// A broadcast drain owns the wait chain, so the cursor must never be popped
  /// from under it. During a drain this only stores the permit, and the drain
  /// relays it once the cursor is gone.
  pub fn notify_one(&self) {
    if self.drain_active.get() {
      self.stored_permit.set(true);
      return;
    }
    if !wake_front(&self.waiter_li, WaiterState::NotifiedOne) {
      self.stored_permit.set(true);
    }
  }

  /// Notifies every waiter queued at the time of the call.
  ///
  /// Waiters linked by a callback while the cursor is active land behind the
  /// sentinel, so they are not drained by the current round. A callback that
  /// broadcasts again sets `pending_broadcast`, and the outer loop starts a
  /// fresh round for those newly linked waiters instead of recursing.
  pub fn notify_waiter_li(&self) {
    // A drain already owns the cursor, so this call is re-entrant and only asks
    // that round for another pass; the outer round relays any stored permit.
    if self.drain_active.get() {
      waiter::notify_all(&self.waiter_li, &self.drain_active, &self.pending_broadcast);
      return;
    }
    // O(1) empty-queue short-circuit when no drain is active.
    if self.waiter_li.borrow().is_empty() {
      return;
    }
    // A `notify_one` fired during this drain only stored its permit. The guard
    // relays it after the drain's own `DrainReset` cleared `drain_active` and
    // unlinked its sentinel, even when a waker panics out of `notify_all`, so a
    // waiter queued behind the sentinel is never stranded.
    let _relay = PermitRelay(self);
    waiter::notify_all(&self.waiter_li, &self.drain_active, &self.pending_broadcast);
  }
}

/// Relays a permit stored during a broadcast drain, including while unwinding.
///
/// It only drops after [`waiter::notify_all`] returned or unwound, so the
/// drain's `DrainReset` has already cleared `drain_active` and the cursor is
/// gone. `notify_one` therefore wakes a waiter linked behind the sentinel, or
/// keeps the permit stored when none is queued.
struct PermitRelay<'a>(&'a Notify);

impl Drop for PermitRelay<'_> {
  #[inline]
  fn drop(&mut self) {
    if self.0.stored_permit.replace(false) {
      self.0.notify_one();
    }
  }
}

impl Default for Notify {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl Debug for Notify {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    // Every field is a plain cell, so the snapshot reads no wait chain.
    f.debug_struct("Notify")
      .field("stored_permit", &self.stored_permit.get())
      .field("drain_active", &self.drain_active.get())
      .field("pending_broadcast", &self.pending_broadcast.get())
      .finish()
  }
}

/// Future returned by [`Notify::notified`].
#[must_use = "a notified future does nothing unless awaited"]
pub struct Notified<'a> {
  /// Notifier this future waits on.
  notify: &'a Notify,
  /// Stack-pinned wait node.
  waiter: WaiterNode,
}

impl Debug for Notified<'_> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    // Only the plain state cell is read; the intrusive link is never inspected.
    f.debug_struct("Notified")
      .field("state", &self.waiter.state.get())
      .finish()
  }
}

impl Notified<'_> {
  /// Registers this future before it is polled, without a waker.
  ///
  /// Returns `true` when the future is already ready. A stored `notify_one`
  /// permit becomes the one-shot notified state, so dropping the future without
  /// polling it relays the permit to the next waiter instead of losing it.
  pub fn enable(self: Pin<&mut Self>) -> bool {
    // Only shared access is taken, so no `&mut Notified` ever aliases the
    // wait-chain write into the pinned node.
    let this = self.as_ref().get_ref();
    let notify = this.notify;
    match this.waiter.state.get() {
      WaiterState::Idle => {}
      WaiterState::Queued => return false,
      _ => return true,
    }
    if notify.stored_permit.replace(false) {
      this.waiter.state.set(WaiterState::NotifiedOne);
      return true;
    }
    // SAFETY: the waiter is pinned inside this future while it may be linked,
    // and `node` embeds it.
    unsafe {
      this
        .waiter
        .link(NonNull::from(&this.waiter), &notify.waiter_li, None);
    }
    false
  }
}

impl Future for Notified<'_> {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    // Only shared access is taken, so no `&mut Notified` ever aliases the
    // wait-chain write into the pinned node.
    let this = self.as_ref().get_ref();
    let notify = this.notify;
    match this.waiter.state.get() {
      WaiterState::NotifiedOne | WaiterState::NotifiedAll => {
        this.waiter.state.set(WaiterState::Idle);
        drop(this.waiter.waker.take());
        return Poll::Ready(());
      }
      WaiterState::Queued => {
        if !this
          .waiter
          .poll_queued(cx, || this.waiter.state.get().is_settled())
        {
          return Poll::Pending;
        }
        // The refresh may have received the notification, but the wake may have
        // gone to a waker captured by a previous poll. Take it now.
        this.waiter.state.set(WaiterState::Idle);
        drop(this.waiter.waker.take());
        return Poll::Ready(());
      }
      _ => {}
    }
    // Idle: consume a stored one-shot permit if one is waiting.
    // SAFETY: the waiter is pinned inside this future while it may be linked.
    match unsafe {
      this.waiter.enqueue(
        cx,
        || {
          if notify.stored_permit.replace(false) {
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
            .link(NonNull::from(&this.waiter), &notify.waiter_li, Some(cloned));
        },
      )
    } {
      Enqueue::Ready((), waker) => {
        // Consume the permit before dropping the redundant waker so a panicking
        // destructor cannot make the same permit wake this future twice.
        drop(waker);
        Poll::Ready(())
      }
      Enqueue::Queued => Poll::Pending,
    }
  }
}

impl Drop for Notified<'_> {
  fn drop(&mut self) {
    // Only shared access is taken, so the pinned node may be unlinked and its
    // `Cell` fields updated while the chain still holds its raw pointer.
    let this = &*self;
    let notify = this.notify;
    match this.waiter.state.get() {
      WaiterState::Queued => {
        let waiter = NonNull::from(&this.waiter);
        // SAFETY: the waiter is pinned inside this future while it may be
        // linked. This is also the only chain operation a broadcast callback
        // may run while a drain cursor is active.
        unsafe { unlink_node(waiter, &this.waiter.state, &notify.waiter_li) };
      }
      WaiterState::NotifiedOne => {
        // A one-shot notification was granted but not consumed, so pass the
        // baton on instead of losing it. A broadcast needs no relay.
        this.waiter.state.set(WaiterState::Idle);
        notify.notify_one();
      }
      _ => {}
    }
    // Dropping a waker may run a destructor, so it happens after every chain
    // and notify update and outside any borrow.
    drop(this.waiter.waker.take());
  }
}
