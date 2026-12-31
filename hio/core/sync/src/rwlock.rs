//! Zero-allocation single-core reader/writer lock with writer preference.
//!
//! The whole reader count and the exclusive-writer flag live in one
//! `Cell<isize>`: `0` is free, a positive value is the number of live readers
//! and `-1` is the exclusive writer. One `Cell<usize>` counts every queued
//! reader and writer, and any queued waiter blocks new readers.
//!
//! A queued writer blocks new readers (anti-write-starvation), while releasing
//! the lock grants every contiguous leading reader in one zero-allocation loop.
//! Cancelling any waiter unlinks it or gives its lease back, so `select`
//! cancellation never leaks a read count, a write lease or a wakeup.

use core::{
  cell::{Cell, RefCell, UnsafeCell},
  fmt::{Debug, Formatter, Result as FmtResult},
  future::Future,
  mem::offset_of,
  ops::{Deref, DerefMut},
  pin::Pin,
  ptr::NonNull,
  task::{Context, Poll},
};

use hio_slab::{IntrusiveList, LinkTarget};

use crate::{
  error::TryLockError,
  waiter::{Enqueue, Settle, WaiterNode, WaiterState, unlink_node},
};

/// Stack-pinned wait node of [`RwLockFut`].
///
/// It embeds the shared [`WaiterNode`] at offset zero and adds the lease kind
/// the grant loop needs to decide whether the front waiter may run.
#[repr(C)]
struct RwWaiter {
  /// Shared intrusive link, state byte and waker slot.
  node: WaiterNode,
  /// `true` for a writer, `false` for a reader.
  is_write: Cell<bool>,
}

// SAFETY: `node` is the first field, and it keeps its own `LinkNode` at offset
// zero, so `NODE_OFFSET` names the embedded link exactly.
unsafe impl LinkTarget for RwWaiter {
  const NODE_OFFSET: usize = offset_of!(RwWaiter, node) + offset_of!(WaiterNode, link);
}

impl RwWaiter {
  /// Creates an unlinked waiter in [`WaiterState::Idle`].
  #[inline]
  const fn new(is_write: bool) -> Self {
    Self {
      node: WaiterNode::new(),
      is_write: Cell::new(is_write),
    }
  }
}

/// Single-core reader/writer lock with writer preference.
///
/// The lock is neither `Sync` nor cross-core: `Cell` and `RefCell` forbid
/// sharing it between threads, which matches the thread-per-core runtime.
pub struct RwLock<T> {
  /// `0` free, positive reader count, `-1` exclusive writer.
  state: Cell<isize>,
  /// Number of queued readers and writers; a non-zero value blocks new readers.
  waiter_cnt: Cell<usize>,
  /// Waiters in FIFO order.
  waiter_li: RefCell<IntrusiveList<RwWaiter>>,
  /// Payload protected by the lock.
  val: UnsafeCell<T>,
}

impl<T> RwLock<T> {
  /// Creates an unlocked reader/writer lock holding `val`.
  #[inline]
  pub const fn new(val: T) -> Self {
    Self {
      state: Cell::new(0),
      waiter_cnt: Cell::new(0),
      waiter_li: RefCell::new(IntrusiveList::new()),
      val: UnsafeCell::new(val),
    }
  }

  /// Acquires a shared read lease without blocking.
  #[inline]
  pub fn try_read(&self) -> Result<RwLockReadGuard<'_, T>, TryLockError> {
    if self.try_read_acquire() {
      Ok(RwLockReadGuard { lock: self })
    } else {
      Err(TryLockError::WouldBlock)
    }
  }

  /// Acquires an exclusive write lease without blocking.
  #[inline]
  pub fn try_write(&self) -> Result<RwLockWriteGuard<'_, T>, TryLockError> {
    if self.try_write_acquire() {
      Ok(RwLockWriteGuard { lock: self })
    } else {
      Err(TryLockError::WouldBlock)
    }
  }

  /// Acquires a shared read lease, waiting in FIFO order while needed.
  #[inline]
  pub fn read(&self) -> RwLockReadFut<'_, T> {
    RwLockFut {
      lock: self,
      waiter: RwWaiter::new(false),
    }
  }

  /// Acquires an exclusive write lease, waiting in FIFO order while needed.
  #[inline]
  pub fn write(&self) -> RwLockWriteFut<'_, T> {
    RwLockFut {
      lock: self,
      waiter: RwWaiter::new(true),
    }
  }

  /// Returns a mutable reference to the payload without locking.
  #[inline]
  pub fn get_mut(&mut self) -> &mut T {
    self.val.get_mut()
  }

  /// Consumes the lock and returns the payload.
  #[inline]
  pub fn into_inner(self) -> T {
    self.val.into_inner()
  }

  /// Tries to add one reader with a single state read and write.
  ///
  /// Any queued waiter blocks the fast path, so a stream of new readers cannot
  /// starve a writer and cannot jump ahead of the FIFO wait chain.
  #[inline]
  fn try_read_acquire(&self) -> bool {
    let state = self.state.get();
    if state < 0 || self.waiter_cnt.get() != 0 {
      return false;
    }
    self.state.set(state + 1);
    true
  }

  /// Tries to take the exclusive writer lease with a single state read and
  /// write.
  #[inline]
  fn try_write_acquire(&self) -> bool {
    if self.state.get() != 0 || self.waiter_cnt.get() != 0 {
      return false;
    }
    self.state.set(-1);
    true
  }

  /// Releases one read lease and grants waiters once the last reader leaves.
  #[inline]
  fn read_release(&self) {
    let state = self.state.get() - 1;
    self.state.set(state);
    if state == 0 && self.waiter_cnt.get() != 0 {
      self.wake_front();
    }
  }

  /// Releases the write lease and grants waiters.
  #[inline]
  fn write_release(&self) {
    self.state.set(0);
    if self.waiter_cnt.get() != 0 {
      self.wake_front();
    }
  }

  /// Grants the longest possible run of waiters at the front of the chain.
  ///
  /// The loop re-borrows the chain on every step and drops each borrow before
  /// waking, so a waker callback may re-enter the lock. A leading writer is
  /// granted only while no reader holds a lease, and then the loop stops. A
  /// leading reader increments the reader count, so every contiguous leading
  /// reader is granted in one wake pass. Everything here is O(woken waiters)
  /// and allocates nothing.
  fn wake_front(&self) {
    loop {
      if self.state.get() < 0 {
        return;
      }
      let (waker, stop) = {
        let mut waiter_li = self.waiter_li.borrow_mut();
        let Some(waiter) = waiter_li.peek_front() else {
          return;
        };
        // SAFETY: a linked waiter lives in a pinned future until it unlinks or
        // its owning future is dropped, and both remove it from this chain
        // first.
        let waiter = unsafe { waiter.as_ref() };
        let state = self.state.get();
        if waiter.is_write.get() {
          if state != 0 {
            return;
          }
          waiter_li.pop_front();
          self.waiter_cnt.set(self.waiter_cnt.get() - 1);
          self.state.set(-1);
          waiter.node.state.set(WaiterState::Granted);
          (waiter.node.waker.take(), true)
        } else {
          waiter_li.pop_front();
          self.waiter_cnt.set(self.waiter_cnt.get() - 1);
          self.state.set(state + 1);
          waiter.node.state.set(WaiterState::Granted);
          (waiter.node.waker.take(), false)
        }
      };
      // The chain borrow ended above, so a waker destructor may re-enter `self`.
      if let Some(waker) = waker {
        waker.wake();
      }
      if stop {
        return;
      }
    }
  }
}

impl<T: Default> Default for RwLock<T> {
  #[inline]
  fn default() -> Self {
    Self::new(T::default())
  }
}

impl<T> From<T> for RwLock<T> {
  #[inline]
  fn from(val: T) -> Self {
    Self::new(val)
  }
}

impl<T: Debug> Debug for RwLock<T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    // The state is read before trying the lock, so a queued waiter or a writer
    // still shows up even when the payload cannot be read.
    let state = self.state.get();
    let mut dbg = f.debug_struct("RwLock");
    dbg.field("state", &state);
    // The payload is formatted only under a live read guard, so a re-entrant
    // `try_write` inside `T::fmt` fails with `WouldBlock` instead of aliasing.
    if let Ok(guard) = self.try_read() {
      dbg.field("val", &*guard);
    }
    dbg.finish()
  }
}

/// RAII guard of one reader or writer lease, selected by `WRITE`.
pub struct RwLockGuard<'a, T, const WRITE: bool> {
  /// Lock released when this guard drops.
  lock: &'a RwLock<T>,
}

/// RAII guard of one shared read lease.
pub type RwLockReadGuard<'a, T> = RwLockGuard<'a, T, false>;

/// RAII guard of the exclusive write lease.
pub type RwLockWriteGuard<'a, T> = RwLockGuard<'a, T, true>;

impl<T, const WRITE: bool> Deref for RwLockGuard<'_, T, WRITE> {
  type Target = T;

  #[inline]
  fn deref(&self) -> &T {
    // SAFETY: a live guard holds at least a shared lease, so forming a shared
    // reference to the payload is sound.
    unsafe { &*self.lock.val.get() }
  }
}

impl<T> DerefMut for RwLockGuard<'_, T, true> {
  #[inline]
  fn deref_mut(&mut self) -> &mut T {
    // SAFETY: the write guard is the only live owner of the lock and `&mut
    // self` proves this reference is unique.
    unsafe { &mut *self.lock.val.get() }
  }
}

impl<T: Debug, const WRITE: bool> Debug for RwLockGuard<'_, T, WRITE> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    let name = if WRITE {
      "RwLockWriteGuard"
    } else {
      "RwLockReadGuard"
    };
    f.debug_tuple(name).field(&**self).finish()
  }
}

impl<T, const WRITE: bool> Drop for RwLockGuard<'_, T, WRITE> {
  #[inline]
  fn drop(&mut self) {
    if WRITE {
      self.lock.write_release();
    } else {
      self.lock.read_release();
    }
  }
}

/// Future returned by [`RwLock::read`] and [`RwLock::write`].
#[must_use = "a lock future does nothing unless awaited"]
pub struct RwLockFut<'a, T, const WRITE: bool> {
  /// Lock this future waits on.
  lock: &'a RwLock<T>,
  /// Stack-pinned wait node.
  waiter: RwWaiter,
}

/// Future returned by [`RwLock::read`].
pub type RwLockReadFut<'a, T> = RwLockFut<'a, T, false>;

/// Future returned by [`RwLock::write`].
pub type RwLockWriteFut<'a, T> = RwLockFut<'a, T, true>;

impl<'a, T, const WRITE: bool> RwLockFut<'a, T, WRITE> {
  /// Tries to take the lease this future waits for.
  #[inline]
  fn try_acquire(&self) -> bool {
    if WRITE {
      self.lock.try_write_acquire()
    } else {
      self.lock.try_read_acquire()
    }
  }

  /// Builds the guard a granted wait hands out.
  #[inline]
  fn guard(&self) -> RwLockGuard<'a, T, WRITE> {
    RwLockGuard { lock: self.lock }
  }
}

impl<'a, T, const WRITE: bool> Future for RwLockFut<'a, T, WRITE> {
  type Output = RwLockGuard<'a, T, WRITE>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // Only shared access is taken, so no `&mut RwLockFut` ever aliases the
    // wait-chain write into the pinned node.
    let this = self.as_ref().get_ref();
    let lock = this.lock;
    let state = this.waiter.node.state.get();
    if state == WaiterState::Granted {
      this.waiter.node.state.set(WaiterState::Idle);
      return Poll::Ready(this.guard());
    }
    if state == WaiterState::Queued {
      if !this
        .waiter
        .node
        .poll_queued(cx, || this.waiter.node.state.get() == WaiterState::Granted)
      {
        return Poll::Pending;
      }
      // The refresh may have granted this waiter, but the wake may have gone to
      // a waker captured by a previous poll. Take the baton now.
      this.waiter.node.state.set(WaiterState::Idle);
      let guard = this.guard();
      drop(this.waiter.node.waker.take());
      return Poll::Ready(guard);
    }
    // SAFETY: the waiter is pinned inside this future while it may be linked.
    match unsafe {
      this.waiter.node.enqueue(
        cx,
        || {
          if this.try_acquire() {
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
            .node
            .link(NonNull::from(&this.waiter), &lock.waiter_li, Some(cloned));
        },
      )
    } {
      Enqueue::Ready((), waker) => {
        // Build the guard before dropping the redundant waker, so a panicking
        // destructor still releases the lease through the guard.
        let guard = this.guard();
        drop(waker);
        Poll::Ready(guard)
      }
      Enqueue::Queued => {
        lock.waiter_cnt.set(lock.waiter_cnt.get() + 1);
        Poll::Pending
      }
    }
  }
}

impl<T, const WRITE: bool> Drop for RwLockFut<'_, T, WRITE> {
  fn drop(&mut self) {
    // Only shared access is taken, so the pinned node may be unlinked and its
    // `Cell` fields updated while the chain still holds its raw pointer.
    let this = &*self;
    let lock = this.lock;
    let state = this.waiter.node.state.get();
    if state == WaiterState::Granted {
      // The baton arrived but this future is being cancelled, so give the lease
      // back and let a waiter behind it proceed if this was the last holder.
      this.waiter.node.state.set(WaiterState::Idle);
      if WRITE {
        lock.write_release();
      } else {
        lock.read_release();
      }
    } else if state == WaiterState::Queued {
      let waiter = NonNull::from(&this.waiter);
      // SAFETY: the waiter is pinned inside this future while it may be linked.
      let removed = unsafe { unlink_node(waiter, &this.waiter.node.state, &lock.waiter_li) };
      if removed {
        lock.waiter_cnt.set(lock.waiter_cnt.get() - 1);
        // Readers queued behind the cancelled writer may now be grantable.
        // Without another waiter the chain is empty, so the chain borrow is
        // skipped.
        if WRITE && lock.state.get() >= 0 && lock.waiter_cnt.get() != 0 {
          lock.wake_front();
        }
      }
    }
    // Dropping a waker may run a destructor, so it happens after every chain
    // and lock update.
    drop(this.waiter.node.waker.take());
  }
}
