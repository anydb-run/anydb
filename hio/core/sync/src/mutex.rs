//! Zero-allocation single-core mutual exclusion lock.
//!
//! [`Mutex::try_lock`] and the uncontended poll of [`MutexLockFut`] only read
//! and write one `Cell<bool>`, so the fast path touches no `RefCell`, allocates
//! nothing and runs no user code.
//!
//! A contended future links its stack-pinned waiter at the tail of an
//! intrusive chain. Releasing the lock hands the baton to the front waiter:
//! the lock stays owned, exactly one waker runs, and a cancelled waiter either
//! unlinks itself or passes the baton on, so `select` cancellation never leaks
//! the lock.

use core::{
  cell::{Cell, RefCell, UnsafeCell},
  fmt::{Debug, Formatter, Result as FmtResult},
  future::Future,
  ops::{Deref, DerefMut},
  pin::Pin,
  ptr::NonNull,
  task::{Context, Poll},
};

use hio_slab::IntrusiveList;

use crate::{
  error::TryLockError,
  waiter::{Enqueue, Settle, WaiterNode, WaiterState, wake_front},
};

/// Single-core mutual exclusion lock.
///
/// The lock is neither `Sync` nor cross-core: `Cell` and `RefCell` forbid
/// sharing it between threads, which matches the thread-per-core runtime.
pub struct Mutex<T> {
  /// `true` while a guard, or a granted waiter that has not polled yet, owns
  /// the lock.
  locked: Cell<bool>,
  /// Waiters in FIFO order.
  waiter_li: RefCell<IntrusiveList<WaiterNode>>,
  /// Payload protected by the lock.
  val: UnsafeCell<T>,
}

impl<T> Mutex<T> {
  /// Creates an unlocked mutex holding `val`.
  #[inline]
  pub const fn new(val: T) -> Self {
    Self {
      locked: Cell::new(false),
      waiter_li: RefCell::new(IntrusiveList::new()),
      val: UnsafeCell::new(val),
    }
  }

  /// Acquires the lock without blocking.
  #[inline]
  pub fn try_lock(&self) -> Result<MutexGuard<'_, T>, TryLockError> {
    if self.try_acquire() {
      Ok(MutexGuard { lock: self })
    } else {
      Err(TryLockError::WouldBlock)
    }
  }

  /// Acquires the lock, waiting in FIFO order while it is held.
  #[inline]
  pub fn lock(&self) -> MutexLockFut<'_, T> {
    MutexLockFut {
      lock: self,
      waiter: WaiterNode::new(),
    }
  }

  /// Returns whether a guard or a granted waiter currently owns the lock.
  #[inline]
  pub fn is_locked(&self) -> bool {
    self.locked.get()
  }

  /// Returns a mutable reference to the payload without locking.
  #[inline]
  pub fn get_mut(&mut self) -> &mut T {
    self.val.get_mut()
  }

  /// Consumes the mutex and returns the payload.
  #[inline]
  pub fn into_inner(self) -> T {
    self.val.into_inner()
  }

  /// Tries to take the lock with a single `Cell<bool>` read and write.
  #[inline]
  fn try_acquire(&self) -> bool {
    if self.locked.get() {
      return false;
    }
    self.locked.set(true);
    true
  }

  /// Releases the lock and hands the baton to the front waiter.
  ///
  /// With an empty chain the lock becomes free. Otherwise the lock stays owned
  /// and the front waiter is marked granted, so exactly one task wakes and the
  /// lock is never momentarily free for a barging acquirer.
  fn unlock_handoff(&self) {
    if !wake_front(&self.waiter_li, WaiterState::Granted) {
      self.locked.set(false);
    }
  }
}

impl<T: Default> Default for Mutex<T> {
  #[inline]
  fn default() -> Self {
    Self::new(T::default())
  }
}

impl<T> From<T> for Mutex<T> {
  #[inline]
  fn from(val: T) -> Self {
    Self::new(val)
  }
}

impl<T: Debug> Debug for Mutex<T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    let mut dbg = f.debug_struct("Mutex");
    // Formatting the payload only while holding a real guard keeps any
    // re-entrant `try_lock` inside `T::fmt` on the safe `WouldBlock` path.
    match self.try_lock() {
      Ok(guard) => {
        dbg.field("locked", &false).field("val", &*guard);
      }
      Err(_) => {
        dbg.field("locked", &true);
      }
    }
    dbg.finish()
  }
}

/// RAII guard that owns the mutex until it is dropped.
pub struct MutexGuard<'a, T> {
  /// Mutex released when this guard drops.
  lock: &'a Mutex<T>,
}

impl<T> Deref for MutexGuard<'_, T> {
  type Target = T;

  #[inline]
  fn deref(&self) -> &T {
    // SAFETY: the guard is the only live owner of the lock and holds exclusive
    // access to the payload, so forming a shared reference is sound.
    unsafe { &*self.lock.val.get() }
  }
}

impl<T> DerefMut for MutexGuard<'_, T> {
  #[inline]
  fn deref_mut(&mut self) -> &mut T {
    // SAFETY: the guard is the only live owner of the lock and `&mut self`
    // proves this reference is unique.
    unsafe { &mut *self.lock.val.get() }
  }
}

impl<T: Debug> Debug for MutexGuard<'_, T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_tuple("MutexGuard").field(&**self).finish()
  }
}

impl<T> Drop for MutexGuard<'_, T> {
  #[inline]
  fn drop(&mut self) {
    self.lock.unlock_handoff();
  }
}

/// Future returned by [`Mutex::lock`].
#[must_use = "a lock future does nothing unless awaited"]
pub struct MutexLockFut<'a, T> {
  /// Mutex this future waits on.
  lock: &'a Mutex<T>,
  /// Stack-pinned wait node.
  waiter: WaiterNode,
}

impl<'a, T> Future for MutexLockFut<'a, T> {
  type Output = MutexGuard<'a, T>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // Only shared access is taken, so no `&mut MutexLockFut` ever aliases the
    // wait-chain write into the pinned node.
    let this = self.as_ref().get_ref();
    let lock = this.lock;
    let state = this.waiter.state.get();
    if state == WaiterState::Granted {
      this.waiter.state.set(WaiterState::Idle);
      return Poll::Ready(MutexGuard { lock });
    }
    if state == WaiterState::Queued {
      if !this
        .waiter
        .poll_queued(cx, || this.waiter.state.get() == WaiterState::Granted)
      {
        return Poll::Pending;
      }
      // The refresh may have granted this waiter, but the wake may have gone to
      // a waker captured by a previous poll. Take the baton now.
      this.waiter.state.set(WaiterState::Idle);
      let guard = MutexGuard { lock };
      drop(this.waiter.waker.take());
      return Poll::Ready(guard);
    }
    // SAFETY: the waiter is pinned inside this future while it may be linked.
    match unsafe {
      this.waiter.enqueue(
        cx,
        || {
          if lock.try_acquire() {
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
            .link(NonNull::from(&this.waiter), &lock.waiter_li, Some(cloned));
        },
      )
    } {
      Enqueue::Ready((), waker) => {
        // Build the guard before dropping the redundant waker, so a panicking
        // destructor still releases the lock through the guard.
        let guard = MutexGuard { lock };
        drop(waker);
        Poll::Ready(guard)
      }
      Enqueue::Queued => Poll::Pending,
    }
  }
}

impl<T> Drop for MutexLockFut<'_, T> {
  fn drop(&mut self) {
    // Only shared access is taken, so the pinned node may be unlinked and its
    // `Cell` fields updated while the chain still holds its raw pointer.
    let this = &*self;
    let state = this.waiter.state.get();
    if state == WaiterState::Queued {
      // SAFETY: the waiter is pinned inside this future while it may be linked.
      unsafe { this.waiter.unlink(&this.lock.waiter_li) };
    } else if state == WaiterState::Granted {
      // The baton arrived but this future is being cancelled, so pass it on.
      this.waiter.state.set(WaiterState::Idle);
      this.lock.unlock_handoff();
    }
    // Dropping a waker may run a destructor, so it happens after every chain
    // and lock update.
    drop(this.waiter.waker.take());
  }
}
