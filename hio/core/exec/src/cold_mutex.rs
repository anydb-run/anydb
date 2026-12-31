//! Cold-path mutual exclusion that compiles with and without the standard
//! library.
//!
//! The scheduling hot path never takes a lock: every hot structure belongs to
//! one core thread. A few cold structures do need one, however: the retired
//! hook lists of the root signal and the ticket inbox, the recycled inbox pool
//! shared with remote producers, and the slab page arena. [`ColdMutex`] keeps
//! those paths identical on the host and on a bare target:
//!
//! - under `std` it wraps [`std::sync::Mutex`], so poisoning and fairness stay
//!   exactly what the host runtime provides;
//! - under `no_std` it is a minimal one-byte spin lock over the value, because a
//!   bare target has no futex to park on and these two call sites are touched
//!   only when a wake crosses a core boundary.

mod imp {
  #![expect(
    clippy::disallowed_types,
    reason = "cold hook retirement, the recycled inbox pool and the slab page arena are the only shared state in the crate"
  )]

  #[cfg(not(feature = "std"))]
  use core::{
    cell::UnsafeCell,
    hint::spin_loop,
    ops::{Deref, DerefMut},
    sync::atomic::{AtomicBool, Ordering},
  };
  #[cfg(feature = "std")]
  use std::sync::{Mutex, MutexGuard, PoisonError};

  /// Lock protecting one cold value that may be reached from any thread.
  #[cfg(feature = "std")]
  pub(crate) struct ColdMutex<T> {
    /// Standard library lock that fails fast when poisoned.
    inner: Mutex<T>,
  }

  /// Guard handed out by [`ColdMutex::lock`] on the host.
  #[cfg(feature = "std")]
  pub(crate) type ColdMutexGuard<'a, T> = MutexGuard<'a, T>;

  #[cfg(feature = "std")]
  impl<T> ColdMutex<T> {
    /// Wraps `val` in a lock that is immediately free.
    #[inline]
    pub(crate) const fn new(val: T) -> Self {
      Self {
        inner: Mutex::new(val),
      }
    }

    /// Acquires the lock, recovering the inner value if a previous holder panicked.
    #[inline]
    pub(crate) fn lock(&self) -> ColdMutexGuard<'_, T> {
      self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
  }

  /// Lock protecting one cold value that may be reached from any thread.
  #[cfg(not(feature = "std"))]
  pub(crate) struct ColdMutex<T> {
    /// Set while a thread holds the lock.
    locked: AtomicBool,
    /// Value protected by [`Self::locked`].
    value: UnsafeCell<T>,
  }

  // SAFETY: the spin flag hands exclusive access to `value` to one holder at a
  // time, and the release store in `Drop` publishes the holder's writes before
  // the next acquire. `T: Send` is the bound that makes moving the value between
  // the callers of `lock` sound.
  #[cfg(not(feature = "std"))]
  unsafe impl<T: Send> Sync for ColdMutex<T> {}
  // SAFETY: the lock owns its value outright; moving the whole lock transfers the
  // only access path to it.
  #[cfg(not(feature = "std"))]
  unsafe impl<T: Send> Send for ColdMutex<T> {}

  /// Guard handed out by [`ColdMutex::lock`] on a bare target.
  #[cfg(not(feature = "std"))]
  pub(crate) struct ColdMutexGuard<'a, T> {
    /// Lock to release when the guard drops.
    lock: &'a ColdMutex<T>,
  }

  #[cfg(not(feature = "std"))]
  impl<'a, T> Deref for ColdMutexGuard<'a, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
      // SAFETY: the guard proves this thread holds the lock, so no other thread
      // mutates the value until the guard drops.
      unsafe { &*self.lock.value.get() }
    }
  }

  #[cfg(not(feature = "std"))]
  impl<T> DerefMut for ColdMutexGuard<'_, T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut T {
      // SAFETY: the exclusive guard borrow makes this the only reference to the
      // value for the lifetime of `self`.
      unsafe { &mut *self.lock.value.get() }
    }
  }

  #[cfg(not(feature = "std"))]
  impl<T> Drop for ColdMutexGuard<'_, T> {
    #[inline]
    fn drop(&mut self) {
      self.lock.locked.store(false, Ordering::Release);
    }
  }

  #[cfg(not(feature = "std"))]
  impl<T> ColdMutex<T> {
    /// Wraps `val` in a lock that is immediately free.
    #[inline]
    pub(crate) const fn new(val: T) -> Self {
      Self {
        locked: AtomicBool::new(false),
        value: UnsafeCell::new(val),
      }
    }

    /// Spins until the lock is acquired.
    #[inline]
    pub(crate) fn lock(&self) -> ColdMutexGuard<'_, T> {
      while self
        .locked
        .compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed)
        .is_err()
      {
        spin_loop();
      }
      ColdMutexGuard { lock: self }
    }
  }
}

pub(crate) use imp::ColdMutex;
