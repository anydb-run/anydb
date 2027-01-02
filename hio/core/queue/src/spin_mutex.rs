//! Lightweight spin mutex backed by [`Backoff`] for rare OS registration tables.
//!
//! Intended strictly for short, non-blocking critical sections at process-global
//! OS boundaries (such as signal handler registration) where a standard mutex is
//! banned or poison-tracking is unwanted.

use core::{
  cell::UnsafeCell,
  marker::PhantomData,
  ops::{Deref, DerefMut},
  sync::atomic::{AtomicBool, Ordering},
};

use crate::Backoff;

/// Mutual-exclusion spin lock protecting `T`.
pub struct SpinMutex<T> {
  locked: AtomicBool,
  val: UnsafeCell<T>,
}

// SAFETY: `SpinMutex` serializes access to `val` via `locked`, so `&SpinMutex<T>`
// can be shared safely across threads whenever `T: Send`.
unsafe impl<T: Send> Sync for SpinMutex<T> {}
// SAFETY: Owning `SpinMutex<T>` transfers exclusive ownership of `T`.
unsafe impl<T: Send> Send for SpinMutex<T> {}

/// Guard releasing a [`SpinMutex`] lock on drop.
pub struct SpinMutexGuard<'a, T> {
  lock: &'a SpinMutex<T>,
  _marker: PhantomData<*mut T>,
}

// SAFETY: `SpinMutexGuard` only permits `&T` sharing across threads via `Sync`;
// shared references to `T` are sound across threads iff `T: Sync`.
unsafe impl<T: Sync> Sync for SpinMutexGuard<'_, T> {}

impl<T> SpinMutex<T> {
  /// Creates an unlocked [`SpinMutex`] wrapping `val`.
  #[must_use]
  #[inline]
  pub const fn new(val: T) -> Self {
    Self {
      locked: AtomicBool::new(false),
      val: UnsafeCell::new(val),
    }
  }

  /// Acquires the lock, spinning and backing off until exclusive access is obtained.
  #[inline]
  pub fn lock(&self) -> SpinMutexGuard<'_, T> {
    let mut backoff = Backoff::new();
    while self
      .locked
      .compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed)
      .is_err()
    {
      while self.locked.load(Ordering::Relaxed) {
        backoff.snooze();
      }
    }
    SpinMutexGuard {
      lock: self,
      _marker: PhantomData,
    }
  }
}

impl<T> Deref for SpinMutexGuard<'_, T> {
  type Target = T;

  #[inline]
  fn deref(&self) -> &T {
    // SAFETY: holding this guard guarantees exclusive access to `val`.
    unsafe { &*self.lock.val.get() }
  }
}

impl<T> DerefMut for SpinMutexGuard<'_, T> {
  #[inline]
  fn deref_mut(&mut self) -> &mut T {
    // SAFETY: holding this guard guarantees exclusive mutable access to `val`.
    unsafe { &mut *self.lock.val.get() }
  }
}

impl<T> Drop for SpinMutexGuard<'_, T> {
  #[inline]
  fn drop(&mut self) {
    self.lock.locked.store(false, Ordering::Release);
  }
}
