//! Lock wrapper shared by the wait-group waker lists.

/// Mutex used by the wait-group waker lists.
///
/// Native builds use the parking-lot lock. Miri rejects the parking-lot slow
/// path under strict provenance, and a contended registration list would reach
/// it, so the interpreter uses a tiny spin lock with the same API instead.
#[cfg(not(miri))]
pub(super) type WgMutex<T> = parking_lot::Mutex<T>;

#[cfg(miri)]
use core::ops::{Deref, DerefMut};
#[cfg(miri)]
use core::sync::atomic::Ordering;
#[cfg(miri)]
use core::{cell::UnsafeCell, hint::spin_loop, sync::atomic::AtomicBool};

#[cfg(miri)]
pub(super) struct WgMutex<T> {
  locked: AtomicBool,
  value: UnsafeCell<T>,
}

#[cfg(miri)]
// SAFETY: the spin lock grants one mutable borrow of `value` at a time.
unsafe impl<T: Send> Sync for WgMutex<T> {}

#[cfg(miri)]
impl<T> WgMutex<T> {
  #[inline]
  pub(super) const fn new(value: T) -> Self {
    Self {
      locked: AtomicBool::new(false),
      value: UnsafeCell::new(value),
    }
  }

  #[inline]
  pub(super) fn lock(&self) -> WgGuard<'_, T> {
    while self
      .locked
      .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
      .is_err()
    {
      spin_loop();
    }
    WgGuard { owner: self }
  }
}

#[cfg(miri)]
pub(super) struct WgGuard<'a, T> {
  owner: &'a WgMutex<T>,
}

#[cfg(miri)]
impl<T> Deref for WgGuard<'_, T> {
  type Target = T;

  #[inline]
  fn deref(&self) -> &T {
    // SAFETY: the guard holds the spin lock, so no other borrow exists.
    unsafe { &*self.owner.value.get() }
  }
}

#[cfg(miri)]
impl<T> DerefMut for WgGuard<'_, T> {
  #[inline]
  fn deref_mut(&mut self) -> &mut T {
    // SAFETY: the guard holds the spin lock, so this is the only borrow.
    unsafe { &mut *self.owner.value.get() }
  }
}

#[cfg(miri)]
impl<T> Drop for WgGuard<'_, T> {
  #[inline]
  fn drop(&mut self) {
    self.owner.locked.store(false, Ordering::Release);
  }
}
