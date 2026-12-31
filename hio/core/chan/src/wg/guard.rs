//! RAII active task guard for [`WaitGroup`](super::WaitGroup).

use core::{ops::Deref, ptr::NonNull, sync::atomic::Ordering};

use super::{
  WGI_ANY_WAIT_MASK, WGI_GUARD_MASK, WGI_GUARD_SHIFT, WGI_GUARD_UNIT, WGI_OWNER_SHIFT,
  WGI_OWNER_UNIT, WaitGroupInner,
};

/// RAII active task guard tied to a [`WaitGroup<T>`](super::WaitGroup).
pub struct WaitGuard<T = ()> {
  pub(super) ptr: NonNull<WaitGroupInner<T>>,
}

// SAFETY: `WaitGuard` keeps `WaitGroupInner<T>` alive via `WGI_GUARD_UNIT` and accesses `&T`.
unsafe impl<T: Send + Sync> Send for WaitGuard<T> {}
// SAFETY: `&WaitGuard<T>` only reads shared `&T`.
unsafe impl<T: Send + Sync> Sync for WaitGuard<T> {}

impl<T> WaitGuard<T> {
  #[inline(always)]
  fn inner(&self) -> &WaitGroupInner<T> {
    // SAFETY: live `WaitGuard` contributes `WGI_GUARD_UNIT` keeping `self.ptr` valid.
    unsafe { self.ptr.as_ref() }
  }

  /// Shared reference to embedded context `T`.
  #[inline]
  pub fn data(&self) -> &T {
    &self.inner().data
  }

  #[cold]
  #[inline(never)]
  unsafe fn drop_wake(ptr: NonNull<WaitGroupInner<T>>, next: u64) {
    // SAFETY: the dropping thread's CAS exchanged `WGI_GUARD_UNIT` for a
    // temporary `WGI_OWNER_UNIT`, so `ptr` stays alive through this wake.
    let inner = unsafe { ptr.as_ref() };
    let new_cnt = ((next & WGI_GUARD_MASK) >> WGI_GUARD_SHIFT) as usize;
    // The CAS only takes this path while a wait bit is set, so a waiter may be
    // parked even when the count still exceeds the threshold.
    inner.wake_if_ready(new_cnt);
    let prev = inner.state.fetch_sub(WGI_OWNER_UNIT, Ordering::AcqRel);
    if (prev >> WGI_OWNER_SHIFT) == 1 && (prev & WGI_GUARD_MASK) == 0 {
      // SAFETY: this released the last owner ref and no guard remains.
      unsafe { drop(Box::from_raw(ptr.as_ptr())) };
    }
  }
}

impl<T> Deref for WaitGuard<T> {
  type Target = T;

  #[inline]
  fn deref(&self) -> &T {
    &self.inner().data
  }
}

impl<T> Clone for WaitGuard<T> {
  #[inline]
  fn clone(&self) -> Self {
    self
      .inner()
      .state
      .fetch_add(WGI_GUARD_UNIT, Ordering::Relaxed);
    Self { ptr: self.ptr }
  }
}

impl<T> Drop for WaitGuard<T> {
  #[inline]
  fn drop(&mut self) {
    let state = &self.inner().state;
    let mut cur = state.load(Ordering::Relaxed);
    loop {
      // A guard drop must not release the last reference before the wake path
      // finishes touching the inner state. When a wait bit is set, exchange the
      // guard ref for a temporary owner ref in the same atomic update.
      let has_wait = (cur & WGI_ANY_WAIT_MASK) != 0;
      let next = if has_wait {
        cur - WGI_GUARD_UNIT + WGI_OWNER_UNIT
      } else {
        cur - WGI_GUARD_UNIT
      };
      match state.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Relaxed) {
        Ok(_) => {
          if has_wait {
            // SAFETY: `next` carries the temporary owner ref acquired above.
            unsafe { Self::drop_wake(self.ptr, next) };
          } else if (cur >> WGI_OWNER_SHIFT) == 0 && (next & WGI_GUARD_MASK) == 0 {
            // SAFETY: this was the last guard and no owner ref remains.
            unsafe { drop(Box::from_raw(self.ptr.as_ptr())) };
          }
          return;
        }
        Err(actual) => cur = actual,
      }
    }
  }
}
