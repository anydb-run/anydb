//! Lock-free shared byte budget ledger across producers and consumers.

use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Lock-free shared byte reservation ledger with a fixed upper bound.
///
/// Clones share one underlying atomic counter without locks or spinning busy
/// waits, guaranteeing concurrent callers never overshoot [`Self::cap`] and
/// releasing reservations back to zero without underflow.
#[derive(Clone, Debug)]
pub struct ByteBudget {
  inner: Arc<ByteBudgetInner>,
}

#[derive(Debug)]
struct ByteBudgetInner {
  used: AtomicUsize,
  cap: usize,
}

impl ByteBudget {
  /// Builds a shared byte ledger capping concurrent reservations at `cap.max(1)`.
  #[inline]
  #[must_use]
  pub fn new(cap: usize) -> Self {
    Self {
      inner: Arc::new(ByteBudgetInner {
        used: AtomicUsize::new(0),
        cap: cap.max(1),
      }),
    }
  }

  /// Configured maximum concurrent reserved bytes.
  #[inline]
  #[must_use]
  pub fn cap(&self) -> usize {
    self.inner.cap
  }

  /// Bytes currently reserved across all clones of this budget.
  #[inline]
  #[must_use]
  pub fn used(&self) -> usize {
    self.inner.used.load(Ordering::Acquire)
  }

  /// Attempts to reserve `bytes` atomically without exceeding [`Self::cap`].
  ///
  /// Uses a lock-free `compare_exchange_weak` loop without mutexes or spin
  /// waiting; concurrent callers never commit more than `cap` bytes and
  /// zero-byte reservations always succeed.
  #[inline]
  pub fn try_reserve(&self, bytes: usize) -> bool {
    if bytes == 0 {
      return true;
    }
    if bytes > self.inner.cap {
      return false;
    }
    let mut cur = self.inner.used.load(Ordering::Relaxed);
    loop {
      let Some(next) = cur.checked_add(bytes) else {
        return false;
      };
      if next > self.inner.cap {
        return false;
      }
      match self
        .inner
        .used
        .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Relaxed)
      {
        Ok(_) => return true,
        Err(observed) => cur = observed,
      }
    }
  }

  /// Releases `bytes` back to the shared budget, saturating at zero.
  #[inline]
  pub fn release(&self, bytes: usize) {
    if bytes == 0 {
      return;
    }
    let mut cur = self.inner.used.load(Ordering::Relaxed);
    loop {
      let next = cur.saturating_sub(bytes);
      match self
        .inner
        .used
        .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Relaxed)
      {
        Ok(_) => return,
        Err(observed) => cur = observed,
      }
    }
  }
}
