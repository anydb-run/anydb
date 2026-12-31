//! RAII permit leases of the single-core semaphore.

use alloc::rc::Rc;
use core::{
  fmt::{Debug, Formatter, Result as FmtResult},
  ptr,
};

use super::Semaphore;

/// RAII lease of `cnt` permits borrowed from a [`Semaphore`].
///
/// Dropping the lease returns its permits to the semaphore and wakes the front
/// waiter, so `select` cancellation never leaks capacity.
pub struct SemaphorePermit<'a> {
  /// Semaphore the permits are borrowed from.
  pub(super) sem: &'a Semaphore,
  /// Number of permits held by this lease.
  pub(super) cnt: usize,
}

impl SemaphorePermit<'_> {
  /// Returns the number of permits held by this lease.
  #[inline]
  pub fn cnt(&self) -> usize {
    self.cnt
  }

  /// Consumes the lease without returning its permits.
  #[inline]
  pub fn forget(mut self) {
    // Dropping the lease still runs, but returns nothing.
    self.cnt = 0;
  }

  /// Splits `n` permits off this lease, or returns `None` when it holds fewer.
  #[inline]
  pub fn split(&mut self, n: usize) -> Option<Self> {
    if n > self.cnt {
      return None;
    }
    self.cnt -= n;
    Some(Self {
      sem: self.sem,
      cnt: n,
    })
  }

  /// Merges `other` into this lease, leaving `other` empty.
  ///
  /// # Panics
  ///
  /// Panics when `other` comes from a different semaphore, because merging
  /// would move capacity between two independent instances, or when the merged
  /// count would overflow `usize`.
  #[inline]
  pub fn merge(&mut self, mut other: Self) {
    assert!(
      ptr::eq(self.sem, other.sem),
      "a permit may only merge into a lease of the same semaphore"
    );
    // Merge before clearing `other`, so a panic still lets its destructor
    // refund the permits it still holds.
    self.cnt = self
      .cnt
      .checked_add(other.cnt)
      .expect("merged semaphore permit count overflows usize");
    other.cnt = 0;
  }

  /// Converts the borrowing lease into one that keeps `sem` alive.
  ///
  /// The `Rc` must be the semaphore this lease was acquired from.
  #[inline]
  pub(super) fn into_owned(mut self, sem: Rc<Semaphore>) -> OwnedSemaphorePermit {
    assert!(
      ptr::eq(self.sem, Rc::as_ptr(&sem)),
      "owned permit must come from the same semaphore"
    );
    let cnt = self.cnt;
    self.cnt = 0;
    OwnedSemaphorePermit { sem, cnt }
  }
}

impl Debug for SemaphorePermit<'_> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("SemaphorePermit")
      .field("cnt", &self.cnt)
      .finish()
  }
}

impl Drop for SemaphorePermit<'_> {
  #[inline]
  fn drop(&mut self) {
    // A drop must never panic, so the lease uses the capping refund instead of
    // the asserting `add_permit`.
    self.sem.refund_permit(self.cnt);
  }
}

/// RAII lease of permits that keeps its [`Semaphore`] alive through an `Rc`.
///
/// Returned by the owned acquire variants when a guard must outlive a borrow of
/// the semaphore owner, for example a lease stored next to the owner handle.
pub struct OwnedSemaphorePermit {
  sem: Rc<Semaphore>,
  cnt: usize,
}

impl OwnedSemaphorePermit {
  /// Returns the number of permits held by this lease.
  #[inline]
  pub fn cnt(&self) -> usize {
    self.cnt
  }

  /// Consumes the lease without returning its permits.
  #[inline]
  pub fn forget(mut self) {
    self.cnt = 0;
  }
}

impl Debug for OwnedSemaphorePermit {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("OwnedSemaphorePermit")
      .field("cnt", &self.cnt)
      .finish()
  }
}

impl Drop for OwnedSemaphorePermit {
  #[inline]
  fn drop(&mut self) {
    self.sem.refund_permit(self.cnt);
  }
}
