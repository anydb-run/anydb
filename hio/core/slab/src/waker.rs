//! Single-slot waker cell releasing old wakers outside list borrows.

use core::{cell::Cell, task::Waker};

/// Waker slot of a stack-pinned waiter.
///
/// The resource owner replaces the waker while the future only holds a shared
/// borrow, so the stored option lives in a [`Cell`]. Every access is a `take` or
/// a `replace`, both of which hand the old waker back to the caller instead of
/// dropping it in place, so its destructor may re-enter the owner.
pub struct WakerSlot(Cell<Option<Waker>>);

impl WakerSlot {
  /// Creates an empty waker slot.
  #[inline]
  pub const fn new() -> Self {
    Self(Cell::new(None))
  }

  /// Takes the stored waker, leaving `None` behind.
  #[inline]
  pub fn take(&self) -> Option<Waker> {
    self.0.take()
  }

  /// Replaces the stored waker and returns the previous one.
  #[inline]
  pub fn replace(&self, waker: Option<Waker>) -> Option<Waker> {
    self.0.replace(waker)
  }

  /// Stores `waker` unless the slot already targets it.
  ///
  /// Keeps the existing waker stored while `will_wake` and `waker.clone()`
  /// run so any re-entrant wake inside a custom waker hook still observes it,
  /// then returns the displaced waker for the caller to drop outside borrows.
  #[inline]
  pub fn refresh(&self, waker: &Waker) -> Option<Waker> {
    if let Some(old) = self.0.take() {
      let same = old.will_wake(waker);
      self.0.set(Some(old));
      if same {
        return None;
      }
    }
    let cloned = waker.clone();
    self.0.replace(Some(cloned))
  }
}

impl Default for WakerSlot {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}
