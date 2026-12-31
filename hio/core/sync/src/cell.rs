//! Single-core once-initialized cell.

use core::{
  cell::{Cell, UnsafeCell},
  fmt::{Debug, Formatter, Result as FmtResult},
  marker::PhantomData,
  mem::MaybeUninit,
};

/// Cell holding a value written at most once.
///
/// The value is pinned to one core through `PhantomData<*mut ()>`, so no
/// initialization or read crosses a core boundary and no atomic instruction is
/// needed. A write through `&self` happens only while the cell is still empty,
/// so a reference handed out by [`Self::get`] never observes a write.
pub struct OnceCell<T> {
  /// Stored value, written while empty and dropped only with unique access.
  value: UnsafeCell<MaybeUninit<T>>,
  /// Whether `value` holds an initialized value.
  initialized: Cell<bool>,
  /// Marks the cell as neither `Send` nor `Sync`.
  _not_cross_core: PhantomData<*mut ()>,
}

impl<T> OnceCell<T> {
  /// Creates an empty cell.
  #[inline]
  pub const fn new() -> Self {
    Self {
      value: UnsafeCell::new(MaybeUninit::uninit()),
      initialized: Cell::new(false),
      _not_cross_core: PhantomData,
    }
  }

  /// Whether a value is stored.
  #[inline]
  pub fn is_initialized(&self) -> bool {
    self.initialized.get()
  }

  /// Borrows the stored value.
  #[inline]
  pub fn get(&self) -> Option<&T> {
    if !self.initialized.get() {
      return None;
    }
    // SAFETY: the flag is set only while `value` holds an initialized value
    // that is never replaced, and the returned borrow keeps it alive.
    Some(unsafe { (*self.value.get()).assume_init_ref() })
  }

  /// Mutably borrows the stored value.
  #[inline]
  pub fn get_mut(&mut self) -> Option<&mut T> {
    if !self.initialized.get() {
      return None;
    }
    // SAFETY: the flag is set only while `value` holds an initialized value,
    // and unique access rules out a shared borrow that could alias it.
    Some(unsafe { self.value.get_mut().assume_init_mut() })
  }

  /// Takes the stored value out and leaves the cell empty.
  #[inline]
  pub fn take(&mut self) -> Option<T> {
    if !self.initialized.replace(false) {
      return None;
    }
    // SAFETY: the flag was set, so `value` holds an initialized value that is
    // read out once and never dropped by the cell afterwards.
    Some(unsafe { self.value.get_mut().assume_init_read() })
  }

  /// Consumes the cell and returns the stored value.
  #[inline]
  pub fn into_inner(mut self) -> Option<T> {
    self.take()
  }

  /// Stores `value`, handing it back in `Err` when the cell is already filled.
  #[inline]
  pub fn set(&self, value: T) -> Result<(), T> {
    if self.initialized.get() {
      return Err(value);
    }
    // SAFETY: the cell is empty, so no `&T` from `get` exists, and `write`
    // publishes the complete value on the core that reads it.
    unsafe { self.value.get().write(MaybeUninit::new(value)) };
    self.initialized.set(true);
    Ok(())
  }

  /// Returns the stored value, initializing it with `init` when empty.
  ///
  /// `init` must not re-enter this cell: a nested call still sees an empty cell
  /// and its value would be dropped by the outer store.
  #[inline]
  pub fn get_or_init(&self, init: impl FnOnce() -> T) -> &T {
    if let Some(value) = self.get() {
      return value;
    }
    let _ = self.set(init());
    self.filled()
  }

  /// Returns the stored value, initializing it with `init` when empty and
  /// propagating the error of a failed initialization.
  ///
  /// Like [`Self::get_or_init`], `init` must not re-enter this cell.
  #[inline]
  pub fn get_or_try_init<E>(&self, init: impl FnOnce() -> Result<T, E>) -> Result<&T, E> {
    if let Some(value) = self.get() {
      return Ok(value);
    }
    let _ = self.set(init()?);
    Ok(self.filled())
  }

  /// Borrows the stored value of a cell that was filled by the caller.
  #[inline]
  fn filled(&self) -> &T {
    // SAFETY: every caller reaches this only after `set` stored a value or
    // `get` observed one, and the value is never replaced while borrowed.
    unsafe { (*self.value.get()).assume_init_ref() }
  }
}

impl<T> Drop for OnceCell<T> {
  fn drop(&mut self) {
    if self.initialized.get() {
      // SAFETY: the flag is set only while `value` holds an initialized value
      // that has not been taken out.
      unsafe { self.value.get_mut().assume_init_drop() };
    }
  }
}

impl<T> Default for OnceCell<T> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<T: Clone> Clone for OnceCell<T> {
  #[inline]
  fn clone(&self) -> Self {
    let out = Self::new();
    if let Some(value) = self.get() {
      let _ = out.set(value.clone());
    }
    out
  }
}

impl<T: Debug> Debug for OnceCell<T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("OnceCell")
      .field("value", &self.get())
      .finish()
  }
}
