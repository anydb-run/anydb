//! Raw guards that release buffers of cancelled operations.

#![cfg(any(
  feature = "tcp",
  feature = "udp",
  feature = "uds",
  feature = "fs",
  feature = "net"
))]

use super::*;

/// Owning heap guard whose address stays fixed for the whole request.
///
/// The entry points at fields of the boxed value, so the value must not move or
/// be borrowed through a reference that outlives the submission. The guard owns
/// the allocation through a raw pointer and rebuilds the box on drop.
#[cfg(any(
  feature = "tcp",
  feature = "udp",
  feature = "uds",
  feature = "fs",
  feature = "net"
))]
pub(crate) struct BoxRawGuard<T>(NonNull<T>);

#[cfg(any(
  feature = "tcp",
  feature = "udp",
  feature = "uds",
  feature = "fs",
  feature = "net"
))]
impl<T> BoxRawGuard<T> {
  /// Moves `val` to the heap and owns it at its fixed address.
  #[inline]
  pub(crate) fn new(val: T) -> Self {
    Self(NonNull::from(Box::leak(Box::new(val))))
  }

  /// Read-only address of the boxed value.
  #[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
  #[inline]
  pub(crate) fn as_ptr(&self) -> *const T {
    self.0.as_ptr()
  }

  /// Writable address of the boxed value.
  #[cfg(any(feature = "tcp", feature = "udp", feature = "fs", feature = "net"))]
  #[inline]
  pub(crate) fn as_mut_ptr(&self) -> *mut T {
    self.0.as_ptr()
  }

  /// Rebuilds the owned value and suppresses this guard's destructor.
  ///
  /// # Safety
  ///
  /// The kernel must no longer read the boxed value, and the guard must not be
  /// used afterwards.
  #[cfg(any(feature = "tcp", feature = "uds", feature = "fs"))]
  #[inline]
  pub(crate) unsafe fn into_inner(self) -> T {
    let me = ManuallyDrop::new(self);
    // SAFETY: `me` suppresses the guard's destructor, so the allocation is
    // rebuilt and released exactly once here.
    unsafe { *Box::from_raw(me.0.as_ptr()) }
  }
}

#[cfg(any(
  feature = "tcp",
  feature = "udp",
  feature = "uds",
  feature = "fs",
  feature = "net"
))]
impl<T> Drop for BoxRawGuard<T> {
  #[inline]
  fn drop(&mut self) {
    // SAFETY: this guard is the only owner of the allocation, and `self` is
    // dropped exactly once.
    unsafe { drop(Box::from_raw(self.0.as_ptr())) };
  }
}
