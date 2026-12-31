//! Cache-line padding wrapper preventing false sharing across threads and cores.

use core::{
  fmt,
  ops::{Deref, DerefMut},
};

/// Wraps `T` aligned to the target CPU destructive-interference cache line size.
#[cfg_attr(
  any(
    target_arch = "x86_64",
    target_arch = "aarch64",
    target_arch = "arm64ec",
    target_arch = "powerpc64",
  ),
  repr(C, align(128))
)]
#[cfg_attr(
  any(
    target_arch = "arm",
    target_arch = "mips",
    target_arch = "mips32r6",
    target_arch = "riscv32",
  ),
  repr(C, align(32))
)]
#[cfg_attr(
  not(any(
    target_arch = "x86_64",
    target_arch = "aarch64",
    target_arch = "arm64ec",
    target_arch = "powerpc64",
    target_arch = "arm",
    target_arch = "mips",
    target_arch = "mips32r6",
    target_arch = "riscv32",
  )),
  repr(C, align(64))
)]
pub struct CachePad<T>(pub T);

impl<T> CachePad<T> {
  /// Wraps `val` in a cache-line padded cell.
  #[inline]
  pub const fn new(val: T) -> Self {
    Self(val)
  }
}

impl<T: Default> Default for CachePad<T> {
  #[inline]
  fn default() -> Self {
    Self(T::default())
  }
}

impl<T: Clone> Clone for CachePad<T> {
  #[inline]
  fn clone(&self) -> Self {
    Self(self.0.clone())
  }
}

impl<T: Copy> Copy for CachePad<T> {}

impl<T> From<T> for CachePad<T> {
  #[inline]
  fn from(val: T) -> Self {
    Self(val)
  }
}

impl<T> Deref for CachePad<T> {
  type Target = T;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl<T> DerefMut for CachePad<T> {
  #[inline]
  fn deref_mut(&mut self) -> &mut Self::Target {
    &mut self.0
  }
}

impl<T: fmt::Debug> fmt::Debug for CachePad<T> {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_tuple("CachePad").field(&self.0).finish()
  }
}
