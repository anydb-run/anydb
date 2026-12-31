//! Control-message length conversions shared by POSIX backends.

/// Normalizes `cmsg_len` / `msg_controllen` across glibc (`usize`) and musl (`u32`).
pub trait CtrlLen {
  /// Narrows a byte length to the field's storage type.
  fn from_usize(len: usize) -> Self;

  /// Widens the field value to `usize`.
  fn to_usize(self) -> usize;
}

impl CtrlLen for u32 {
  #[inline]
  fn from_usize(len: usize) -> Self {
    len as u32
  }

  #[inline]
  fn to_usize(self) -> usize {
    self as usize
  }
}

impl CtrlLen for usize {
  #[inline]
  fn from_usize(len: usize) -> Self {
    len
  }

  #[inline]
  fn to_usize(self) -> usize {
    self
  }
}
