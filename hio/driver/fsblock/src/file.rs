//! File handle shared by the readiness backends.

use std::{
  fmt,
  os::fd::{AsRawFd, OwnedFd, RawFd},
  ptr,
  rc::{Rc, Weak},
};

use hio_posix::err::invalid_input;
use hio_trait::{IoResult, TXT_FILE_CLOSED};

/// File handle adopted by one loop.
///
/// The descriptor is shared through an `Rc` because an in-flight operation keeps
/// its own clone: a caller may cancel the future and drop this handle while the
/// worker still transfers, and the last clone closes the descriptor only after
/// that operation finished. The value is `!Send` because it holds a weak
/// reference to the loop that owns it.
pub struct BlockFile<T> {
  /// Descriptor the loop owns, taken away by an asynchronous close.
  fd: Option<Rc<OwnedFd>>,
  /// Whether the descriptor was opened with `O_APPEND`.
  append: bool,
  /// Loop that owns this handle.
  driver: Weak<T>,
}

impl<T> BlockFile<T> {
  /// Wraps a validated open descriptor under ownership of `driver`.
  #[inline]
  pub fn from_owned_fd(fd: OwnedFd, append: bool, driver: Weak<T>) -> Self {
    Self {
      fd: Some(Rc::new(fd)),
      append,
      driver,
    }
  }

  /// Raw descriptor, or `-1` once the handle was closed.
  #[inline]
  pub fn raw_fd(&self) -> RawFd {
    self.fd.as_ref().map_or(-1, |fd| fd.as_raw_fd())
  }

  /// Whether the descriptor was opened with `O_APPEND`.
  #[inline]
  pub fn is_append(&self) -> bool {
    self.append
  }

  /// Whether this handle was adopted by `driver`.
  #[inline]
  pub fn belongs_to(&self, driver: &Rc<T>) -> bool {
    ptr::eq(self.driver.as_ptr(), Rc::as_ptr(driver))
  }

  /// Detaches the descriptor, leaving this handle closed.
  #[inline]
  pub fn detach_fd(&mut self) -> Option<Rc<OwnedFd>> {
    self.fd.take()
  }

  /// Clones the descriptor this handle still owns.
  #[inline]
  pub fn cloned_fd(&self) -> IoResult<Rc<OwnedFd>> {
    self
      .fd
      .clone()
      .ok_or_else(|| invalid_input(TXT_FILE_CLOSED))
  }
}

impl<T> AsRawFd for BlockFile<T> {
  #[inline]
  fn as_raw_fd(&self) -> RawFd {
    self.raw_fd()
  }
}

impl<T> fmt::Debug for BlockFile<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("BlockFile")
      .field("fd", &self.raw_fd())
      .finish()
  }
}
