//! Built-in `io_uring` operations.

#[cfg(any(feature = "net", feature = "fs"))]
use std::os::fd::{FromRawFd, IntoRawFd, OwnedFd};

use super::*;

/// Immediate no-op operation.
pub(crate) struct NopOp;

impl UringOp for NopOp {
  type Raw = ();
  type Output = IoResult<()>;

  #[inline]
  fn kind(&self) -> u8 {
    op_code::OP_NOP
  }

  #[inline]
  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, ()) {
    (Sqe::prep_nop(key.encode()), ())
  }

  unsafe fn complete(_raw: (), res: i32, _cqe_flag: u32) -> IoResult<()> {
    if res < 0 {
      Err(IoError::from(io::Error::from_raw_os_error(-res)))
    } else {
      Ok(())
    }
  }

  #[inline]
  fn fail(self, err: IoError) -> IoResult<()> {
    Err(err)
  }
}

/// Readable poll on one descriptor, optionally under an inline deadline.
pub(crate) struct PollInOp {
  /// Descriptor whose read readiness is awaited.
  fd: RawFd,
}

impl PollInOp {
  /// Awaits readable data on `fd`.
  #[inline]
  pub(crate) fn new(fd: RawFd) -> Self {
    Self { fd }
  }
}

impl UringOp for PollInOp {
  type Raw = ();
  type Output = IoResult<()>;

  #[inline]
  fn kind(&self) -> u8 {
    op_code::OP_POLL_ADD
  }

  #[inline]
  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, ()) {
    (Sqe::prep_poll_in(self.fd, key.encode()), ())
  }

  unsafe fn complete(_raw: (), res: i32, _cqe_flag: u32) -> IoResult<()> {
    if res < 0 {
      Err(IoError::from(io::Error::from_raw_os_error(-res)))
    } else {
      Ok(())
    }
  }

  #[inline]
  fn fail(self, err: IoError) -> IoResult<()> {
    Err(err)
  }
}

/// Whether a failed close left the descriptor open.
///
/// None of these errno values can be reported after the kernel removed the
/// descriptor from its table, so the caller still owns the raw descriptor.
#[cfg(any(feature = "net", feature = "fs"))]
#[inline]
pub(crate) fn close_recoverable(code: i32) -> bool {
  matches!(
    code,
    libc::EAGAIN | libc::ECANCELED | libc::EINVAL | libc::EOPNOTSUPP | libc::EPERM | libc::EACCES
  )
}

/// Asynchronous close of one descriptor.
#[cfg(any(feature = "net", feature = "fs"))]
pub(crate) struct CloseOp {
  /// Descriptor the kernel closes when the operation completes.
  pub(crate) fd: OwnedFd,
}

#[cfg(any(feature = "net", feature = "fs"))]
impl UringOp for CloseOp {
  type Raw = RawFd;
  type Output = IoResult<()>;

  /// A close must reach the kernel even when the future is dropped, so the
  /// descriptor is never left open; cancelling it would race the close.
  const CANCEL_ON_DROP: bool = false;

  /// A dropped close hands its descriptor to the completion pass, which closes
  /// it when the kernel reports a recoverable error and leaves it open.
  #[inline]
  fn close_orphan_fd(raw: &RawFd) -> Option<RawFd> {
    Some(*raw)
  }

  #[inline]
  fn kind(&self) -> u8 {
    op_code::OP_CLOSE
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, RawFd) {
    let fd = self.fd.into_raw_fd();
    (Sqe::prep_close(fd, key.encode()), fd)
  }

  unsafe fn complete(fd: RawFd, res: i32, _cqe_flag: u32) -> IoResult<()> {
    if res < 0 {
      if close_recoverable(-res) {
        // SAFETY: a recoverable error leaves `fd` open, so this value still
        // uniquely owns it and releases it exactly once.
        unsafe { drop(OwnedFd::from_raw_fd(fd)) };
      }
      Err(IoError::from(io::Error::from_raw_os_error(-res)))
    } else {
      // A successful close already released `fd` in the kernel.
      Ok(())
    }
  }

  fn drop_completed(fd: RawFd, res: i32, _cqe_flag: u32) {
    // A landed close the future dropped before harvesting still has to release
    // the descriptor when the kernel left it open on a recoverable error.
    if res < 0 && close_recoverable(-res) {
      // SAFETY: a recoverable error leaves `fd` open, so this value still
      // uniquely owns it and releases it exactly once.
      unsafe { drop(OwnedFd::from_raw_fd(fd)) };
    }
  }

  fn fail(self, err: IoError) -> IoResult<()> {
    drop(self.fd);
    Err(err)
  }
}
