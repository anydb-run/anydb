use std::mem::MaybeUninit;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
use std::{
  cell::RefCell,
  os::fd::{OwnedFd, RawFd},
  rc::Rc,
};

#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
use hio_posix::MAX_RW_LEN;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
use hio_slab::SlotKey;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
use hio_trait::BufResult;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
use hio_trait::IoBufMut;
#[cfg(any(feature = "tcp", feature = "uds"))]
use hio_trait::IoResult;
#[cfg(any(feature = "tcp", feature = "uds"))]
use hio_trait::Shutdown;
use hio_trait::{IoBuf, IoError};
use libc::MSG_NOSIGNAL;
#[cfg(any(feature = "tcp", feature = "uds"))]
use libc::c_int;

use super::*;
use crate::cancel::BufRawGuard;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
use crate::cancel::complete_recv;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
use crate::cancel::complete_send;
#[cfg(any(feature = "tcp", feature = "uds"))]
use crate::cancel::res_ok;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
use crate::cancel::{CTX_BYTE_CNT, UringOp};
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
use crate::uring::DriverInner;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
use crate::uring::abi::Sqe;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
use crate::uring::abi::op_code::OP_RECV;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
use crate::uring::abi::op_code::OP_SEND;
#[cfg(any(feature = "tcp", feature = "uds"))]
use crate::uring::abi::op_code::OP_SHUTDOWN;

/// Receive of one contiguous buffer.
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
pub(crate) struct RecvOp<B: IoBufMut> {
  /// Connected descriptor slot, retained inside `submit_in`.
  pub(crate) fd_slot: u32,
  /// Raw descriptor cached for `Sqe`.
  pub(crate) raw_fd: RawFd,
  /// Fixed-table index of the socket, when it owns one.
  pub(crate) fixed_idx: Option<u32>,
  /// Destination buffer.
  pub(crate) buf: B,
}

#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
impl<B: IoBufMut> UringOp for RecvOp<B> {
  type Raw = (BufRawGuard<B>, SharedFd);
  type Output = BufResult<usize, B>;

  #[inline]
  fn kind(&self) -> u8 {
    OP_RECV
  }

  fn submit_in(
    self,
    driver: &Rc<RefCell<DriverInner>>,
    inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let fd = SharedFd::retain(driver, inner, self.fd_slot, self.raw_fd);
    let (raw, ptr, cap) = self.buf.into_raw_mut();
    // The kernel field is 32 bits wide, so a larger buffer is offered its
    // representable prefix.
    let len = cap.min(MAX_RW_LEN) as u32;
    let sqe =
      Sqe::prep_recv(fd.as_raw_fd(), ptr, len, 0, key.encode()).with_maybe_fixed(self.fixed_idx);
    // SAFETY: `raw` is the token of the matching split call and is un-restored.
    (sqe, (unsafe { BufRawGuard::new(raw) }, fd))
  }

  #[inline]
  fn release_in(raw: &mut Self::Raw, inner: &mut DriverInner) -> Option<OwnedFd> {
    raw.1.take_release_in(inner)
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    // SAFETY: inherited from the trait method contract.
    unsafe { complete_recv(raw, res) }
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    (Err(err), self.buf)
  }
}

/// Send of one contiguous buffer.
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
pub(crate) struct SendOp<B: IoBuf> {
  /// Connected descriptor slot, retained inside `submit_in`.
  pub(crate) fd_slot: u32,
  /// Raw descriptor cached for `Sqe`.
  pub(crate) raw_fd: RawFd,
  /// Fixed-table index of the socket, when it owns one.
  pub(crate) fixed_idx: Option<u32>,
  /// Source buffer.
  pub(crate) buf: B,
}

#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
impl<B: IoBuf> UringOp for SendOp<B> {
  type Raw = (BufRawGuard<B>, SharedFd);
  type Output = BufResult<usize, B>;

  #[inline]
  fn kind(&self) -> u8 {
    OP_SEND
  }

  fn submit_in(
    self,
    driver: &Rc<RefCell<DriverInner>>,
    inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let fd = SharedFd::retain(driver, inner, self.fd_slot, self.raw_fd);
    let (raw, ptr, len) = self.buf.into_raw();
    let len = len.min(MAX_RW_LEN) as u32;
    // `MSG_NOSIGNAL` keeps a closed peer from raising `SIGPIPE` in the loop.
    let sqe = Sqe::prep_send(fd.as_raw_fd(), ptr, len, MSG_NOSIGNAL, key.encode())
      .with_maybe_fixed(self.fixed_idx);
    // SAFETY: `raw` is the token of the matching split call and is un-restored.
    (sqe, (unsafe { BufRawGuard::new(raw) }, fd))
  }

  #[inline]
  fn release_in(raw: &mut Self::Raw, inner: &mut DriverInner) -> Option<OwnedFd> {
    raw.1.take_release_in(inner)
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    // SAFETY: inherited from the trait method contract.
    unsafe { complete_send(raw, res) }
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    (Err(err), self.buf)
  }
}

/// Shutdown of one or both halves of a connected socket.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) struct ShutdownOp {
  /// Connected descriptor, shared with the handle.
  pub(crate) fd: SharedFd,
  /// Fixed-table index of the socket, when it owns one.
  pub(crate) fixed_idx: Option<u32>,
  /// `SHUT_*` constant the kernel applies.
  pub(crate) how: c_int,
}

#[cfg(any(feature = "tcp", feature = "uds"))]
impl UringOp for ShutdownOp {
  type Raw = SharedFd;
  type Output = IoResult<()>;

  #[inline]
  fn kind(&self) -> u8 {
    OP_SHUTDOWN
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    (
      Sqe::prep_shutdown(self.fd.as_raw_fd(), self.how, key.encode())
        .with_maybe_fixed(self.fixed_idx),
      self.fd,
    )
  }

  unsafe fn complete(_raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    res_ok(res)
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    Err(err)
  }
}

/// Kernel shutdown constant for `how`.
#[cfg(any(feature = "tcp", feature = "uds"))]
#[inline]
pub(crate) fn shutdown_how(how: Shutdown) -> c_int {
  match how {
    Shutdown::Read => libc::SHUT_RD,
    Shutdown::Write => libc::SHUT_WR,
    Shutdown::Both => libc::SHUT_RDWR,
  }
}
