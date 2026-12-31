//! Stream send, receive, readable, listen and shutdown shared by the TCP and Unix seats.
//!
//! Both drivers submit the same completion entries over an adopted socket, so
//! the target resolution and the owner token stay in one place; each driver
//! only differs in how it names and adopts the socket itself.

use std::{cell::RefCell, future::Future, mem::MaybeUninit, os::fd::RawFd, rc::Rc};

use hio_posix::err::last_os_err;
use hio_slab::SlotKey;
use hio_trait::{BufResult, IoBuf, IoBufMut, IoError, IoResult, Shutdown};
use libc::{POLLIN, POLLRDHUP};

use crate::{
  cancel::{CTX_BYTE_CNT, OpFuture, UringOp, res_ok},
  net::{RecvOp, SendOp, SharedFd, ShutdownOp, UringSock, shutdown_how},
  uring::{
    DriverInner, UringDriver,
    abi::{Sqe, op_code::OP_POLL_ADD},
  },
};

/// Poll mask used to wait for readability or a peer half-close.
const READABLE_MASK: u32 = (POLLIN | POLLRDHUP) as u32;

impl UringDriver {
  /// Starts listening on `sock` with `backlog` pending connections.
  pub(crate) fn listen_sock(&self, sock: &UringSock, backlog: i32) -> IoResult<()> {
    let (fd, _) = self.sock_target(sock)?;
    // SAFETY: `fd` is a live socket descriptor this loop owns.
    let res = unsafe { libc::listen(fd, backlog) };
    if res < 0 { Err(last_os_err()) } else { Ok(()) }
  }

  /// Submits one receive of `buf` on `sock`.
  pub(crate) fn sock_recv<'a, B: IoBufMut>(
    &'a self,
    sock: &'a UringSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.sock_target_slot(sock);
    async move {
      let (fd_slot, raw_fd, fixed_idx) = match target {
        Ok(pair) => pair,
        Err(err) => return (Err(err), buf),
      };
      OpFuture::new(
        &self.inner,
        RecvOp {
          fd_slot,
          raw_fd,
          fixed_idx,
          buf,
        },
      )
      .await
    }
  }

  /// Submits one send of `buf` on `sock`.
  pub(crate) fn sock_send<'a, B: IoBuf>(
    &'a self,
    sock: &'a UringSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.sock_target_slot(sock);
    async move {
      let (fd_slot, raw_fd, fixed_idx) = match target {
        Ok(pair) => pair,
        Err(err) => return (Err(err), buf),
      };
      OpFuture::new(
        &self.inner,
        SendOp {
          fd_slot,
          raw_fd,
          fixed_idx,
          buf,
        },
      )
      .await
    }
  }

  /// Half-closes `sock` in the direction `how` names.
  pub(crate) fn sock_shutdown<'a>(
    &'a self,
    sock: &'a UringSock,
    how: Shutdown,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    let target = self.sock_target_rc(sock);
    let how = shutdown_how(how);
    async move {
      let (fd, fixed_idx) = target?;
      OpFuture::new(&self.inner, ShutdownOp { fd, fixed_idx, how }).await
    }
  }

  /// Waits until `sock` is readable or reached end of stream.
  #[cfg(feature = "uds")]
  pub(crate) fn sock_readable<'a>(
    &'a self,
    sock: &'a UringSock,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    let target = self.sock_target_slot(sock);
    async move {
      let (fd_slot, raw_fd, _) = target?;
      self.sock_readable_at(fd_slot, raw_fd).await
    }
  }

  /// Waits on an already resolved descriptor slot until it becomes readable.
  pub(crate) async fn sock_readable_at(&self, fd_slot: u32, raw_fd: RawFd) -> IoResult<()> {
    OpFuture::new(&self.inner, ReadableOp { fd_slot, raw_fd }).await
  }
}

/// Readable poll that also reports a peer half-close.
struct ReadableOp {
  /// Descriptor slot retained inside `submit_in`.
  fd_slot: u32,
  /// Raw descriptor cached for `Sqe`.
  raw_fd: RawFd,
}

impl UringOp for ReadableOp {
  type Raw = SharedFd;
  type Output = IoResult<()>;

  #[inline]
  fn kind(&self) -> u8 {
    OP_POLL_ADD
  }

  fn submit_in(
    self,
    driver: &Rc<RefCell<DriverInner>>,
    inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let fd = SharedFd::retain(driver, inner, self.fd_slot, self.raw_fd);
    (
      Sqe::prep_poll_add(self.raw_fd, READABLE_MASK, key.encode()),
      fd,
    )
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    // The completion proves the kernel finished with the descriptor.
    drop(raw);
    res_ok(res)
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    Err(err)
  }
}
