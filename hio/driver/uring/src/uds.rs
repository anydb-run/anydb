#![cfg(all(target_os = "linux", feature = "uds"))]

//! Linux `io_uring` Unix-domain socket primitives.
//!
//! A path is encoded once into [`SockAddrUn`] and then reused by the bind,
//! connect and stale-socket paths, so callers never deal with `sockaddr_un`.
//! Accept, connect, send, receive and shutdown are completion-based entries;
//! an accepted connection comes back as an [`UringUnboundSock`], exactly like a
//! remote stream accept.
//!
//! The descriptor of an in-flight connect travels inside the owner token, so a
//! dropped or cancelled future keeps it open until the kernel finishes the
//! request instead of closing a number the kernel may still write to.

use std::{
  cell::RefCell,
  future::Future,
  io,
  mem::MaybeUninit,
  os::fd::{AsRawFd, FromRawFd, OwnedFd},
  ptr,
  rc::Rc,
};

use hio_posix::uds::{SockAddrUn, bind_fd, open_unix, reclaim_stale};
use hio_slab::SlotKey;
use hio_trait::{
  BufResult, Domain, IoBuf, IoBufMut, IoError, IoResult, PathView, Shutdown, SockType, UdsDriver,
};
use libc::{SOCK_CLOEXEC, SOCK_NONBLOCK, SOCK_STREAM};

use crate::{
  accept::{MultiAcceptOutcome, MultiAcceptWait},
  cancel::{BoxRawGuard, CTX_BYTE_CNT, OpFuture, UringOp},
  net::{SharedFd, UringSock, UringUnboundSock},
  uring::{
    DriverInner, UringDriver,
    abi::{
      Sqe,
      op_code::{OP_ACCEPT, OP_CONNECT},
    },
  },
};

/// Accept of one incoming Unix-domain connection.
struct UdsAcceptOp {
  /// Listening descriptor, shared with the handle.
  fd: SharedFd,
  /// Fixed-table index of the listener, when it owns one.
  fixed_idx: Option<u32>,
}

impl UringOp for UdsAcceptOp {
  type Raw = SharedFd;
  type Output = IoResult<UringUnboundSock>;

  #[inline]
  fn kind(&self) -> u8 {
    OP_ACCEPT
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    // A local accept needs no peer address, so both address arguments are null.
    let sqe = Sqe::prep_accept(
      self.fd.as_raw_fd(),
      ptr::null_mut(),
      ptr::null_mut(),
      SOCK_NONBLOCK | SOCK_CLOEXEC,
      key.encode(),
    )
    .with_maybe_fixed(self.fixed_idx);
    (sqe, self.fd)
  }

  unsafe fn complete(_raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    if res < 0 {
      return Err(IoError::from(io::Error::from_raw_os_error(-res)));
    }
    // SAFETY: the completion reports a descriptor this accept just opened, and
    // no other owner exists for it.
    let fd = unsafe { OwnedFd::from_raw_fd(res) };
    Ok(UringUnboundSock::from_fd(
      fd,
      Domain::V4,
      SockType::Stream,
      false,
    ))
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    Err(err)
  }

  fn drop_completed(_raw: Self::Raw, res: i32, _cqe_flag: u32) {
    if res >= 0 {
      // SAFETY: the landed completion opened this descriptor and no other owner
      // exists, because the future never harvested the result.
      unsafe { drop(OwnedFd::from_raw_fd(res)) };
    }
  }
}

/// Connect of one Unix-domain socket to a path.
struct UdsConnectOp {
  /// Connecting descriptor, kept alive until the kernel finishes.
  fd: OwnedFd,
  /// Encoded remote address kept alive until the completion.
  addr: SockAddrUn,
}

impl UringOp for UdsConnectOp {
  type Raw = (OwnedFd, BoxRawGuard<SockAddrUn>);
  type Output = IoResult<OwnedFd>;

  #[inline]
  fn kind(&self) -> u8 {
    OP_CONNECT
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let addr = BoxRawGuard::new(self.addr);
    let base = addr.as_ptr();
    // SAFETY: `base` addresses the live `SockAddrUn` owned by `addr`, whose
    // allocation never moves while the guard lives.
    let (sa, len) = unsafe { ((*base).as_ptr(), (*base).addr_len()) };
    let sqe = Sqe::prep_connect(self.fd.as_raw_fd(), sa, len, key.encode());
    (sqe, (self.fd, addr))
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    let (fd, _addr) = raw;
    if res < 0 {
      // The descriptor closes with `fd` while the error is returned.
      return Err(IoError::from(io::Error::from_raw_os_error(-res)));
    }
    Ok(fd)
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    // The descriptor closes with `self.fd`; the entry never reached the kernel.
    Err(err)
  }
}

impl UdsDriver for UringDriver {
  fn uds_bind(&self, path: PathView<'_>) -> IoResult<UringSock> {
    let sa = SockAddrUn::from_path(path.as_path())?;
    let fd = open_unix(SOCK_STREAM)?;
    match bind_fd(fd.as_raw_fd(), &sa) {
      Ok(()) => {}
      // Only a filesystem path can leave a stale entry; an abstract name either
      // exists in the namespace or not.
      Err(err) if err.raw_os_error() == Some(libc::EADDRINUSE) && !sa.is_abstract() => {
        if !reclaim_stale(path.as_path(), &sa) {
          // A live listener or a foreign file keeps its path and its error.
          return Err(err);
        }
        bind_fd(fd.as_raw_fd(), &sa)?;
      }
      Err(err) => return Err(err),
    }
    Ok(self.adopt_owned(fd, Domain::V4, SockType::Stream))
  }

  fn uds_listen(&self, sock: &UringSock, backlog: i32) -> IoResult<()> {
    self.listen_sock(sock, backlog)
  }

  fn uds_accept_unbound<'a>(
    &'a self,
    listener: &'a UringSock,
  ) -> impl Future<Output = IoResult<UringUnboundSock>> + use<'a> {
    let target = self.sock_target_rc(listener);
    async move {
      let (fd, fixed_idx) = target?;
      match MultiAcceptWait::new(
        &self.inner,
        fd.clone(),
        fixed_idx,
        (),
        listener.multi_slot(),
      )
      .await
      {
        MultiAcceptOutcome::Conn(conn) => Ok(UringUnboundSock::from_fd(
          conn,
          Domain::V4,
          SockType::Stream,
          false,
        )),
        // A kernel without multishot accept keeps the single-shot path.
        MultiAcceptOutcome::Unsupported => {
          OpFuture::new(&self.inner, UdsAcceptOp { fd, fixed_idx }).await
        }
        MultiAcceptOutcome::Closed => Err(IoError::closed()),
      }
    }
  }

  fn uds_connect<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<UringSock>> + use<'a, 'b> {
    // The path is encoded before the future is built, so `'b` never reaches the
    // returned value.
    let sa = SockAddrUn::from_path(path.as_path());
    async move {
      let sa = sa?;
      let fd = open_unix(SOCK_STREAM)?;
      let fd = OpFuture::new(&self.inner, UdsConnectOp { fd, addr: sa }).await?;
      Ok(self.adopt_owned(fd, Domain::V4, SockType::Stream))
    }
  }

  fn uds_recv<'a, B: IoBufMut>(
    &'a self,
    sock: &'a UringSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.sock_recv(sock, buf)
  }

  fn uds_send<'a, B: IoBuf>(
    &'a self,
    sock: &'a UringSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.sock_send(sock, buf)
  }

  fn uds_shutdown<'a>(
    &'a self,
    sock: &'a UringSock,
    how: Shutdown,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.sock_shutdown(sock, how)
  }

  fn uds_readable<'a>(
    &'a self,
    sock: &'a UringSock,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.sock_readable(sock)
  }
}
