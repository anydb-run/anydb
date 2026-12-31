#![cfg(all(target_os = "linux", feature = "tcp"))]

//! Linux `io_uring` TCP primitives.
//!
//! Every stream operation is one completion-based entry: accept, connect, send,
//! receive, vectored read and write, and shutdown. A connection accepted here
//! comes back as an [`UringUnboundSock`], so the receiving core decides where to adopt
//! it instead of inheriting the listener's fixed table.
//!
//! The vectored paths keep up to two `iovec` entries inside the 32-byte context
//! of the in-flight slot, which is the shape a length-prefixed protocol writes
//! on every message. A wider vector stages a pooled scratch table of up to
//! `IOV_BUF_LEN` entries and spills beyond it to one heap table that travels
//! with the owner token, so cancellation never leaks it.

use std::{
  cell::{Cell, RefCell},
  future::Future,
  io,
  mem::MaybeUninit,
  net::SocketAddr,
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  ptr::copy_nonoverlapping,
  rc::Rc,
};

use hio_posix::{
  err::last_os_err,
  net::{SockAddrBuf, set_sock_opt_int, sock_name},
};
use hio_slab::SlotKey;
use hio_trait::{
  BufResult, Domain, IoBuf, IoBufMut, IoError, IoResult, IoVecBuf, IoVecBufMut, Shutdown, SockType,
  TcpDriver,
};
use libc::{EBUSY, IPPROTO_TCP, SOCK_CLOEXEC, SOCK_NONBLOCK, TCP_FASTOPEN_CONNECT, getpeername};

use crate::{
  accept::{MultiAcceptOutcome, MultiAcceptWait},
  cancel::{BoxRawGuard, CTX_BYTE_CNT, OpFuture, UringOp, res_ok},
  net::{SendOp, SharedFd, UringSock, UringUnboundSock},
  recvm::MultiRecvReadyWait,
  tcp_zc,
  uring::{
    DriverInner, UringDriver,
    abi::{
      IORING_FEAT_SUBMIT_STABLE, Sqe,
      op_code::{OP_ACCEPT, OP_CONNECT},
    },
  },
  vecio::{SockFd, SocketReadVecOp, SocketWriteVecOp},
};

thread_local! {
  /// Whether this core's kernel accepts `TCP_FASTOPEN_CONNECT`; a kernel that
  /// rejects it once is not asked again.
  static TFO_CONNECT_OK: Cell<bool> = const { Cell::new(true) };
}

/// Requested `TCP_FASTOPEN_CONNECT` handshake piggyback on `fd`.
///
/// Every failure is swallowed: a kernel that does not support the option simply
/// completes the handshake on its own, and the first payload is sent right after
/// the connect completion.
fn try_set_tfo_connect(fd: RawFd) {
  if !TFO_CONNECT_OK.with(Cell::get) {
    return;
  }
  if let Err(err) = set_sock_opt_int(fd, IPPROTO_TCP, TCP_FASTOPEN_CONNECT, 1)
    && matches!(
      err.raw_os_error(),
      Some(libc::ENOPROTOOPT) | Some(libc::EOPNOTSUPP)
    )
  {
    // The option or the whole offload is missing; stop asking on this core.
    TFO_CONNECT_OK.with(|ok| ok.set(false));
  }
}

/// Address buffer travelling with an in-flight accept.
struct AcceptBuf(SockAddrBuf);

impl AcceptBuf {
  /// Fresh buffer the kernel fills with the peer address.
  #[inline]
  fn new() -> Self {
    Self(SockAddrBuf::uninit())
  }
}

/// Accept of one incoming connection.
struct AcceptOp {
  /// Listening descriptor, shared with the handle.
  fd: SharedFd,
  /// Fixed-table index of the listener, when it owns one.
  fixed_idx: Option<u32>,
  /// Address family of the listening socket.
  domain: Domain,
  /// Whether the listening socket is dual-stack IPv6.
  dual_stack_v6: bool,
}

impl UringOp for AcceptOp {
  type Raw = (BoxRawGuard<AcceptBuf>, SharedFd, Domain, bool);
  type Output = IoResult<(UringUnboundSock, SocketAddr)>;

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
    let buf = BoxRawGuard::new(AcceptBuf::new());
    let base = buf.as_mut_ptr();
    // SAFETY: `base` addresses the live `AcceptBuf` owned by `buf`, whose
    // allocation never moves while the guard is alive.
    let (addr, addr_len) = unsafe { ((*base).0.as_mut_ptr(), (*base).0.len_mut()) };
    let sqe = Sqe::prep_accept(
      self.fd.as_raw_fd(),
      addr,
      addr_len,
      SOCK_NONBLOCK | SOCK_CLOEXEC,
      key.encode(),
    )
    .with_maybe_fixed(self.fixed_idx);
    (sqe, (buf, self.fd, self.domain, self.dual_stack_v6))
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    let (guard, listener, domain, dual_stack_v6) = raw;
    // The completion proves the kernel finished with the listener descriptor.
    drop(listener);
    if res < 0 {
      return Err(IoError::from(io::Error::from_raw_os_error(-res)));
    }
    // SAFETY: the completion proves the kernel no longer reads the address
    // buffer, so its only owner may be rebuilt and moved out.
    let AcceptBuf(addr) = unsafe { guard.into_inner() };
    // SAFETY: the completion reports a descriptor this accept just opened, and
    // the token is its only owner.
    let fd = unsafe { OwnedFd::from_raw_fd(res) };
    // The descriptor closes through `fd` when the address cannot be decoded.
    let peer = addr.to_addr()?;
    Ok((
      UringUnboundSock::from_fd(fd, domain, SockType::Stream, dual_stack_v6),
      peer,
    ))
  }

  fn fail(self, err: IoError) -> Self::Output {
    Err(err)
  }

  fn drop_completed(raw: Self::Raw, res: i32, _cqe_flag: u32) {
    // The address buffer owns nothing the kernel still reads once the
    // completion landed, so it is released before the descriptor.
    drop(raw);
    if res >= 0 {
      // SAFETY: the landed completion opened this descriptor and no other owner
      // exists, because the future never harvested the result.
      unsafe { drop(OwnedFd::from_raw_fd(res)) };
    }
  }
}

const _: () = assert!(
  size_of::<libc::sockaddr_in>() <= CTX_BYTE_CNT
    && align_of::<libc::sockaddr_in>() <= align_of::<u64>()
    && size_of::<libc::sockaddr_in6>() <= CTX_BYTE_CNT
    && align_of::<libc::sockaddr_in6>() <= align_of::<u64>()
);

/// Raw address storage kept across an in-flight `connect` SQE.
enum ConnectRaw {
  /// Standard IPv4/IPv6 address copied into the slot's 32-byte inline context.
  Inline {
    /// Retained socket descriptor kept open until CQE completion.
    _fd: SharedFd,
  },
  /// Larger address family kept boxed until completion.
  Heap {
    /// Boxed socket address buffer kept pinned until CQE completion.
    _addr: BoxRawGuard<SockAddrBuf>,
    /// Retained socket descriptor kept open until CQE completion.
    _fd: SharedFd,
  },
}

/// Connect of one socket to a remote address.
struct ConnectOp {
  /// Descriptor slot retained inside `submit_in`.
  fd_slot: u32,
  /// Raw descriptor cached for `Sqe`.
  raw_fd: RawFd,
  /// Fixed-table index of the socket, when it owns one.
  fixed_idx: Option<u32>,
  /// Remote address kept alive until the completion.
  addr: SockAddrBuf,
}

impl UringOp for ConnectOp {
  type Raw = ConnectRaw;
  type Output = IoResult<()>;

  /// Inline `sockaddr` bytes live in `slot_ctx_ptr` until submission/cancel completes.
  #[inline]
  fn uses_slot_ctx(raw: &Self::Raw) -> bool {
    matches!(raw, ConnectRaw::Inline { .. })
  }

  #[inline]
  fn kind(&self) -> u8 {
    OP_CONNECT
  }

  fn submit_in(
    self,
    driver: &Rc<RefCell<DriverInner>>,
    inner: &mut DriverInner,
    key: SlotKey,
    slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let fd = SharedFd::retain(driver, inner, self.fd_slot, self.raw_fd);
    let len = self.addr.addr_len() as usize;
    if len <= CTX_BYTE_CNT {
      let dst = slot_ctx_ptr.cast::<u8>();
      // SAFETY: `slot_ctx_ptr` points at the slot's pinned `CTX_BYTE_CNT`-byte inline context
      // (retained by `abandon_keep_ctx` on cancellation), and `self.addr` holds `len` readable bytes.
      unsafe { copy_nonoverlapping(self.addr.as_ptr().cast::<u8>(), dst, len) };
      let sqe = Sqe::prep_connect(
        self.raw_fd,
        dst.cast::<libc::sockaddr>(),
        len as libc::socklen_t,
        key.encode(),
      )
      .with_maybe_fixed(self.fixed_idx);
      return (sqe, ConnectRaw::Inline { _fd: fd });
    }
    let addr = BoxRawGuard::new(self.addr);
    let base = addr.as_ptr();
    // SAFETY: `base` addresses the live `SockAddrBuf` owned by `addr`, whose
    // allocation never moves while the guard is alive.
    let (sa, len) = unsafe { ((*base).as_ptr(), (*base).addr_len()) };
    let sqe =
      Sqe::prep_connect(self.raw_fd, sa, len, key.encode()).with_maybe_fixed(self.fixed_idx);
    (
      sqe,
      ConnectRaw::Heap {
        _addr: addr,
        _fd: fd,
      },
    )
  }

  unsafe fn complete(_raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    res_ok(res)
  }

  fn fail(self, err: IoError) -> Self::Output {
    Err(err)
  }
}

/// Sends one scatter/gather vector.
type SendVecOp<B> = SocketWriteVecOp<B>;

/// Receives into one scatter/gather vector.
type RecvVecOp<B> = SocketReadVecOp<B>;

impl TcpDriver for UringDriver {
  fn tcp_bind(&self, sock: &UringSock, addr: SocketAddr) -> IoResult<()> {
    let (fd, _) = self.sock_target(sock)?;
    let sa = SockAddrBuf::from_addr_for(addr, sock.is_dual_stack_v6());
    // SAFETY: `sa` owns the address bytes and reports their exact length, and
    // `fd` is a live socket descriptor this loop owns.
    let res = unsafe { libc::bind(fd, sa.as_ptr(), sa.addr_len()) };
    if res < 0 { Err(last_os_err()) } else { Ok(()) }
  }

  fn tcp_listen(&self, sock: &UringSock, backlog: i32) -> IoResult<()> {
    self.listen_sock(sock, backlog)
  }

  fn tcp_local_addr(&self, sock: &UringSock) -> IoResult<SocketAddr> {
    let (fd, _) = self.sock_target(sock)?;
    sock_name(fd, libc::getsockname)
  }

  fn tcp_peer_addr(&self, sock: &UringSock) -> IoResult<SocketAddr> {
    let (fd, _) = self.sock_target(sock)?;
    sock_name(fd, libc::getpeername)
  }

  fn tcp_set_nodelay(&self, sock: &UringSock, nodelay: bool) -> IoResult<()> {
    let (fd, _) = self.sock_target(sock)?;
    set_sock_opt_int(fd, IPPROTO_TCP, libc::TCP_NODELAY, i32::from(nodelay))
  }

  fn tcp_accept_unbound<'a>(
    &'a self,
    listener: &'a UringSock,
  ) -> impl Future<Output = IoResult<(UringUnboundSock, SocketAddr)>> + use<'a> {
    let target = self.sock_target_rc(listener);
    let domain = listener.domain();
    let dual_stack_v6 = listener.is_dual_stack_v6();
    async move {
      let (fd, fixed_idx) = target?;
      let wait = MultiAcceptWait::new(
        &self.inner,
        fd.clone(),
        fixed_idx,
        (),
        listener.multi_slot(),
      )
      .await;
      match wait {
        MultiAcceptOutcome::Conn(conn) => {
          // The multishot entry supplies no peer buffer, so the accepted
          // descriptor reports its peer directly.
          let peer = sock_name(conn.as_raw_fd(), getpeername)?;
          let unbound = UringUnboundSock::from_fd(conn, domain, SockType::Stream, dual_stack_v6);
          Ok((unbound, peer))
        }
        // A kernel without multishot accept keeps the single-shot path.
        MultiAcceptOutcome::Unsupported => {
          OpFuture::new(
            &self.inner,
            AcceptOp {
              fd,
              fixed_idx,
              domain,
              dual_stack_v6,
            },
          )
          .await
        }
        MultiAcceptOutcome::Closed => Err(IoError::closed()),
      }
    }
  }

  fn tcp_connect<'a>(
    &'a self,
    sock: &'a UringSock,
    addr: SocketAddr,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    let target = self.sock_target_slot(sock);
    let dual_stack_v6 = sock.is_dual_stack_v6();
    async move {
      let (fd_slot, raw_fd, fixed_idx) = target?;
      OpFuture::new(
        &self.inner,
        ConnectOp {
          fd_slot,
          raw_fd,
          fixed_idx,
          addr: SockAddrBuf::from_addr_for(addr, dual_stack_v6),
        },
      )
      .await
    }
  }

  fn tcp_connect_with<'a, B: IoBuf>(
    &'a self,
    sock: &'a UringSock,
    addr: SocketAddr,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.sock_target_slot(sock);
    let dual_stack_v6 = sock.is_dual_stack_v6();
    async move {
      let (fd_slot, raw_fd, fixed_idx) = match target {
        Ok(target) => target,
        Err(err) => return (Err(err), buf),
      };
      let connect = ConnectOp {
        fd_slot,
        raw_fd,
        fixed_idx,
        addr: SockAddrBuf::from_addr_for(addr, dual_stack_v6),
      };
      if buf.buf_len() == 0 {
        return match OpFuture::new(&self.inner, connect).await {
          Ok(()) => (Ok(0), buf),
          Err(err) => (Err(err), buf),
        };
      }
      // Best effort: a kernel without the option completes a plain handshake,
      // and the payload follows in the send below.
      try_set_tfo_connect(raw_fd);
      match OpFuture::new(&self.inner, connect).await {
        Ok(()) => {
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
        Err(err) => (Err(err), buf),
      }
    }
  }

  fn tcp_recv<'a, B: IoBufMut>(
    &'a self,
    sock: &'a UringSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let busy = self
      .sock_target_slot(sock)
      .ok()
      .is_some_and(|(fd_slot, ..)| self.inner.borrow().active_multi_recv_key(fd_slot).is_some());
    async move {
      if busy {
        return (Err(IoError::from(io::Error::from_raw_os_error(EBUSY))), buf);
      }
      self.sock_recv(sock, buf).await
    }
  }

  async fn tcp_recv_managed<'a>(
    &'a self,
    sock: &'a UringSock,
    pool: &'a Self::BufPool,
  ) -> IoResult<Self::ManagedBuf> {
    tcp_zc::tcp_recv_managed(self, sock, pool).await
  }

  fn tcp_recv_vec<'a, B: IoVecBufMut>(
    &'a self,
    sock: &'a UringSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.sock_target_slot(sock);
    let use_inline = self.has_feat(IORING_FEAT_SUBMIT_STABLE);
    async move {
      let (fd_slot, raw_fd, fixed_idx) = match target {
        Ok(pair) => pair,
        Err(err) => return (Err(err), buf),
      };
      if self.inner.borrow().active_multi_recv_key(fd_slot).is_some() {
        return (Err(IoError::from(io::Error::from_raw_os_error(EBUSY))), buf);
      }
      if buf.vec_len() == 0 {
        return (Ok(0), buf);
      }
      // The kernel caps one vectored request at its own table size, so a wider
      // vector travels as its first table and the whole vector returns: one
      // short read reports the accepted prefix instead of rejecting input the
      // caller can simply retry.
      OpFuture::new(
        &self.inner,
        RecvVecOp::new(
          SockFd {
            slot: fd_slot,
            raw_fd,
          },
          0,
          fixed_idx,
          buf,
          use_inline,
        ),
      )
      .await
    }
  }

  fn tcp_send<'a, B: IoBuf>(
    &'a self,
    sock: &'a UringSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.sock_send(sock, buf)
  }

  fn tcp_send_zc<'a, B: IoBuf>(
    &'a self,
    sock: &'a UringSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    tcp_zc::tcp_send_zc(self, sock, buf)
  }

  fn tcp_send_vec<'a, B: IoVecBuf>(
    &'a self,
    sock: &'a UringSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.sock_target_slot(sock);
    let use_inline = self.has_feat(IORING_FEAT_SUBMIT_STABLE);
    async move {
      let (fd_slot, raw_fd, fixed_idx) = match target {
        Ok(pair) => pair,
        Err(err) => return (Err(err), buf),
      };
      if buf.vec_len() == 0 {
        return (Ok(0), buf);
      }
      // The kernel caps one vectored request at its own table size, so a wider
      // vector travels as its first table and the whole vector returns: one
      // short write reports the accepted prefix instead of rejecting input the
      // caller can simply retry.
      OpFuture::new(
        &self.inner,
        SendVecOp::new(
          SockFd {
            slot: fd_slot,
            raw_fd,
          },
          0,
          fixed_idx,
          buf,
          use_inline,
        ),
      )
      .await
    }
  }

  fn tcp_shutdown<'a>(
    &'a self,
    sock: &'a UringSock,
    how: Shutdown,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.sock_shutdown(sock, how)
  }

  fn tcp_readable<'a>(
    &'a self,
    sock: &'a UringSock,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    let target = self.sock_target_slot(sock);
    async move {
      let (fd_slot, raw_fd, _) = target?;
      let multi_key = self.inner.borrow().active_multi_recv_key(fd_slot);
      if let Some(key) = multi_key {
        return MultiRecvReadyWait::new(&self.inner, key).await;
      }
      self.sock_readable_at(fd_slot, raw_fd).await
    }
  }
}
