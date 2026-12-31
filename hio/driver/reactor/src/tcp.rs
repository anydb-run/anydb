//! Stream primitives on top of the shared readiness handle.
//!
//! Every operation waits on the cached readiness of its side before it calls
//! the kernel, so a retry after `EAGAIN` parks without a doomed system call;
//! only a `WouldBlock` clears the matching bits and parks until the next
//! report.
//!
//! The managed receive path sizes its block from a per-socket adaptive
//! `SizeClass` cache instead of probing the socket with `FIONREAD`, so an idle
//! connection owns no read buffer and a busy one pays no extra `ioctl`.

use std::{future::Future, net::SocketAddr, os::fd::RawFd};

use hio_buf::{ManagedBuf, ManagedBufPool, SizeClass};
use hio_posix::{
  err::{iov_limit_err, last_os_err, retry_eintr, retry_eintr_size, would_block},
  net::{SockAddrBuf, accept_fd, connect_in_progress, set_sock_opt_int, sock_name},
  net_ext::MAX_IOV_CNT,
};
use hio_trait::{
  BufResult, IoBuf, IoBufMut, IoResult, IoSliceRaw, IoVecBuf, IoVecBufMut, SetLen, Shutdown,
  SockType, VecMutRawGuard, VecRawGuard,
};
use libc::{
  IPPROTO_TCP, TCP_NODELAY, bind, c_int, connect, getpeername, getsockname, iovec, readv, recv,
};

use crate::{
  host::ReactorHost,
  iov::{IovMut, IovRaw},
  net::{
    Sock, UnboundSock, finish_pending_connect, sock_target, stream_accept_fd, stream_listen,
    stream_recv, stream_send, stream_shutdown, wait_read,
  },
  op::{Attempt, Side, ready_op},
  ready::READ_KERNEL_MASK,
};

/// Loop hook that moves one scatter/gather stream write.
///
/// The readiness loop carries the same retry policy on both platforms, but the
/// system call differs: Linux folds `MSG_NOSIGNAL` into a `sendmsg`, while
/// Darwin keeps its signal policy on the descriptor and calls `writev`.
pub trait StreamVecHost: ReactorHost {
  /// Submits `iov` on the connected stream `fd`.
  fn send_vec(fd: RawFd, iov: &[IoSliceRaw]) -> isize;
}

/// Binds `sock` to `addr`.
pub fn tcp_bind<H: ReactorHost>(driver: &H, sock: &Sock<H>, addr: SocketAddr) -> IoResult<()> {
  let fd = sock_target(driver, sock)?;
  let sa = SockAddrBuf::from_addr_for(addr, sock.is_dual_stack_v6());
  // SAFETY: `sa` owns the address bytes and reports their exact length, and
  // `fd` is a live socket descriptor this loop owns.
  let res = unsafe { bind(fd, sa.as_ptr(), sa.addr_len()) };
  if res < 0 { Err(last_os_err()) } else { Ok(()) }
}

/// Starts listening on a bound `sock`.
pub fn tcp_listen<H: ReactorHost>(driver: &H, sock: &Sock<H>, backlog: i32) -> IoResult<()> {
  stream_listen(driver, sock, backlog)
}

/// Local address of `sock`.
pub fn tcp_local_addr<H: ReactorHost>(driver: &H, sock: &Sock<H>) -> IoResult<SocketAddr> {
  let fd = sock_target(driver, sock)?;
  sock_name(fd, getsockname)
}

/// Peer address of a connected `sock`.
pub fn tcp_peer_addr<H: ReactorHost>(driver: &H, sock: &Sock<H>) -> IoResult<SocketAddr> {
  let fd = sock_target(driver, sock)?;
  sock_name(fd, getpeername)
}

/// Selects whether Nagle's algorithm is disabled on `sock`.
pub fn tcp_set_nodelay<H: ReactorHost>(driver: &H, sock: &Sock<H>, nodelay: bool) -> IoResult<()> {
  let fd = sock_target(driver, sock)?;
  set_sock_opt_int(fd, IPPROTO_TCP, TCP_NODELAY, c_int::from(nodelay))
}

/// Waits until `sock` is readable or reached end of stream.
pub fn tcp_readable<'a, H: ReactorHost>(
  driver: &'a H,
  sock: &'a Sock<H>,
) -> impl Future<Output = IoResult<()>> + use<'a, H> {
  let target = sock_target(driver, sock);
  async move {
    target?;
    wait_read(sock, READ_KERNEL_MASK).await?;
    Ok(())
  }
}

/// Waits for one incoming connection on `listener`.
pub fn tcp_accept_unbound<'a, H: ReactorHost>(
  driver: &'a H,
  listener: &'a Sock<H>,
) -> impl Future<Output = IoResult<(UnboundSock, SocketAddr)>> + use<'a, H> {
  let domain = listener.domain();
  let dual_stack_v6 = listener.is_dual_stack_v6();
  async move {
    let (client_fd, addr) = stream_accept_fd(driver, listener, |fd| {
      let mut addr = SockAddrBuf::uninit();
      // SAFETY: `fd` is a live listening descriptor, `addr` owns one
      // `sockaddr_storage`, and `len_mut` names its capacity that the kernel
      // updates to the length it wrote.
      let res = unsafe { accept_fd(fd, addr.as_mut_ptr(), addr.len_mut()) };
      (res, addr)
    })
    .await?;
    let peer = addr.to_addr()?;
    let unbound = UnboundSock::from_raw_with(client_fd, domain, SockType::Stream, dual_stack_v6);
    Ok((unbound, peer))
  }
}

/// Connects a previously bound or freshly opened `sock` to `addr`.
pub fn tcp_connect<'a, H: ReactorHost>(
  driver: &'a H,
  sock: &'a Sock<H>,
  addr: SocketAddr,
) -> impl Future<Output = IoResult<()>> + use<'a, H> {
  let target = sock_target(driver, sock);
  let ep = SockAddrBuf::from_addr_for(addr, sock.is_dual_stack_v6());
  async move {
    let fd = target?;
    match retry_eintr(|| {
      // SAFETY: `ep` owns the remote address and reports its exact length,
      // and `fd` is a live socket descriptor this loop owns.
      unsafe { connect(fd, ep.as_ptr(), ep.addr_len()) }
    }) {
      Ok(_) => Ok(()),
      Err(err) if connect_in_progress(&err) => finish_pending_connect(sock, fd).await,
      Err(err) => Err(err),
    }
  }
}

/// Connects `sock` and then sends `buf` through the ordinary write path.
pub async fn tcp_connect_with<'a, H: ReactorHost, B: IoBuf>(
  driver: &'a H,
  sock: &'a Sock<H>,
  addr: SocketAddr,
  buf: B,
) -> BufResult<usize, B> {
  match tcp_connect(driver, sock, addr).await {
    Ok(()) => tcp_send(driver, sock, buf).await,
    Err(err) => (Err(err), buf),
  }
}

/// Receives into `buf`, returning how many bytes arrived.
pub fn tcp_recv<'a, H: ReactorHost, B: IoBufMut>(
  driver: &'a H,
  sock: &'a Sock<H>,
  buf: B,
) -> impl Future<Output = BufResult<usize, B>> + use<'a, H, B> {
  stream_recv(driver, sock, buf)
}

/// Receives into a buffer rented from `pool`.
pub async fn tcp_recv_managed<H: ReactorHost>(
  driver: &H,
  sock: &Sock<H>,
  pool: &ManagedBufPool,
) -> IoResult<ManagedBuf> {
  let fd = sock_target(driver, sock)?;
  let ready = sock.ready();
  loop {
    // The optimistic adoption bit is deliberately ignored here: the block is
    // sized from a kernel report or from the per-socket size class, so this
    // path never probes a socket the kernel has not announced.
    //
    // A cached kernel report lets the read run before any park, because a
    // previous read that filled its block may have left bytes queued. A
    // rejected interest change still owes the readable side an error, and a
    // closed handle owes `EBADF`, so both keep the wait in front of the read.
    if !ready.has(READ_KERNEL_MASK) || ready.rd_interest_err() || ready.closed.get() {
      wait_read(sock, READ_KERNEL_MASK).await?;
    }
    // A backend that delivers a byte count with its event (kqueue) still picks
    // the smallest block that covers it; epoll delivers none, so the adaptive
    // class of this socket decides.
    // Peek without clearing here so `H::note_stream_read` can still inspect the
    // announced `ev.data` byte count once the read completes.
    let hint = ready.peek_rd_hint();
    let class = if hint == 0 {
      ready.rd_size_class()
    } else {
      SizeClass::for_hint(hint as usize)
    };
    let mut buf = pool.alloc_class(class);
    let cap = buf.buf_cap();
    // SAFETY: the kernel writes at most `cap` bytes into the storage
    // `buf_mut_ptr` names, which `buf` owns for the whole call.
    match retry_eintr_size(|| unsafe { recv(fd, buf.buf_mut_ptr().cast(), cap, 0) }) {
      Ok(read) => {
        // SAFETY: the kernel initialized exactly `read` bytes of the block it
        // was offered, and `read` cannot exceed its capacity.
        unsafe { buf.set_len(read) };
        // A full block upgrades the class for the next receive; a short read
        // leaves the tier alone and only feeds the downgrade counter.
        ready.note_recv_class(read, cap);
        H::note_stream_read(ready, read, cap);
        return Ok(buf);
      }
      Err(err) if would_block(&err) => {
        // The report no longer holds a byte, so the block returns to the pool
        // and the loop parks again without exposing an empty buffer. `EAGAIN`
        // holds the size class: the socket said nothing about the next read.
        // It also proves that no error or end of stream is pending, so the
        // retry must drop `RD_ERR | RD_EOF` as well; a backend whose
        // `CLEAR_READ_KERNEL` keeps `RD_EOF` would otherwise satisfy the next
        // probe and spin instead of parking.
        drop(buf);
        ready.note_eagain(H::CLEAR_READ_KERNEL);
        let _ = ready.take_rd_hint();
      }
      Err(err) => {
        let _ = ready.take_rd_hint();
        return Err(err);
      }
    }
  }
}

/// Receives a scatter/gather vector of buffers.
pub fn tcp_recv_vec<'a, H: ReactorHost, B: IoVecBufMut>(
  driver: &'a H,
  sock: &'a Sock<H>,
  buf: B,
) -> impl Future<Output = BufResult<usize, B>> + use<'a, H, B> {
  let target = sock_target(driver, sock);
  async move {
    let fd = match target {
      Ok(fd) => fd,
      Err(err) => return (Err(err), buf),
    };
    let seg_cnt = buf.vec_len();
    if seg_cnt == 0 {
      return (Ok(0), buf);
    }
    if seg_cnt > MAX_IOV_CNT {
      return (Err(iov_limit_err()), buf);
    }
    let cap = buf.total_cap();
    let mut iov = IovMut::new();
    let dst = iov.dst(seg_cnt);
    let (raw, written) = buf.into_raw_mut_vec(dst);
    // SAFETY: `raw` is the token of the matching `into_raw_mut_vec` call and is un-restored.
    let guard = unsafe { VecMutRawGuard::<B>::new(raw) };
    // The callers reject a vector above `MAX_IOV_CNT`, so the decomposition
    // never writes past the table and the count fits `c_int` exactly.
    let iov_cnt = written as c_int;
    let iov = iov.ptr();
    // The optimistic adoption bit lets the first read skip a wait; an
    // interrupted call consumed nothing, so the cached bit stays set.
    let res = ready_op(sock, Side::Read, || {
      // SAFETY: `iov` names `written` entries built by the decomposition,
      // each pointing at writable storage kept alive by the guard, and `fd`
      // is a live socket.
      let rc = unsafe { readv(fd, iov.cast::<iovec>(), iov_cnt) };
      Attempt::raw(rc)
    })
    .await;
    match res {
      Ok(n) => {
        // SAFETY: `guard` owns the only token produced by the decomposition above.
        let mut buf = unsafe { guard.into_vec() };
        // SAFETY: the kernel initialized `n` bytes across the offered entries,
        // which cannot exceed the vector capacity it was given.
        unsafe { buf.set_vec_len(n) };
        H::note_stream_read(sock.ready(), n, cap);
        (Ok(n), buf)
      }
      // SAFETY: `guard` owns the only token produced by the decomposition above.
      Err(err) => (Err(err), unsafe { guard.into_vec() }),
    }
  }
}

/// Sends `buf`.
pub fn tcp_send<'a, H: ReactorHost, B: IoBuf>(
  driver: &'a H,
  sock: &'a Sock<H>,
  buf: B,
) -> impl Future<Output = BufResult<usize, B>> + use<'a, H, B> {
  stream_send(driver, sock, buf, false)
}

/// Sends `buf` as a plain readiness-driven write.
///
/// Doc note: this backs the `TcpDriver::tcp_send_zc` contract of a readiness
/// backend. Such an engine has no completion-based zero-copy send, so the
/// regular path carries the payload; the trait keeps its `zc` name only for
/// API compatibility with completion backends that do.
pub fn tcp_send_plain<'a, H: ReactorHost, B: IoBuf>(
  driver: &'a H,
  sock: &'a Sock<H>,
  buf: B,
) -> impl Future<Output = BufResult<usize, B>> + use<'a, H, B> {
  tcp_send(driver, sock, buf)
}

/// Sends a scatter/gather vector of buffers.
pub fn tcp_send_vec<'a, H: ReactorHost + StreamVecHost, B: IoVecBuf>(
  driver: &'a H,
  sock: &'a Sock<H>,
  buf: B,
) -> impl Future<Output = BufResult<usize, B>> + use<'a, H, B> {
  let target = sock_target(driver, sock);
  async move {
    let fd = match target {
      Ok(fd) => fd,
      Err(err) => return (Err(err), buf),
    };
    let seg_cnt = buf.vec_len();
    if seg_cnt == 0 {
      return (Ok(0), buf);
    }
    if seg_cnt > MAX_IOV_CNT {
      return (Err(iov_limit_err()), buf);
    }
    let mut iov = IovRaw::new();
    let dst = iov.dst(seg_cnt);
    let (raw, written) = buf.into_raw_vec(dst);
    // SAFETY: `raw` is the token of the matching `into_raw_vec` call and is un-restored.
    let guard = unsafe { VecRawGuard::<B>::new(raw) };
    let iov = iov.view(written);
    // A fresh socket assumes write readiness, so the first send reaches the
    // kernel directly; only a `WouldBlock` clears the bit and parks.
    let res = ready_op(sock, Side::Write, || Attempt::raw(H::send_vec(fd, iov))).await;
    // SAFETY: `guard` owns the only token produced by the decomposition above.
    (res, unsafe { guard.into_vec() })
  }
}

/// Shuts down one direction of `sock`.
pub fn tcp_shutdown<'a, H: ReactorHost>(
  driver: &'a H,
  sock: &'a Sock<H>,
  how: Shutdown,
) -> impl Future<Output = IoResult<()>> + use<'a, H> {
  stream_shutdown(driver, sock, how)
}

/// Implements [`hio_trait::TcpDriver`] for one readiness-backend driver.
///
/// Both readiness backends name only their public socket and unbound wrappers
/// differently, and only the connect-with-payload path is a genuine platform
/// choice: Linux folds `MSG_NOSIGNAL` into a later `sendmsg`, while Darwin can
/// ride the first bytes on the SYN through `connectx`. `$connect_with` names
/// the backend entry point for that path and keeps the same shape as
/// [`tcp_connect_with`], receiving the shared handle rather than the public
/// wrapper; every other call is forwarded to the shared engine.
///
/// `$sock` must be a tuple newtype carrying one shared reactor handle in field
/// `0`, and `$unbound` must be the matching newtype used as its constructor.
#[macro_export]
macro_rules! tcp_driver_impl {
  ($driver:ty, $sock:path, $unbound:path, $connect_with:path) => {
    impl ::hio_trait::TcpDriver for $driver {
      fn tcp_bind(&self, sock: &$sock, addr: ::std::net::SocketAddr) -> ::hio_trait::IoResult<()> {
        $crate::tcp::tcp_bind(self, &sock.0, addr)
      }

      fn tcp_listen(&self, sock: &$sock, backlog: i32) -> ::hio_trait::IoResult<()> {
        $crate::tcp::tcp_listen(self, &sock.0, backlog)
      }

      fn tcp_local_addr(&self, sock: &$sock) -> ::hio_trait::IoResult<::std::net::SocketAddr> {
        $crate::tcp::tcp_local_addr(self, &sock.0)
      }

      fn tcp_peer_addr(&self, sock: &$sock) -> ::hio_trait::IoResult<::std::net::SocketAddr> {
        $crate::tcp::tcp_peer_addr(self, &sock.0)
      }

      fn tcp_set_nodelay(&self, sock: &$sock, nodelay: bool) -> ::hio_trait::IoResult<()> {
        $crate::tcp::tcp_set_nodelay(self, &sock.0, nodelay)
      }

      fn tcp_accept_unbound<'a>(
        &'a self,
        listener: &'a $sock,
      ) -> impl ::core::future::Future<
        Output = ::hio_trait::IoResult<(Self::UnboundSock, ::std::net::SocketAddr)>,
      > + use<'a> {
        async move {
          let (unbound, peer) = $crate::tcp::tcp_accept_unbound(self, &listener.0).await?;
          Ok(($unbound(unbound), peer))
        }
      }

      fn tcp_connect<'a>(
        &'a self,
        sock: &'a $sock,
        addr: ::std::net::SocketAddr,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a> {
        $crate::tcp::tcp_connect(self, &sock.0, addr)
      }

      fn tcp_connect_with<'a, B: ::hio_trait::IoBuf>(
        &'a self,
        sock: &'a $sock,
        addr: ::std::net::SocketAddr,
        buf: B,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        $connect_with(self, &sock.0, addr, buf)
      }

      fn tcp_recv<'a, B: ::hio_trait::IoBufMut>(
        &'a self,
        sock: &'a $sock,
        buf: B,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        $crate::tcp::tcp_recv(self, &sock.0, buf)
      }

      async fn tcp_recv_managed<'a>(
        &'a self,
        sock: &'a $sock,
        pool: &'a Self::BufPool,
      ) -> ::hio_trait::IoResult<Self::ManagedBuf> {
        $crate::tcp::tcp_recv_managed(self, &sock.0, pool).await
      }

      fn tcp_recv_vec<'a, B: ::hio_trait::IoVecBufMut>(
        &'a self,
        sock: &'a $sock,
        buf: B,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        $crate::tcp::tcp_recv_vec(self, &sock.0, buf)
      }

      fn tcp_send<'a, B: ::hio_trait::IoBuf>(
        &'a self,
        sock: &'a $sock,
        buf: B,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        $crate::tcp::tcp_send(self, &sock.0, buf)
      }

      fn tcp_send_zc<'a, B: ::hio_trait::IoBuf>(
        &'a self,
        sock: &'a $sock,
        buf: B,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        // No completion engine here: the trait contract degrades to a plain send.
        $crate::tcp::tcp_send_plain(self, &sock.0, buf)
      }

      fn tcp_send_vec<'a, B: ::hio_trait::IoVecBuf>(
        &'a self,
        sock: &'a $sock,
        buf: B,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        $crate::tcp::tcp_send_vec(self, &sock.0, buf)
      }

      fn tcp_shutdown<'a>(
        &'a self,
        sock: &'a $sock,
        how: ::hio_trait::Shutdown,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a> {
        $crate::tcp::tcp_shutdown(self, &sock.0, how)
      }

      fn tcp_readable<'a>(
        &'a self,
        sock: &'a $sock,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a> {
        $crate::tcp::tcp_readable(self, &sock.0)
      }
    }
  };
}
