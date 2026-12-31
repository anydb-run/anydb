//! Extended socket options, non-consuming peek and scatter-gather datagrams.
//!
//! The tuning calls delegate to the portable POSIX helpers, while the data
//! paths reuse the readiness handle: a first call reaches the kernel directly
//! and only a `WouldBlock` clears the cached bits and parks the task.

use std::{
  future::Future,
  io,
  mem::{align_of, offset_of, size_of, zeroed},
  net::{Ipv4Addr, SocketAddr},
  ptr::null_mut,
  time::Duration,
};

use hio_posix::{
  err::iov_limit_err,
  net::SockAddrBuf,
  net_ext::{
    MAX_IOV_CNT, same_sock_addr, set_broadcast, set_ip_ttl, set_keepalive, set_linger,
    set_tcp_user_timeout, sock_broadcast, sock_fionread, sock_ip_ttl, sock_join_multicast_v4,
    sock_keepalive, sock_leave_multicast_v4, sock_linger,
  },
};
use hio_trait::{
  BufResult, IoBufMut, IoError, IoResult, IoSliceMutRaw, IoSliceRaw, IoVecBuf, IoVecBufMut,
  SockKeepAlive, VecMutRawGuard, VecRawGuard, udp_empty_cap_err,
};
use libc::{EISCONN, MSG_DONTWAIT, MSG_PEEK, c_void, iovec, msghdr, recv, recvmsg, sendmsg};

use crate::{
  host::ReactorHost,
  iov::{IovMut, IovRaw},
  net::{Sock, sock_target},
  op::{Attempt, Side, ready_op},
};

const _: () = assert!(size_of::<IoSliceRaw>() == size_of::<iovec>());
const _: () = assert!(align_of::<IoSliceRaw>() == align_of::<iovec>());
const _: () = assert!(offset_of!(IoSliceRaw, ptr) == offset_of!(iovec, iov_base));
const _: () = assert!(offset_of!(IoSliceRaw, len) == offset_of!(iovec, iov_len));
const _: () = assert!(size_of::<IoSliceMutRaw>() == size_of::<iovec>());
const _: () = assert!(align_of::<IoSliceMutRaw>() == align_of::<iovec>());
const _: () = assert!(offset_of!(IoSliceMutRaw, ptr) == offset_of!(iovec, iov_base));
const _: () = assert!(offset_of!(IoSliceMutRaw, len) == offset_of!(iovec, iov_len));

/// Reads keep-alive configuration on `sock`.
pub fn sock_keepalive_of<H: ReactorHost>(driver: &H, sock: &Sock<H>) -> IoResult<SockKeepAlive> {
  let fd = sock_target(driver, sock)?;
  sock_keepalive(fd)
}

/// Updates keep-alive configuration on `sock`.
pub fn set_sock_keepalive<H: ReactorHost>(
  driver: &H,
  sock: &Sock<H>,
  cfg: SockKeepAlive,
) -> IoResult<()> {
  let fd = sock_target(driver, sock)?;
  set_keepalive(fd, cfg)
}

/// Reads `SO_LINGER` timeout on `sock`.
pub fn sock_linger_of<H: ReactorHost>(driver: &H, sock: &Sock<H>) -> IoResult<Option<Duration>> {
  let fd = sock_target(driver, sock)?;
  sock_linger(fd)
}

/// Updates `SO_LINGER` timeout on `sock`.
pub fn set_sock_linger<H: ReactorHost>(
  driver: &H,
  sock: &Sock<H>,
  dur: Option<Duration>,
) -> IoResult<()> {
  let fd = sock_target(driver, sock)?;
  set_linger(fd, dur)
}

/// Reads whether `SO_BROADCAST` is enabled on `sock`.
pub fn sock_broadcast_of<H: ReactorHost>(driver: &H, sock: &Sock<H>) -> IoResult<bool> {
  let fd = sock_target(driver, sock)?;
  sock_broadcast(fd)
}

/// Sets `SO_BROADCAST` on `sock`.
pub fn set_sock_broadcast<H: ReactorHost>(
  driver: &H,
  sock: &Sock<H>,
  enabled: bool,
) -> IoResult<()> {
  let fd = sock_target(driver, sock)?;
  set_broadcast(fd, enabled)
}

/// Reads `IP_TTL` hop limit on `sock`.
pub fn sock_ip_ttl_of<H: ReactorHost>(driver: &H, sock: &Sock<H>) -> IoResult<u32> {
  let fd = sock_target(driver, sock)?;
  sock_ip_ttl(fd)
}

/// Sets `IP_TTL` hop limit on `sock`.
pub fn set_sock_ip_ttl<H: ReactorHost>(driver: &H, sock: &Sock<H>, ttl: u32) -> IoResult<()> {
  let fd = sock_target(driver, sock)?;
  set_ip_ttl(fd, ttl)
}

/// Joins IPv4 multicast `group` via local `iface`.
pub fn join_multicast_v4<H: ReactorHost>(
  driver: &H,
  sock: &Sock<H>,
  group: Ipv4Addr,
  iface: Ipv4Addr,
) -> IoResult<()> {
  let fd = sock_target(driver, sock)?;
  sock_join_multicast_v4(fd, group, iface)
}

/// Leaves IPv4 multicast `group` on local `iface`.
pub fn leave_multicast_v4<H: ReactorHost>(
  driver: &H,
  sock: &Sock<H>,
  group: Ipv4Addr,
  iface: Ipv4Addr,
) -> IoResult<()> {
  let fd = sock_target(driver, sock)?;
  sock_leave_multicast_v4(fd, group, iface)
}

/// Sets the `TCP_USER_TIMEOUT` value of `sock`.
pub fn set_user_timeout_of<H: ReactorHost>(
  driver: &H,
  sock: &Sock<H>,
  dur: Duration,
) -> IoResult<()> {
  let fd = sock_target(driver, sock)?;
  set_tcp_user_timeout(fd, dur)
}

/// Returns readable byte count queued in the receive buffer (`FIONREAD`).
pub fn fionread<H: ReactorHost>(driver: &H, sock: &Sock<H>) -> IoResult<usize> {
  let fd = sock_target(driver, sock)?;
  sock_fionread(fd)
}

/// Peeks incoming data into `buf` without advancing the receive cursor.
pub async fn sock_recv_peek<H: ReactorHost, B: IoBufMut>(
  driver: &H,
  sock: &Sock<H>,
  mut buf: B,
) -> BufResult<usize, B> {
  let fd = match sock_target(driver, sock) {
    Ok(fd) => fd,
    Err(err) => return (Err(err), buf),
  };
  if buf.buf_cap() == 0 {
    return (Ok(0), buf);
  }
  // The optimistic adoption bit lets the first peek skip a wait; a
  // `WouldBlock` clears it and parks on the handle.
  let res = ready_op(sock, Side::Read, || {
    // SAFETY: `buf` exposes `buf_cap()` writable bytes at `buf_mut_ptr`.
    let rc = unsafe {
      recv(
        fd,
        buf.buf_mut_ptr().cast(),
        buf.buf_cap(),
        MSG_PEEK | MSG_DONTWAIT,
      )
    };
    Attempt::raw(rc)
  })
  .await;
  match res {
    Ok(n) => {
      // SAFETY: the kernel initialized `n` bytes within capacity.
      unsafe { buf.set_len(n) };
      (Ok(n), buf)
    }
    Err(err) => (Err(err), buf),
  }
}

/// Scatter-gather datagram receive returning `(bytes_received, peer_addr)`.
pub fn udp_recv_vec_from<'a, H: ReactorHost, B: IoVecBufMut>(
  driver: &'a H,
  sock: &'a Sock<H>,
  buf: B,
) -> impl Future<Output = BufResult<(usize, SocketAddr), B>> + use<'a, H, B> {
  let target = sock_target(driver, sock);
  async move {
    let fd = match target {
      Ok(fd) => fd,
      Err(err) => return (Err(err), buf),
    };
    let vec_len = buf.vec_len();
    // A table without writable bytes still consumes one datagram, so the
    // impossible request is refused before the kernel can drop it.
    if vec_len == 0 || buf.total_cap() == 0 {
      return (Err(udp_empty_cap_err()), buf);
    }
    if vec_len > MAX_IOV_CNT {
      return (Err(iov_limit_err()), buf);
    }
    let mut iov = IovMut::new();
    let dst = iov.dst(vec_len);
    let (raw, wrote) = buf.into_raw_mut_vec(dst);
    // SAFETY: `raw` is the token of the matching `into_raw_mut_vec` call and is un-restored.
    let guard = unsafe { VecMutRawGuard::<B>::new(raw) };
    let mut sa = SockAddrBuf::uninit();
    // SAFETY: `msghdr` is a plain C structure that is valid when zeroed, and
    // every field the kernel reads is assigned below.
    let mut msg: msghdr = unsafe { zeroed() };
    // The table stays alive across the receive; the kernel reads only the
    // first `wrote` entries.
    msg.msg_iov = iov.ptr().cast_mut().cast::<iovec>();
    msg.msg_iovlen = wrote as _;

    // The optimistic adoption bit lets the first receive skip a wait; a
    // `WouldBlock` clears it and parks on the handle.
    //
    // The awaited future drops at the end of this statement, so the closure
    // borrows of `msg` and `sa` end before the success path reads them.
    let res = ready_op(sock, Side::Read, || {
      msg.msg_name = sa.as_mut_ptr().cast::<c_void>();
      msg.msg_namelen = sa.addr_len();
      // SAFETY: `msg`, `sa` and the vector table refer to live memory across
      // the `recvmsg` call.
      let rc = unsafe { recvmsg(fd, &raw mut msg, MSG_DONTWAIT) };
      Attempt::raw(rc)
    })
    .await;
    // SAFETY: `guard` owns the only token produced by the decomposition above.
    let mut out_buf = unsafe { guard.into_vec() };
    match res {
      Ok(n) => {
        sa.set_len(msg.msg_namelen);
        match sa.to_addr() {
          Ok(addr) => {
            // SAFETY: the kernel initialized `n` bytes across the slices.
            unsafe { out_buf.set_vec_len(n) };
            (Ok((n, addr)), out_buf)
          }
          Err(err) => (Err(err), out_buf),
        }
      }
      Err(err) => (Err(err), out_buf),
    }
  }
}

/// Scatter-gather datagram send to `addr`.
pub fn udp_send_vec_to<'a, H: ReactorHost, B: IoVecBuf>(
  driver: &'a H,
  sock: &'a Sock<H>,
  buf: B,
  addr: SocketAddr,
) -> impl Future<Output = BufResult<usize, B>> + use<'a, H, B> {
  let target = sock_target(driver, sock);
  async move {
    let fd = match target {
      Ok(fd) => fd,
      Err(err) => return (Err(err), buf),
    };
    let vec_len = buf.vec_len();
    if vec_len > MAX_IOV_CNT {
      return (Err(iov_limit_err()), buf);
    }
    let mut iov = IovRaw::new();
    let dst = iov.dst(vec_len);
    let (raw, wrote) = buf.into_raw_vec(dst);
    // SAFETY: `raw` is the token of the matching `into_raw_vec` call and is un-restored.
    let guard = unsafe { VecRawGuard::<B>::new(raw) };
    let sa = SockAddrBuf::from_addr_for(addr, sock.is_dual_stack_v6());
    // SAFETY: `msghdr` is a plain C structure that is valid when zeroed, and
    // every field the kernel reads is assigned below.
    let mut msg: msghdr = unsafe { zeroed() };
    // The table stays alive across the send; the kernel reads only the first
    // `wrote` entries.
    msg.msg_iov = iov.view(wrote).as_ptr().cast_mut().cast::<iovec>();
    msg.msg_iovlen = wrote as _;

    // A fresh socket assumes write readiness, so the first send reaches the
    // kernel directly; only a `WouldBlock` clears the bit and parks.
    let res = ready_op(sock, Side::Write, || {
      // Read the cache on every attempt: a `udp_connect` that ran while the
      // task was parked must be reflected. A connected socket omits the name
      // only for its peer and rejects every other destination.
      match sock.cached_peer() {
        Some(peer) if !same_sock_addr(peer, addr) => {
          return Attempt::Fail(IoError::from(io::Error::from_raw_os_error(EISCONN)));
        }
        Some(_) => {
          msg.msg_name = null_mut();
          msg.msg_namelen = 0;
        }
        None => {
          msg.msg_name = sa.as_ptr().cast_mut().cast::<c_void>();
          msg.msg_namelen = sa.addr_len();
        }
      }
      // SAFETY: `msg`, `sa` and the vector table refer to live memory across
      // the `sendmsg` call.
      let rc = unsafe { sendmsg(fd, &raw const msg, MSG_DONTWAIT | H::SEND_FLAG) };
      Attempt::raw(rc)
    })
    .await;
    // SAFETY: `guard` owns the only token produced by the decomposition above.
    (res, unsafe { guard.into_vec() })
  }
}

/// Implements [`hio_trait::NetExtDriver`] for one readiness-backend driver.
///
/// Both readiness backends expose the same extended socket contract and name
/// only their driver and socket handle differently, so one declarative
/// expansion keeps the forwarded calls from drifting between them.
#[macro_export]
macro_rules! net_ext_driver_impl {
  ($driver:ty, $sock:ty) => {
    impl ::hio_trait::NetExtDriver for $driver {
      fn sock_keepalive(&self, sock: &$sock) -> ::hio_trait::IoResult<::hio_trait::SockKeepAlive> {
        $crate::net_ext::sock_keepalive_of(self, &sock.0)
      }

      fn set_keepalive(
        &self,
        sock: &$sock,
        cfg: ::hio_trait::SockKeepAlive,
      ) -> ::hio_trait::IoResult<()> {
        $crate::net_ext::set_sock_keepalive(self, &sock.0, cfg)
      }

      fn sock_linger(&self, sock: &$sock) -> ::hio_trait::IoResult<Option<::std::time::Duration>> {
        $crate::net_ext::sock_linger_of(self, &sock.0)
      }

      fn set_linger(
        &self,
        sock: &$sock,
        dur: Option<::std::time::Duration>,
      ) -> ::hio_trait::IoResult<()> {
        $crate::net_ext::set_sock_linger(self, &sock.0, dur)
      }

      fn sock_broadcast(&self, sock: &$sock) -> ::hio_trait::IoResult<bool> {
        $crate::net_ext::sock_broadcast_of(self, &sock.0)
      }

      fn set_broadcast(&self, sock: &$sock, enabled: bool) -> ::hio_trait::IoResult<()> {
        $crate::net_ext::set_sock_broadcast(self, &sock.0, enabled)
      }

      fn sock_ip_ttl(&self, sock: &$sock) -> ::hio_trait::IoResult<u32> {
        $crate::net_ext::sock_ip_ttl_of(self, &sock.0)
      }

      fn set_ip_ttl(&self, sock: &$sock, ttl: u32) -> ::hio_trait::IoResult<()> {
        $crate::net_ext::set_sock_ip_ttl(self, &sock.0, ttl)
      }

      fn sock_join_multicast_v4(
        &self,
        sock: &$sock,
        group: ::std::net::Ipv4Addr,
        iface: ::std::net::Ipv4Addr,
      ) -> ::hio_trait::IoResult<()> {
        $crate::net_ext::join_multicast_v4(self, &sock.0, group, iface)
      }

      fn sock_leave_multicast_v4(
        &self,
        sock: &$sock,
        group: ::std::net::Ipv4Addr,
        iface: ::std::net::Ipv4Addr,
      ) -> ::hio_trait::IoResult<()> {
        $crate::net_ext::leave_multicast_v4(self, &sock.0, group, iface)
      }

      fn sock_fionread(&self, sock: &$sock) -> ::hio_trait::IoResult<usize> {
        $crate::net_ext::fionread(self, &sock.0)
      }

      fn sock_recv_peek<'a, B: ::hio_trait::IoBufMut>(
        &'a self,
        sock: &'a $sock,
        buf: B,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        $crate::net_ext::sock_recv_peek(self, &sock.0, buf)
      }

      fn udp_recv_vec_from<'a, B: ::hio_trait::IoVecBufMut>(
        &'a self,
        sock: &'a $sock,
        buf: B,
      ) -> impl ::core::future::Future<
        Output = ::hio_trait::BufResult<(usize, ::std::net::SocketAddr), B>,
      > + use<'a, B> {
        $crate::net_ext::udp_recv_vec_from(self, &sock.0, buf)
      }

      fn udp_send_vec_to<'a, B: ::hio_trait::IoVecBuf>(
        &'a self,
        sock: &'a $sock,
        buf: B,
        addr: ::std::net::SocketAddr,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        $crate::net_ext::udp_send_vec_to(self, &sock.0, buf, addr)
      }

      fn set_tcp_user_timeout(
        &self,
        sock: &$sock,
        dur: ::std::time::Duration,
      ) -> ::hio_trait::IoResult<()> {
        $crate::net_ext::set_user_timeout_of(self, &sock.0, dur)
      }
    }
  };
}
