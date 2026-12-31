//! Socket options and per-socket configuration.

use std::{ffi::c_void, mem::size_of, ptr};

use hio_trait::{Domain, IoError, IoResult, SockCfg, SockType, TXT_OPT_RANGE};
use windows_sys::{
  Win32::Networking::WinSock::{
    FIONBIO, IP_DONTFRAGMENT, IP_RECVTOS, IPPROTO_IP, IPPROTO_IPV6, IPPROTO_TCP, IPV6_DONTFRAG,
    IPV6_RECVTCLASS, IPV6_V6ONLY, SIO_UDP_CONNRESET, SO_RCVBUF, SO_REUSEADDR, SO_SNDBUF, SOCKET,
    SOL_SOCKET, TCP_NODELAY, WSAIoctl, ioctlsocket, setsockopt,
  },
  core::BOOL,
};

use super::err::wsa_last_error;

/// Applies one integer socket option.
pub(crate) fn set_sock_opt_int(sock: SOCKET, level: i32, opt: i32, val: i32) -> IoResult<()> {
  // SAFETY: `val` is a live `i32`, and the kernel reads exactly one `i32` for
  // these integer options; the option length states that size.
  let res = unsafe {
    setsockopt(
      sock,
      level,
      opt,
      (&raw const val).cast::<u8>(),
      size_of::<i32>() as i32,
    )
  };
  if res != 0 {
    Err(wsa_last_error())
  } else {
    Ok(())
  }
}

/// Converts one optional buffer size to the kernel's integer type.
pub(super) fn opt_int(size: Option<usize>) -> IoResult<Option<i32>> {
  size
    .map(|size| i32::try_from(size).map_err(|_| IoError::invalid_input(TXT_OPT_RANGE)))
    .transpose()
}

/// Makes a fresh winsock socket non-blocking.
pub(crate) fn set_nonblocking(sock: SOCKET) -> IoResult<()> {
  let mut mode: u32 = 1;
  // SAFETY: `mode` is one writable `u32` and `sock` is a live socket; `FIONBIO`
  // only reads that word.
  let res = unsafe { ioctlsocket(sock, FIONBIO, &raw mut mode) };
  if res != 0 {
    Err(wsa_last_error())
  } else {
    Ok(())
  }
}

/// Applies every option of `cfg` to a freshly opened socket.
///
/// Windows has no `SO_REUSEPORT` counterpart, so a request for either address
/// or port reuse maps onto `SO_REUSEADDR`, whose Windows meaning also permits a
/// second bind to an address in the timeout state.
pub(super) fn apply_sock_cfg(
  sock: SOCKET,
  domain: Domain,
  ty: SockType,
  cfg: &SockCfg,
  soft: bool,
) -> IoResult<()> {
  // A soft call tunes an already-bound standard socket: one provider that
  // rejects a hint must not skip the remaining options.
  let set = |level: i32, opt: i32, val: i32| -> IoResult<()> {
    match set_sock_opt_int(sock, level, opt, val) {
      Ok(()) => Ok(()),
      Err(_) if soft => Ok(()),
      Err(err) => Err(err),
    }
  };
  let size_val = |val: Option<usize>| -> IoResult<Option<i32>> {
    match opt_int(val) {
      Ok(parsed) => Ok(parsed),
      Err(_) if soft => Ok(None),
      Err(err) => Err(err),
    }
  };
  if cfg.reuse_addr || cfg.reuse_port {
    set(SOL_SOCKET, SO_REUSEADDR, 1)?;
  }
  if cfg.nodelay && ty == SockType::Stream {
    set(IPPROTO_TCP, TCP_NODELAY, 1)?;
  }
  if let Some(size) = size_val(cfg.snd_buf)? {
    set(SOL_SOCKET, SO_SNDBUF, size)?;
  }
  if let Some(size) = size_val(cfg.rcv_buf)? {
    set(SOL_SOCKET, SO_RCVBUF, size)?;
  }
  if domain == Domain::V6
    && let Some(only) = cfg.v6_only
  {
    set(IPPROTO_IPV6, IPV6_V6ONLY, i32::from(only))?;
  }
  // Path-MTU discovery is a best-effort hint: a provider that rejects the
  // option keeps plain fragmentation and the socket stays usable. A v6 socket
  // stays dual-stack unless `v6_only` is explicitly requested, so it also needs
  // the v4 option for the datagrams it sends over IPv4.
  if cfg.dont_frag && ty == SockType::Dgram {
    match domain {
      Domain::V4 => {
        let _ = set_sock_opt_int(sock, IPPROTO_IP, IP_DONTFRAGMENT, 1);
      }
      Domain::V6 => {
        if cfg.v6_only != Some(true) {
          let _ = set_sock_opt_int(sock, IPPROTO_IP, IP_DONTFRAGMENT, 1);
        }
        let _ = set_sock_opt_int(sock, IPPROTO_IPV6, IPV6_DONTFRAG, 1);
      }
    }
  }
  Ok(())
}

/// Applies the datagram options Windows needs before the first receive.
///
/// `SIO_UDP_CONNRESET = FALSE` keeps an ICMP port-unreachable from surfacing as
/// a `WSAECONNRESET` on the next receive, which would otherwise abort a socket
/// that is still healthy. `IP_RECVTOS` and `IPV6_RECVTCLASS` make the kernel
/// attach the type-of-service or traffic-class byte to a message, so the ECN
/// bits can be read from the control buffer. Every setting is best effort: a
/// provider that rejects one keeps the socket usable with its default
/// behaviour.
pub(super) fn configure_dgram_sock(sock: SOCKET, domain: Domain) {
  let disable: BOOL = 0;
  let mut got = 0u32;
  // SAFETY: `disable` is one readable `BOOL` of the stated length, no output
  // buffer is requested, and `sock` is a live datagram socket.
  let _ = unsafe {
    WSAIoctl(
      sock,
      SIO_UDP_CONNRESET,
      (&raw const disable).cast::<c_void>(),
      size_of::<BOOL>() as u32,
      ptr::null_mut(),
      0,
      &raw mut got,
      ptr::null_mut(),
      None,
    )
  };
  // The IPv4-level option still matters on a dual-stack IPv6 socket, whose
  // v4-mapped peers report their traffic class through `IPPROTO_IP`.
  let _ = set_sock_opt_int(sock, IPPROTO_IP, IP_RECVTOS, 1);
  if domain == Domain::V6 {
    // `IPV6_RECVTCLASS` and `IP_RECVTOS` share the option number, so one call
    // at the IPv6 level is the whole request.
    let _ = set_sock_opt_int(sock, IPPROTO_IPV6, IPV6_RECVTCLASS, 1);
  }
}
