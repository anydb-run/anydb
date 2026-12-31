//! Shared systemd socket-activation descriptor adoption.

#[cfg(unix)]
use core::{ffi::c_void, mem::size_of};
use std::net::TcpListener as StdTcpListener;
#[cfg(feature = "dns")]
use std::net::UdpSocket as StdUdpSocket;
#[cfg(unix)]
use std::{
  io,
  os::fd::{BorrowedFd, OwnedFd},
};

#[cfg(unix)]
use sd_reload::ListenFd;

#[cfg(unix)]
use crate::error::Error;
use crate::error::Result;

#[cfg(unix)]
fn fd_socket_type(fd: i32) -> Option<libc::c_int> {
  let mut sock_type: libc::c_int = 0;
  let mut len = size_of::<libc::c_int>() as libc::socklen_t;
  // SAFETY: `sock_type` and `len` are live stack locals; the kernel writes one
  // `c_int` through the pointer and updates `len` without exceeding storage.
  let rc = unsafe {
    libc::getsockopt(
      fd,
      libc::SOL_SOCKET,
      libc::SO_TYPE,
      (&raw mut sock_type).cast::<c_void>(),
      &raw mut len,
    )
  };
  (rc == 0).then_some(sock_type)
}

#[cfg(unix)]
trait AdoptableSocket {
  fn local_port(&self) -> Option<u16>;
  fn enable_nonblocking(&self) -> io::Result<()>;
}

#[cfg(unix)]
impl AdoptableSocket for StdTcpListener {
  fn local_port(&self) -> Option<u16> {
    self.local_addr().ok().map(|addr| addr.port())
  }

  fn enable_nonblocking(&self) -> io::Result<()> {
    self.set_nonblocking(true)
  }
}

#[cfg(all(unix, feature = "dns"))]
impl AdoptableSocket for StdUdpSocket {
  fn local_port(&self) -> Option<u16> {
    self.local_addr().ok().map(|addr| addr.port())
  }

  fn enable_nonblocking(&self) -> io::Result<()> {
    self.set_nonblocking(true)
  }
}

#[cfg(unix)]
fn adopt_matching_socket<T>(
  port: u16,
  expected_type: libc::c_int,
  label: &str,
  fd_li: impl IntoIterator<Item = ListenFd>,
  convert: impl Fn(OwnedFd) -> T,
) -> Result<Option<T>>
where
  T: AdoptableSocket,
{
  for item in fd_li {
    if fd_socket_type(item.fd) != Some(expected_type) {
      continue;
    }
    // SAFETY: `sd_reload::listen_fd_li` only reports descriptors inside the
    // inherited systemd range after checking that `LISTEN_PID` is this process
    // and `LISTEN_FDS` stays within bounds, so every descriptor belongs to this
    // process while it serves. `BorrowedFd` only borrows the descriptor for the
    // clone below and never closes the inherited original.
    let borrowed = unsafe { BorrowedFd::borrow_raw(item.fd) };
    let Ok(owned) = borrowed.try_clone_to_owned() else {
      continue;
    };
    let sock = convert(owned);
    if sock.local_port() != Some(port) {
      continue;
    }
    sock.enable_nonblocking().map_err(|err| {
      Error::Invalid(format!(
        "systemd inherited {label} socket port {port} nonblocking failed: {err}"
      ))
    })?;
    return Ok(Some(sock));
  }
  Ok(None)
}

/// Adopts a TCP listener matching `port` from an explicit inherited descriptor list.
///
/// Production callers pass [`sd_reload::listen_fd_li()`]; explicit lists let
/// integration tests exercise mixed UDP/TCP descriptor ordering without
/// mutating process environment state.
#[cfg(unix)]
#[doc(hidden)]
pub fn adopt_tcp_listener_from_fds(
  port: u16,
  fd_li: impl IntoIterator<Item = ListenFd>,
) -> Result<Option<StdTcpListener>> {
  adopt_matching_socket(port, libc::SOCK_STREAM, "tcp", fd_li, StdTcpListener::from)
}

/// Adopts the systemd socket-activation TCP listener bound to `port`, when present.
#[cfg(unix)]
pub(super) fn adopt_tcp_listener(port: u16) -> Result<Option<StdTcpListener>> {
  adopt_tcp_listener_from_fds(port, sd_reload::listen_fd_li())
}

/// Non-Unix platforms never receive systemd socket-activation descriptors.
#[cfg(not(unix))]
pub(super) fn adopt_tcp_listener(_port: u16) -> Result<Option<StdTcpListener>> {
  Ok(None)
}

/// Adopts a UDP socket matching `port` from an explicit inherited descriptor list.
///
/// Production callers pass [`sd_reload::listen_fd_li()`]; explicit lists let
/// integration tests exercise mixed UDP/TCP descriptor ordering without
/// mutating process environment state.
#[cfg(all(unix, feature = "dns"))]
#[doc(hidden)]
pub fn adopt_udp_socket_from_fds(
  port: u16,
  fd_li: impl IntoIterator<Item = ListenFd>,
) -> Result<Option<StdUdpSocket>> {
  adopt_matching_socket(port, libc::SOCK_DGRAM, "udp", fd_li, StdUdpSocket::from)
}

/// Adopts the systemd socket-activation UDP socket bound to `port`, when present.
#[cfg(all(unix, feature = "dns"))]
pub(super) fn adopt_udp_socket(port: u16) -> Result<Option<StdUdpSocket>> {
  adopt_udp_socket_from_fds(port, sd_reload::listen_fd_li())
}

/// Non-Unix platforms never receive systemd socket-activation descriptors.
#[cfg(all(not(unix), feature = "dns"))]
pub(super) fn adopt_udp_socket(_port: u16) -> Result<Option<StdUdpSocket>> {
  Ok(None)
}
