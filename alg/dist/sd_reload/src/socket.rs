//! systemd socket activation (`LISTEN_PID`, `LISTEN_FDS`, `LISTEN_FDNAMES`) helpers.

#[cfg(unix)]
use core::{ffi::c_void, mem::size_of};
use std::{
  env,
  net::{TcpListener, UdpSocket},
  process,
};
#[cfg(unix)]
use std::{
  io::{self, Error as IoError},
  os::fd::{BorrowedFd, OwnedFd},
};

use crate::{Error, Result};

const FIRST_LISTEN_FD: i32 = 3;
const MAX_LISTEN_FDS: i32 = 1024;

#[cfg(unix)]
fn socket_type(fd: i32) -> io::Result<libc::c_int> {
  let mut sock_type: libc::c_int = 0;
  let mut len = size_of::<libc::c_int>() as libc::socklen_t;
  // SAFETY: `sock_type` and `len` are live stack locals and the kernel writes
  // at most one `c_int` through the pointer while updating `len`.
  let rc = unsafe {
    libc::getsockopt(
      fd,
      libc::SOL_SOCKET,
      libc::SO_TYPE,
      (&raw mut sock_type).cast::<c_void>(),
      &raw mut len,
    )
  };
  if rc == 0 {
    Ok(sock_type)
  } else {
    Err(IoError::last_os_error())
  }
}

#[cfg(unix)]
fn adopt_expected_socket(
  fd: i32,
  expected: libc::c_int,
  expected_name: &'static str,
) -> Result<OwnedFd> {
  let actual = socket_type(fd)?;
  if actual != expected {
    return Err(Error::UnexpectedSocketType {
      expected: expected_name,
      actual: Some(actual),
    });
  }
  // SAFETY: systemd hands this descriptor to the current process during exec,
  // and the borrow only lives long enough to clone it so the inherited original
  // stays open for other cores and ports.
  let borrowed = unsafe { BorrowedFd::borrow_raw(fd) };
  Ok(borrowed.try_clone_to_owned()?)
}

/// Adopts an inherited systemd TCP listener descriptor.
///
/// Verifies `SO_TYPE == SOCK_STREAM`, clones the descriptor without closing the
/// inherited original, and switches the clone to non-blocking mode.
///
/// # Errors
/// Returns [`Error::UnexpectedSocketType`] when `fd` is not a stream
/// socket, or [`Error::Io`] when probing, cloning, or configuring the
/// descriptor fails.
#[cfg(unix)]
pub fn adopt_tcp_listener(fd: i32) -> Result<TcpListener> {
  let owned = adopt_expected_socket(fd, libc::SOCK_STREAM, "SOCK_STREAM")?;
  let listener = TcpListener::from(owned);
  listener.set_nonblocking(true)?;
  Ok(listener)
}

/// Adopts an inherited systemd UDP socket descriptor.
///
/// Verifies `SO_TYPE == SOCK_DGRAM`, clones the descriptor without closing the
/// inherited original, and switches the clone to non-blocking mode.
///
/// # Errors
/// Returns [`Error::UnexpectedSocketType`] when `fd` is not a datagram
/// socket, or [`Error::Io`] when probing, cloning, or configuring the
/// descriptor fails.
#[cfg(unix)]
pub fn adopt_udp_socket(fd: i32) -> Result<UdpSocket> {
  let owned = adopt_expected_socket(fd, libc::SOCK_DGRAM, "SOCK_DGRAM")?;
  let sock = UdpSocket::from(owned);
  sock.set_nonblocking(true)?;
  Ok(sock)
}

/// Non-Unix platforms never receive systemd socket-activation descriptors.
#[cfg(not(unix))]
pub fn adopt_tcp_listener(_fd: i32) -> Result<TcpListener> {
  Err(Error::UnsupportedPlatform)
}

/// Non-Unix platforms never receive systemd socket-activation descriptors.
#[cfg(not(unix))]
pub fn adopt_udp_socket(_fd: i32) -> Result<UdpSocket> {
  Err(Error::UnsupportedPlatform)
}

/// One pre-opened socket descriptor passed across exec by systemd.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListenFd {
  /// Raw Unix file descriptor number (starting at `3`).
  pub fd: i32,
  /// Optional logical name from `LISTEN_FDNAMES`.
  pub name: Option<String>,
}

/// Reads and validates systemd-inherited listening descriptors for the current process.
pub fn listen_fd_li() -> Vec<ListenFd> {
  let pid_raw = env::var("LISTEN_PID").ok();
  let fds_raw = env::var("LISTEN_FDS").ok();
  let names_raw = env::var("LISTEN_FDNAMES").ok();
  parse_listen_env(
    pid_raw.as_deref(),
    fds_raw.as_deref(),
    names_raw.as_deref(),
    process::id(),
  )
}

/// Pure parser for `LISTEN_PID`, `LISTEN_FDS`, and `LISTEN_FDNAMES`.
///
/// Rejects non-positive counts, values above `MAX_LISTEN_FDS` (`1024`), and counts
/// whose descriptor numbers would overflow `i32` by returning an empty list.
pub fn parse_listen_env(
  pid_raw: Option<&str>,
  fds_raw: Option<&str>,
  names_raw: Option<&str>,
  current_pid: u32,
) -> Vec<ListenFd> {
  let Some(pid) = pid_raw.and_then(|s| s.parse::<u32>().ok()) else {
    return Vec::new();
  };
  if pid != current_pid {
    return Vec::new();
  }
  let Some(cnt) = fds_raw.and_then(|s| s.parse::<i32>().ok()) else {
    return Vec::new();
  };
  if cnt <= 0 || cnt > MAX_LISTEN_FDS || FIRST_LISTEN_FD.checked_add(cnt - 1).is_none() {
    return Vec::new();
  }
  let Ok(cap) = usize::try_from(cnt) else {
    return Vec::new();
  };

  let mut name_iter = names_raw.unwrap_or("").split(':');
  let mut out = Vec::with_capacity(cap);
  for offset in 0..cnt {
    let Some(fd) = FIRST_LISTEN_FD.checked_add(offset) else {
      return Vec::new();
    };
    let name = name_iter
      .next()
      .filter(|s| !s.is_empty())
      .map(str::to_owned);
    out.push(ListenFd { fd, name });
  }
  out
}
