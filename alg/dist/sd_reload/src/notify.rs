//! Pure-Rust `sd_notify` client with zero C `libsystemd` dependency.

use std::{env, ffi::OsStr};

use crate::error::Result;

const ENV_NOTIFY_SOCKET: &str = "NOTIFY_SOCKET";

/// Sends a raw newline-delimited payload to `$NOTIFY_SOCKET`.
///
/// Returns `Ok(false)` when `NOTIFY_SOCKET` is unset or empty.
pub fn notify_raw(state: &str) -> Result<bool> {
  let Some(raw) = env::var_os(ENV_NOTIFY_SOCKET) else {
    return Ok(false);
  };
  if raw.is_empty() {
    return Ok(false);
  }
  send_socket(&raw, state.as_bytes())
}

/// Notifies systemd that service startup finished (`READY=1`).
pub fn notify_ready() -> Result<bool> {
  notify_raw("READY=1")
}

/// Notifies systemd that service reload started (`RELOADING=1` plus `MONOTONIC_USEC`).
pub fn notify_reloading() -> Result<bool> {
  let usec = monotonic_usec();
  let msg = format!("RELOADING=1\nMONOTONIC_USEC={usec}");
  notify_raw(&msg)
}

/// Notifies systemd that graceful shutdown started (`STOPPING=1`).
pub fn notify_stopping() -> Result<bool> {
  notify_raw("STOPPING=1")
}

/// Updates the service status text displayed by `systemctl status`.
pub fn notify_status(text: &str) -> Result<bool> {
  let msg = format!("STATUS={text}");
  notify_raw(&msg)
}

/// Sends a watchdog keep-alive ping (`WATCHDOG=1`).
pub fn notify_watchdog() -> Result<bool> {
  notify_raw("WATCHDOG=1")
}

#[cfg(unix)]
fn send_socket(raw: &OsStr, payload: &[u8]) -> Result<bool> {
  use std::{
    os::unix::{ffi::OsStrExt, net::UnixDatagram},
    path::Path,
  };

  let bytes = raw.as_bytes();
  if bytes.first() == Some(&b'@') {
    return send_abstract(&bytes[1..], payload);
  }
  let sock = UnixDatagram::unbound()?;
  sock.send_to(payload, Path::new(raw))?;
  Ok(true)
}

#[cfg(target_os = "linux")]
fn send_abstract(name: &[u8], payload: &[u8]) -> Result<bool> {
  use std::{io, mem, ptr};

  use crate::error::Error;

  // SAFETY: `libc::sockaddr_un` is a plain C struct where all-zero bytes are valid.
  let mut addr: libc::sockaddr_un = unsafe { mem::zeroed() };
  addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
  let max_name = addr.sun_path.len() - 1;
  if name.is_empty() || name.len() > max_name {
    return Err(Error::InvalidSocket);
  }
  addr.sun_path[0] = 0;
  // SAFETY: bounds checked above against `addr.sun_path.len() - 1`.
  unsafe {
    ptr::copy_nonoverlapping(
      name.as_ptr().cast::<libc::c_char>(),
      addr.sun_path.as_mut_ptr().add(1),
      name.len(),
    );
  }

  // SAFETY: `socket` takes only integer constants and returns a descriptor or `-1`.
  let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_DGRAM | libc::SOCK_CLOEXEC, 0) };
  if fd < 0 {
    return Err(Error::Io(io::Error::last_os_error()));
  }
  let addr_len = (mem::offset_of!(libc::sockaddr_un, sun_path) + 1 + name.len()) as libc::socklen_t;
  // SAFETY: `fd` is open, `payload` is valid for `payload.len()` bytes, and `addr` is initialized for `addr_len` bytes.
  let sent = unsafe {
    libc::sendto(
      fd,
      payload.as_ptr().cast::<libc::c_void>(),
      payload.len(),
      libc::MSG_NOSIGNAL,
      ptr::from_ref(&addr).cast::<libc::sockaddr>(),
      addr_len,
    )
  };
  let err = io::Error::last_os_error();
  // SAFETY: `fd` is a live descriptor opened above and is closed exactly once here.
  unsafe {
    libc::close(fd);
  }
  if sent < 0 {
    return Err(Error::Io(err));
  }
  Ok(true)
}

#[cfg(all(unix, not(target_os = "linux")))]
fn send_abstract(_name: &[u8], _payload: &[u8]) -> Result<bool> {
  use crate::error::Error;

  Err(Error::InvalidSocket)
}

#[cfg(not(unix))]
fn send_socket(_raw: &OsStr, _payload: &[u8]) -> Result<bool> {
  Ok(false)
}

#[cfg(unix)]
fn monotonic_usec() -> u64 {
  let mut ts = libc::timespec {
    tv_sec: 0,
    tv_nsec: 0,
  };
  // SAFETY: `ts` is a valid initialized `timespec` out-parameter.
  let rc = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &raw mut ts) };
  if rc != 0 || ts.tv_sec < 0 || ts.tv_nsec < 0 {
    return 0;
  }
  (ts.tv_sec as u64)
    .saturating_mul(1_000_000)
    .saturating_add((ts.tv_nsec as u64) / 1_000)
}

#[cfg(not(unix))]
fn monotonic_usec() -> u64 {
  0
}
