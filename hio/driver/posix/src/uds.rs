//! Shared POSIX Unix-domain socket primitives.
//!
//! A path is encoded once into [`SockAddrUn`] and reused by bind, connect and
//! the stale-entry probe. Darwin prefixes every socket address with its own
//! length, so the encoder writes both the family word and `sun_len`, and XNU has
//! no abstract namespace. Linux encodes the family word and the path without a
//! length prefix, and a leading NUL selects the abstract namespace.

use std::{
  fs,
  mem::{offset_of, size_of, zeroed},
  os::{
    fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    unix::{ffi::OsStrExt, fs::FileTypeExt},
  },
  path::Path,
  ptr,
};

#[cfg(target_os = "macos")]
use hio_trait::TXT_PATH_ABSTRACT;
use hio_trait::{IoResult, TXT_PATH_EMPTY, TXT_PATH_LONG, TXT_PATH_NUL};
use libc::{
  AF_UNIX, ECONNREFUSED, SOCK_DGRAM, c_int, sa_family_t, sockaddr, sockaddr_un, socklen_t,
};
#[cfg(target_os = "macos")]
use libc::{SO_RCVBUF, SO_SNDBUF, SOCK_STREAM, SOL_SOCKET};

use crate::err::{invalid_input, last_os_err};
#[cfg(target_os = "macos")]
use crate::net::{configure_fd, set_sock_opt_int};

/// Send and receive buffer size applied to macOS Unix-domain stream sockets.
///
/// XNU defaults local stream buffers to 8 KiB, forcing eight round trips per
/// 64 KiB block; raising both best-effort avoids fragmented syscalls without
/// touching internet sockets.
#[cfg(target_os = "macos")]
const MAC_UDS_BUF_BYTE: c_int = 128 * 1024;

/// Byte offset of `sun_path` inside `sockaddr_un`.
const SUN_PATH_OFF: usize = offset_of!(sockaddr_un, sun_path);

/// Bytes available to one encoded path, trailing NUL included.
const SUN_PATH_LEN: usize = size_of::<sockaddr_un>() - SUN_PATH_OFF;

/// One encoded Unix-domain address.
pub struct SockAddrUn {
  /// Kernel structure, zero-padded past the encoded path.
  addr: sockaddr_un,
  /// Bytes of [`SockAddrUn::addr`] the kernel reads.
  len: socklen_t,
  /// Whether this names the Linux abstract namespace.
  is_abstract: bool,
}

impl SockAddrUn {
  /// Encodes one filesystem or abstract path.
  pub fn from_path(path: &Path) -> IoResult<Self> {
    let raw = path.as_os_str().as_bytes();
    if raw.is_empty() {
      return Err(invalid_input(TXT_PATH_EMPTY));
    }
    #[cfg(target_os = "macos")]
    if raw[0] == 0 {
      return Err(invalid_input(TXT_PATH_ABSTRACT));
    }
    let abstract_ns = raw[0] == 0;
    let name = if abstract_ns { &raw[1..] } else { raw };
    if abstract_ns && name.is_empty() {
      return Err(invalid_input(TXT_PATH_EMPTY));
    }
    // A filesystem path needs its terminator inside the kernel field, so an
    // interior NUL is ambiguous; the abstract namespace is a raw byte string
    // and may carry any byte.
    if !abstract_ns && name.contains(&0) {
      return Err(invalid_input(TXT_PATH_NUL));
    }
    let trailing = usize::from(!abstract_ns);
    let prefix = usize::from(abstract_ns);
    if prefix + name.len() + trailing > SUN_PATH_LEN {
      return Err(invalid_input(TXT_PATH_LONG));
    }
    // SAFETY: `sockaddr_un` is a plain C structure that is valid when zeroed;
    // every field the kernel reads is assigned below.
    let mut addr: sockaddr_un = unsafe { zeroed() };
    addr.sun_family = AF_UNIX as sa_family_t;
    // SAFETY: the encoded name (plus the abstract prefix, plus the optional
    // terminator) was bounded by `SUN_PATH_LEN`, and the zeroed tail supplies
    // the filesystem terminator.
    unsafe {
      ptr::copy_nonoverlapping(
        name.as_ptr(),
        (&raw mut addr.sun_path).cast::<u8>().add(prefix),
        name.len(),
      );
    }
    let len = (SUN_PATH_OFF + prefix + name.len() + trailing) as socklen_t;
    #[cfg(target_os = "macos")]
    {
      addr.sun_len = len as u8;
    }
    Ok(Self {
      addr,
      len,
      is_abstract: abstract_ns,
    })
  }

  /// Read-only view of the address for the kernel.
  #[inline]
  pub fn as_ptr(&self) -> *const sockaddr {
    (&raw const self.addr).cast::<sockaddr>()
  }

  /// Bytes of the address the kernel reads.
  #[inline]
  pub fn addr_len(&self) -> socklen_t {
    self.len
  }

  /// Whether this names the Linux abstract namespace.
  #[inline]
  pub fn is_abstract(&self) -> bool {
    self.is_abstract
  }
}

/// Raises send and receive buffers on macOS Unix-domain stream descriptors.
#[cfg(target_os = "macos")]
pub fn tune_stream_buf(fd: RawFd) {
  let _ = set_sock_opt_int(fd, SOL_SOCKET, SO_SNDBUF, MAC_UDS_BUF_BYTE);
  let _ = set_sock_opt_int(fd, SOL_SOCKET, SO_RCVBUF, MAC_UDS_BUF_BYTE);
}

/// Opens one non-blocking, close-on-exec Unix-domain socket.
pub fn open_unix(sock_type: c_int) -> IoResult<OwnedFd> {
  #[cfg(target_os = "macos")]
  {
    // SAFETY: the three arguments are plain integers, and a successful call
    // returns a fresh descriptor that no other owner holds.
    let raw = unsafe { libc::socket(AF_UNIX, sock_type, 0) };
    if raw < 0 {
      return Err(last_os_err());
    }
    // SAFETY: `raw` is fresh and this value is its only owner.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    configure_fd(fd.as_raw_fd())?;
    if sock_type == SOCK_STREAM {
      tune_stream_buf(fd.as_raw_fd());
    }
    Ok(fd)
  }
  #[cfg(not(target_os = "macos"))]
  {
    // SAFETY: the three arguments are plain integers, and a successful call
    // returns a fresh descriptor that no other owner holds.
    let raw = unsafe {
      libc::socket(
        AF_UNIX,
        sock_type | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
        0,
      )
    };
    if raw < 0 {
      return Err(last_os_err());
    }
    // SAFETY: `raw` is fresh and this value is its only owner.
    Ok(unsafe { OwnedFd::from_raw_fd(raw) })
  }
}

/// Binds `fd` to `sa`.
pub fn bind_fd(fd: RawFd, sa: &SockAddrUn) -> IoResult<()> {
  // SAFETY: `sa` owns the address bytes and reports their exact length, and
  // `fd` is a live socket descriptor.
  let res = unsafe { libc::bind(fd, sa.as_ptr(), sa.addr_len()) };
  if res < 0 { Err(last_os_err()) } else { Ok(()) }
}

/// Removes the socket file a vanished listener left behind.
///
/// Reports whether `bind` may be retried. Only a path that is still a socket
/// file and refuses a probe connection is removed: a live listener, a regular
/// file, a directory, a FIFO or a symlink is never touched, and any other
/// probe error keeps the path intact.
pub fn reclaim_stale(path: &Path, sa: &SockAddrUn) -> bool {
  // `symlink_metadata` does not follow a symlink, so a link to a socket never
  // looks like a socket here.
  let Ok(meta) = fs::symlink_metadata(path) else {
    return false;
  };
  if !meta.file_type().is_socket() {
    return false;
  }
  let Ok(probe) = open_unix(SOCK_DGRAM) else {
    return false;
  };
  // A datagram probe against a live stream socket fails with `EPROTOTYPE`
  // without touching its accept queue or waking its poll, while a stale file
  // fails with `ECONNREFUSED`.
  // SAFETY: `sa` owns the address bytes and reports their exact length, and
  // `probe` is a live descriptor.
  let res = unsafe { libc::connect(probe.as_raw_fd(), sa.as_ptr(), sa.addr_len()) };
  if res == 0 {
    return false;
  }
  if last_os_err().raw_os_error() != Some(ECONNREFUSED) {
    return false;
  }
  fs::remove_file(path).is_ok()
}
