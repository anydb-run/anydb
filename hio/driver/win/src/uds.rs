#![cfg(all(target_os = "windows", feature = "uds"))]

//! Windows 10+ local stream sockets over `AF_UNIX` and a completion port.
//!
//! A filesystem path is encoded once into a [`UnixAddr`] and reused by bind,
//! connect and the stale-entry probe. Windows keeps the address length beside
//! [`SOCKADDR_UN`] and reports `sun_path` as a plain byte field, so the encoder
//! writes the family word and a NUL-terminated UTF-8 path and reports the exact
//! byte count. There is no abstract namespace, so a leading NUL is rejected
//! instead of being read as a name.
//!
//! `ConnectEx` refuses an `AF_UNIX` socket that was never bound, so every
//! client first binds the three-byte empty address of [`empty_unix_addr`].
//! `AcceptEx` reports both addresses inside the buffer the caller hands it, so
//! an accept reserves one storage record plus the documented headroom per side.
//!
//! A socket file outlives its listener on Windows and a second bind of the same
//! path reports `WSAEADDRINUSE`. [`reclaim_stale`] removes such a file only when
//! it is still a reparse point that refuses a probe connection: a live listener,
//! a regular file and a directory always keep their path.
//!
//! Cancellation follows the shared overlapped contract: an accept keeps its
//! address buffer and the fresh socket in the future payload, and a connect
//! keeps its encoded address there, so a dropped future leaves both alive until
//! the completion that follows `CancelIoEx` releases them.

use std::{
  fs,
  future::Future,
  mem::{offset_of, size_of},
  os::windows::{
    fs::MetadataExt,
    io::{AsRawSocket, FromRawSocket, OwnedSocket, RawSocket},
  },
  path::Path,
  ptr,
};

use hio_trait::{
  BufResult, IoBuf, IoBufMut, IoError, IoResult, PathView, Shutdown, TXT_PATH_ABSTRACT,
  TXT_PATH_EMPTY, TXT_PATH_LONG, TXT_PATH_NUL, UdsDriver,
};
use windows_sys::Win32::{
  Networking::WinSock::{
    AF_UNIX, INVALID_SOCKET, SOCK_STREAM, SOCKADDR, SOCKADDR_UN, SOCKET, WSAEADDRINUSE,
    WSAECONNREFUSED,
  },
  Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT,
};

use crate::{
  iocp::WinDriver,
  net::{
    ConnectParam, SockAddrBuf, UnboundSock, WinSock, accept_overlapped, bind_addr, connect_addr,
    connect_overlapped_addr, is_ifs_unix, open_raw_socket, set_nonblocking, sock_target,
    stream_listen, stream_recv, stream_send, stream_shutdown, wsa_last_error,
  },
};

/// Message returned for a path that is not valid UTF-8.
const TXT_PATH_UTF8: &str = "unix socket path is not valid UTF-8";

/// Byte offset of `sun_path` inside `SOCKADDR_UN`.
const SUN_PATH_OFF: usize = offset_of!(SOCKADDR_UN, sun_path);

/// Bytes available to one encoded path, terminator included.
const SUN_PATH_LEN: usize = size_of::<SOCKADDR_UN>() - SUN_PATH_OFF;

/// Builds one invalid-input error.
#[inline]
fn invalid(msg: &'static str) -> IoError {
  IoError::invalid_input(msg)
}

/// One encoded local address.
struct UnixAddr {
  /// Kernel structure, zero-padded past the encoded path.
  addr: SOCKADDR_UN,
  /// Bytes of [`UnixAddr::addr`] the kernel reads.
  len: i32,
}

impl UnixAddr {
  /// Encodes one filesystem path.
  ///
  /// A name is written as a NUL-terminated UTF-8 string: Windows reads its
  /// length from the caller, and a name that cannot fit the kernel field is an
  /// error instead of a silently truncated address.
  fn from_path(path: PathView<'_>) -> IoResult<Self> {
    let byte_li = path
      .to_str()
      .ok_or_else(|| invalid(TXT_PATH_UTF8))?
      .as_bytes();
    if byte_li.is_empty() {
      return Err(invalid(TXT_PATH_EMPTY));
    }
    if byte_li[0] == 0 {
      return Err(invalid(TXT_PATH_ABSTRACT));
    }
    if byte_li.contains(&0) {
      return Err(invalid(TXT_PATH_NUL));
    }
    // The terminator needs one spare byte, so a path filling the field cannot
    // be encoded.
    if byte_li.len() >= SUN_PATH_LEN {
      return Err(invalid(TXT_PATH_LONG));
    }
    let mut addr = SOCKADDR_UN {
      sun_family: AF_UNIX,
      sun_path: [0; SUN_PATH_LEN],
    };
    // SAFETY: `byte_li.len()` is below `SUN_PATH_LEN`, so the copy stays inside
    // `sun_path`, and the zeroed tail supplies the trailing NUL Windows expects.
    unsafe {
      ptr::copy_nonoverlapping(
        byte_li.as_ptr(),
        (&raw mut addr.sun_path).cast::<u8>(),
        byte_li.len(),
      );
    }
    // The length covers the family word, the path and its terminator; the field
    // is far below `i32::MAX`, so the narrowing cast is exact.
    let len = (SUN_PATH_OFF + byte_li.len() + 1) as i32;
    Ok(Self { addr, len })
  }

  /// Read-only view of the address for the kernel.
  #[inline]
  fn as_ptr(&self) -> *const SOCKADDR {
    ptr::from_ref(&self.addr).cast::<SOCKADDR>()
  }
}

/// Address that binds a local client before `ConnectEx`.
///
/// Windows refuses `ConnectEx` on an `AF_UNIX` socket that was never bound, so
/// every client starts from this empty three-byte address.
fn empty_unix_addr() -> (SOCKADDR_UN, i32) {
  (
    SOCKADDR_UN {
      sun_family: AF_UNIX,
      sun_path: [0; SUN_PATH_LEN],
    },
    (SUN_PATH_OFF + 1) as i32,
  )
}

/// Initializes Winsock before the first local descriptor is opened.
///
/// The driver starts Winsock from the shared IFS probe, and a local socket
/// bypasses the open path of `NetDriver::sock_open`, so the same probe is the
/// entry point that guarantees the provider is ready here.
#[inline]
fn init_wsa() {
  // The probe result is cached for the whole process, so only the first call
  // reaches the kernel and every later one is a constant read.
  let _ = is_ifs_unix();
}

/// Opens one local stream socket that no loop owns yet.
fn open_local() -> IoResult<OwnedSocket> {
  init_wsa();
  let raw = open_raw_socket(AF_UNIX, SOCK_STREAM, 0);
  if raw == INVALID_SOCKET {
    return Err(wsa_last_error());
  }
  // SAFETY: `raw` is fresh and this value is its only owner.
  Ok(unsafe { OwnedSocket::from_raw_socket(raw as RawSocket) })
}

/// Binds `raw` to the empty local address `ConnectEx` requires.
fn bind_empty(raw: SOCKET) -> IoResult<()> {
  let (addr, len) = empty_unix_addr();
  bind_addr(raw, ptr::from_ref(&addr).cast::<SOCKADDR>(), len)
}

/// Removes the socket file a vanished listener left behind.
///
/// Reports whether `bind` may be retried. Only a reparse point that is not a
/// directory and refuses a probe connection is removed: a live listener, a
/// regular file and a directory always keep their path, and any other probe
/// error keeps it intact as well.
fn reclaim_stale(path: &Path, sa: &UnixAddr) -> bool {
  // `symlink_metadata` inspects the entry itself, so a link never looks like
  // the socket file it points at.
  let Ok(meta) = fs::symlink_metadata(path) else {
    return false;
  };
  // An `AF_UNIX` socket is a reparse point on Windows; a regular file or a
  // directory carries no such tag and is never a reclaim candidate.
  if (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) == 0 || meta.is_dir() {
    return false;
  }
  let Ok(probe) = open_local() else {
    return false;
  };
  let raw = probe.as_raw_socket() as SOCKET;
  // A non-blocking probe never parks the caller when the backlog of a live
  // listener is full; the unanswered handshake then keeps the path untouched.
  if bind_empty(raw).is_err() || set_nonblocking(raw).is_err() {
    return false;
  }
  let Err(err) = connect_addr(raw, sa.as_ptr(), sa.len) else {
    // A live listener took the probe, so the path belongs to it.
    drop(probe);
    return false;
  };
  // The error was read before the descriptor closed, because a close may touch
  // the same per-thread slot.
  drop(probe);
  // Only a refused connection proves that no listener is left behind.
  if err.raw_os_error() != Some(WSAECONNREFUSED) {
    return false;
  }
  fs::remove_file(path).is_ok()
}

impl UdsDriver for WinDriver {
  fn uds_bind(&self, path: PathView<'_>) -> IoResult<WinSock> {
    // The path is validated before a descriptor is opened, so a bad name costs
    // no kernel resource.
    let sa = UnixAddr::from_path(path)?;
    let sock = self.adopt_unix_sock(open_local()?)?;
    let raw = sock.raw_socket();
    match bind_addr(raw, sa.as_ptr(), sa.len) {
      Ok(()) => {}
      Err(err) if err.raw_os_error() == Some(WSAEADDRINUSE) => {
        let path = path.to_path_buf();
        if !reclaim_stale(&path, &sa) {
          // A live listener or a foreign file keeps its path and its error.
          return Err(err);
        }
        bind_addr(raw, sa.as_ptr(), sa.len)?;
      }
      Err(err) => return Err(err),
    }
    sock.mark_bound();
    Ok(sock)
  }

  fn uds_listen(&self, sock: &WinSock, backlog: i32) -> IoResult<()> {
    stream_listen(self, sock, backlog)
  }

  async fn uds_accept_unbound(&self, listener: &WinSock) -> IoResult<UnboundSock> {
    let raw = sock_target(self, listener)?;
    let accept = self.inner().borrow_mut().wsa_ext.accept_ex_unix(raw)?;
    // The accepted socket is opened outside the completion port on purpose, so
    // it can move to another core before that core adopts it.
    let accept_sock = open_local()?;
    let (_cell, accept_sock) = accept_overlapped(self, raw, listener, accept, accept_sock).await?;
    Ok(UnboundSock::unbound_unix(accept_sock))
  }

  fn uds_connect<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<WinSock>> + use<'a, 'b> {
    // The path is encoded before the future is built, so `'b` never reaches the
    // returned value.
    let sa = UnixAddr::from_path(path);
    async move {
      let sa = sa?;
      let sock = self.adopt_unix_sock(open_local()?)?;
      let raw = sock.raw_socket();
      // `ConnectEx` refuses an unbound `AF_UNIX` socket, so the empty address
      // is recorded before the handshake starts.
      bind_empty(raw)?;
      sock.mark_bound();
      let connect_fn = self.inner().borrow_mut().wsa_ext.connect_ex_unix(raw)?;
      // No payload byte is offered because a bare connect sends nothing.
      let (res, ()) = connect_overlapped_addr(
        self,
        &sock,
        raw,
        connect_fn,
        ConnectParam {
          addr: SockAddrBuf::from_unix(sa.addr, sa.len),
          send_ptr: ptr::null(),
          len: 0,
        },
        (),
      )
      .await;
      res?;
      Ok(sock)
    }
  }

  fn uds_recv<'a, B: IoBufMut>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    stream_recv(self, sock, buf)
  }

  fn uds_send<'a, B: IoBuf>(
    &'a self,
    sock: &'a WinSock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    stream_send(self, sock, buf)
  }

  fn uds_shutdown<'a>(
    &'a self,
    sock: &'a WinSock,
    how: Shutdown,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    let result = stream_shutdown(self, sock, how);
    async move { result }
  }

  async fn uds_readable<'a>(&'a self, sock: &'a WinSock) -> IoResult<()> {
    self.wait_readable(sock).await
  }
}
