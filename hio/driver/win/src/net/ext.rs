//! Process-wide cache of the Winsock extension entry points.
//!
//! Every lookup costs one synchronous ioctl on a live socket, so each
//! `(family, extension)` pair is resolved at most once per process behind a
//! [`OnceLock`]. A loop keeps a plain memo of the entries it already asked for,
//! which means a loop pays the ioctl only for an entry no other loop resolved
//! first and a steady state costs neither an ioctl nor an atomic.

use std::{
  ffi::c_void,
  io,
  mem::{MaybeUninit, size_of},
  ptr,
  sync::OnceLock,
};

#[cfg(any(feature = "tcp", feature = "udp"))]
use hio_trait::Domain;
use hio_trait::{IoError, IoResult};
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
use windows_sys::Win32::Foundation::ERROR_INVALID_DATA;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
use windows_sys::Win32::Networking::WinSock::WSAGetLastError;
#[cfg(feature = "tcp")]
use windows_sys::Win32::Networking::WinSock::{
  LPFN_GETACCEPTEXSOCKADDRS, WSAID_GETACCEPTEXSOCKADDRS,
};
#[cfg(feature = "udp")]
use windows_sys::Win32::Networking::WinSock::{
  LPFN_WSARECVMSG, LPFN_WSASENDMSG, LPWSAOVERLAPPED_COMPLETION_ROUTINE, WSAID_WSARECVMSG,
  WSAID_WSASENDMSG, WSAMSG,
};
#[cfg(all(feature = "fs", feature = "tcp"))]
use windows_sys::Win32::{
  Foundation::HANDLE,
  Networking::WinSock::{LPFN_TRANSMITFILE, TRANSMIT_FILE_BUFFERS, WSAID_TRANSMITFILE},
};
#[cfg(any(feature = "tcp", feature = "uds"))]
use windows_sys::{
  Win32::Networking::WinSock::{
    LPFN_ACCEPTEX, LPFN_CONNECTEX, SOCKADDR, WSAID_ACCEPTEX, WSAID_CONNECTEX,
  },
  core::BOOL,
};
use windows_sys::{
  Win32::{
    Networking::WinSock::{
      SIO_GET_EXTENSION_FUNCTION_POINTER, SOCKET, WSAEINVAL, WSAENOPROTOOPT, WSAEOPNOTSUPP,
      WSAIoctl,
    },
    System::IO::OVERLAPPED,
  },
  core::GUID,
};

/// Entry point type of `AcceptEx`.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) type AcceptExFn = unsafe extern "system" fn(
  SOCKET,
  SOCKET,
  *mut c_void,
  u32,
  u32,
  u32,
  *mut u32,
  *mut OVERLAPPED,
) -> BOOL;

/// Entry point type of `GetAcceptExSockaddrs`.
#[cfg(feature = "tcp")]
pub(crate) type GetAcceptExSockaddrsFn = unsafe extern "system" fn(
  *const c_void,
  u32,
  u32,
  u32,
  *mut *mut SOCKADDR,
  *mut i32,
  *mut *mut SOCKADDR,
  *mut i32,
);

/// Entry point type of `ConnectEx`.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) type ConnectExFn = unsafe extern "system" fn(
  SOCKET,
  *const SOCKADDR,
  i32,
  *const c_void,
  u32,
  *mut u32,
  *mut OVERLAPPED,
) -> BOOL;

/// Entry point type of `WSARecvMsg`.
#[cfg(feature = "udp")]
pub(crate) type WsaRecvMsgFn = unsafe extern "system" fn(
  SOCKET,
  *mut WSAMSG,
  *mut u32,
  *mut OVERLAPPED,
  LPWSAOVERLAPPED_COMPLETION_ROUTINE,
) -> i32;

/// Entry point type of `WSASendMsg`.
#[cfg(feature = "udp")]
pub(crate) type WsaSendMsgFn = unsafe extern "system" fn(
  SOCKET,
  *const WSAMSG,
  u32,
  *mut u32,
  *mut OVERLAPPED,
  LPWSAOVERLAPPED_COMPLETION_ROUTINE,
) -> i32;

/// Entry point type of `TransmitFile`.
#[cfg(all(feature = "fs", feature = "tcp"))]
pub(crate) type TransmitFileFn = unsafe extern "system" fn(
  SOCKET,
  HANDLE,
  u32,
  u32,
  *mut OVERLAPPED,
  *const TRANSMIT_FILE_BUFFERS,
  u32,
) -> BOOL;

/// Entry points every loop of this process shares for one address family.
///
/// Each field keeps the raw nullable pointer Winsock returned, so a provider
/// that resolves an extension to null is remembered as absent instead of being
/// queried again.
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
struct WsaExtShared {
  /// `AcceptEx` entry point.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  accept_ex: OnceLock<LPFN_ACCEPTEX>,
  /// `GetAcceptExSockaddrs` entry point.
  #[cfg(feature = "tcp")]
  get_addr_fn: OnceLock<LPFN_GETACCEPTEXSOCKADDRS>,
  /// `ConnectEx` entry point.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  connect_ex: OnceLock<LPFN_CONNECTEX>,
  /// `TransmitFile` entry point.
  #[cfg(all(feature = "fs", feature = "tcp"))]
  transmit_file: OnceLock<LPFN_TRANSMITFILE>,
  /// `WSARecvMsg` entry point.
  #[cfg(feature = "udp")]
  wsa_recv_msg: OnceLock<LPFN_WSARECVMSG>,
  /// `WSASendMsg` entry point.
  #[cfg(feature = "udp")]
  wsa_send_msg: OnceLock<LPFN_WSASENDMSG>,
}

#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
impl WsaExtShared {
  /// An unresolved table.
  const fn new() -> Self {
    Self {
      #[cfg(any(feature = "tcp", feature = "uds"))]
      accept_ex: OnceLock::new(),
      #[cfg(feature = "tcp")]
      get_addr_fn: OnceLock::new(),
      #[cfg(any(feature = "tcp", feature = "uds"))]
      connect_ex: OnceLock::new(),
      #[cfg(all(feature = "fs", feature = "tcp"))]
      transmit_file: OnceLock::new(),
      #[cfg(feature = "udp")]
      wsa_recv_msg: OnceLock::new(),
      #[cfg(feature = "udp")]
      wsa_send_msg: OnceLock::new(),
    }
  }
}

/// Entry points of the IPv4 sockets of this process.
#[cfg(any(feature = "tcp", feature = "udp"))]
static EXT_V4: WsaExtShared = WsaExtShared::new();
/// Entry points of the IPv6 sockets of this process.
#[cfg(any(feature = "tcp", feature = "udp"))]
static EXT_V6: WsaExtShared = WsaExtShared::new();
/// Entry points of the local stream sockets of this process.
#[cfg(feature = "uds")]
static EXT_UNIX: WsaExtShared = WsaExtShared::new();

/// Entry points one loop already asked for.
///
/// A field holds a resolved entry point, including the null answer of a provider
/// that does not offer the extension, or an unsupported reply. Any other failure
/// stays unset, so a later caller of this loop retries the lookup.
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
#[derive(Default)]
struct WsaExtSlot {
  /// `AcceptEx` entry point.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  accept_ex: Option<Result<LPFN_ACCEPTEX, i32>>,
  /// `GetAcceptExSockaddrs` entry point.
  #[cfg(feature = "tcp")]
  get_addr_fn: Option<Result<LPFN_GETACCEPTEXSOCKADDRS, i32>>,
  /// `ConnectEx` entry point.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  connect_ex: Option<Result<LPFN_CONNECTEX, i32>>,
  /// `TransmitFile` entry point.
  #[cfg(all(feature = "fs", feature = "tcp"))]
  transmit_file: Option<Result<LPFN_TRANSMITFILE, i32>>,
  /// `WSARecvMsg` entry point.
  #[cfg(feature = "udp")]
  wsa_recv_msg: Option<Result<LPFN_WSARECVMSG, i32>>,
  /// `WSASendMsg` entry point.
  #[cfg(feature = "udp")]
  wsa_send_msg: Option<Result<LPFN_WSASENDMSG, i32>>,
}

/// Per-loop memo of the process-wide Winsock extension table.
///
/// A lookup costs one synchronous ioctl, so each `(family, extension)` pair is
/// resolved lazily: a non-null entry point is shared by every loop of the
/// process, while this memo also keeps a null answer and an unsupported reply.
/// Other failures stay unset for the next caller to retry. [`Self::query_cnt`]
/// exposes how many entry points this loop resolved,
/// which lets a test prove that a busy loop performs no redundant lookup.
pub(crate) struct WsaExtCache {
  /// Entry points of IPv4 sockets.
  #[cfg(any(feature = "tcp", feature = "udp"))]
  slot_v4: WsaExtSlot,
  /// Entry points of IPv6 sockets.
  #[cfg(any(feature = "tcp", feature = "udp"))]
  slot_v6: WsaExtSlot,
  /// Entry points of local stream sockets.
  #[cfg(feature = "uds")]
  slot_unix: WsaExtSlot,
  /// Entry points this loop resolved.
  query_cnt: u64,
}

impl Default for WsaExtCache {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl WsaExtCache {
  /// Cache with no resolved entry point.
  pub(crate) fn new() -> Self {
    Self {
      #[cfg(any(feature = "tcp", feature = "udp"))]
      slot_v4: WsaExtSlot::default(),
      #[cfg(any(feature = "tcp", feature = "udp"))]
      slot_v6: WsaExtSlot::default(),
      #[cfg(feature = "uds")]
      slot_unix: WsaExtSlot::default(),
      query_cnt: 0,
    }
  }

  /// Entry points this loop resolved.
  #[cfg(feature = "test-support")]
  #[inline]
  pub(crate) fn query_cnt(&self) -> u64 {
    self.query_cnt
  }

  /// Per-loop memo, process-wide table and counter of `domain`.
  #[cfg(any(feature = "tcp", feature = "udp"))]
  fn part(&mut self, domain: Domain) -> (&mut WsaExtSlot, &'static WsaExtShared, &mut u64) {
    let (slot, shared) = match domain {
      Domain::V4 => (&mut self.slot_v4, &EXT_V4),
      Domain::V6 => (&mut self.slot_v6, &EXT_V6),
    };
    (slot, shared, &mut self.query_cnt)
  }

  /// Per-loop memo, process-wide table and counter shared by local streams.
  #[cfg(feature = "uds")]
  fn unix_part(&mut self) -> (&mut WsaExtSlot, &'static WsaExtShared, &mut u64) {
    (&mut self.slot_unix, &EXT_UNIX, &mut self.query_cnt)
  }

  /// Entry points shared by the accept path of `domain`.
  #[cfg(feature = "tcp")]
  pub(crate) fn accept_pair(
    &mut self,
    sock: SOCKET,
    domain: Domain,
  ) -> IoResult<(AcceptExFn, GetAcceptExSockaddrsFn)> {
    let (slot, shared, query_cnt) = self.part(domain);
    let accept = query_ext(
      &mut slot.accept_ex,
      &shared.accept_ex,
      sock,
      &WSAID_ACCEPTEX,
      query_cnt,
    )?
    .ok_or_else(extension_missing)?;
    let get_addr_fn = query_ext(
      &mut slot.get_addr_fn,
      &shared.get_addr_fn,
      sock,
      &WSAID_GETACCEPTEXSOCKADDRS,
      query_cnt,
    )?
    .ok_or_else(extension_missing)?;
    Ok((accept, get_addr_fn))
  }

  /// `ConnectEx` entry point of `domain`.
  #[cfg(feature = "tcp")]
  pub(crate) fn connect_ex(&mut self, sock: SOCKET, domain: Domain) -> IoResult<ConnectExFn> {
    let (slot, shared, query_cnt) = self.part(domain);
    query_ext(
      &mut slot.connect_ex,
      &shared.connect_ex,
      sock,
      &WSAID_CONNECTEX,
      query_cnt,
    )?
    .ok_or_else(extension_missing)
  }

  /// `TransmitFile` entry point of `domain`.
  #[cfg(all(feature = "fs", feature = "tcp"))]
  pub(crate) fn transmit_file(&mut self, sock: SOCKET, domain: Domain) -> IoResult<TransmitFileFn> {
    let (slot, shared, query_cnt) = self.part(domain);
    query_ext(
      &mut slot.transmit_file,
      &shared.transmit_file,
      sock,
      &WSAID_TRANSMITFILE,
      query_cnt,
    )?
    .ok_or_else(extension_missing)
  }

  /// `AcceptEx` entry point shared by the local stream accept path.
  #[cfg(feature = "uds")]
  pub(crate) fn accept_ex_unix(&mut self, sock: SOCKET) -> IoResult<AcceptExFn> {
    let (slot, shared, query_cnt) = self.unix_part();
    query_ext(
      &mut slot.accept_ex,
      &shared.accept_ex,
      sock,
      &WSAID_ACCEPTEX,
      query_cnt,
    )?
    .ok_or_else(extension_missing)
  }

  /// `ConnectEx` entry point shared by the local stream connect path.
  #[cfg(feature = "uds")]
  pub(crate) fn connect_ex_unix(&mut self, sock: SOCKET) -> IoResult<ConnectExFn> {
    let (slot, shared, query_cnt) = self.unix_part();
    query_ext(
      &mut slot.connect_ex,
      &shared.connect_ex,
      sock,
      &WSAID_CONNECTEX,
      query_cnt,
    )?
    .ok_or_else(extension_missing)
  }

  /// `WSARecvMsg` entry point of `domain`.
  #[cfg(feature = "udp")]
  pub(crate) fn wsa_recv_msg(&mut self, sock: SOCKET, domain: Domain) -> IoResult<WsaRecvMsgFn> {
    let (slot, shared, query_cnt) = self.part(domain);
    query_ext(
      &mut slot.wsa_recv_msg,
      &shared.wsa_recv_msg,
      sock,
      &WSAID_WSARECVMSG,
      query_cnt,
    )?
    .ok_or_else(extension_missing)
  }

  /// `WSASendMsg` entry point of `domain`.
  #[cfg(feature = "udp")]
  pub(crate) fn wsa_send_msg(&mut self, sock: SOCKET, domain: Domain) -> IoResult<WsaSendMsgFn> {
    let (slot, shared, query_cnt) = self.part(domain);
    query_ext(
      &mut slot.wsa_send_msg,
      &shared.wsa_send_msg,
      sock,
      &WSAID_WSASENDMSG,
      query_cnt,
    )?
    .ok_or_else(extension_missing)
  }
}

/// Entry point Winsock can report as absent.
///
/// Every extension entry point is an `Option` of a function pointer, so a
/// provider that answers with a null pointer reports the extension as missing.
trait ExtPtr: Copy + 'static {
  /// Whether the provider left this entry unresolved.
  fn absent(self) -> bool;
}

impl<F: Copy + 'static> ExtPtr for Option<F> {
  #[inline]
  fn absent(self) -> bool {
    self.is_none()
  }
}

/// Resolves one extension entry point through the process-wide table.
///
/// `entry` holds the memo of this loop: a missing one asks the shared table,
/// which runs the ioctl only when no loop of this process resolved the pair
/// yet, and increments `query_cnt` once. A provider that answers with a null
/// pointer stays out of the shared table, so one unusual socket cannot disable
/// the extension for every later loop. The shared entry point is used by every
/// socket of this process, which is what Winsock intends while all sockets come
/// from one provider stack.
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
fn query_ext<T: ExtPtr>(
  entry: &mut Option<Result<T, i32>>,
  shared: &'static OnceLock<T>,
  sock: SOCKET,
  guid: &GUID,
  query_cnt: &mut u64,
) -> IoResult<T> {
  if let Some(cached) = *entry {
    return cached.map_err(ext_code_err);
  }
  *query_cnt += 1;
  let resolved = match shared.get() {
    Some(fun) => Ok(*fun),
    None => query_one::<T>(sock, guid).map(|fun| {
      if !fun.absent() {
        let _ = shared.set(fun);
      }
      fun
    }),
  };
  match resolved {
    Ok(fun) => {
      *entry = Some(Ok(fun));
      Ok(fun)
    }
    Err(err) => {
      // Only a provider that lacks the extension is remembered: a transient
      // failure must be retried by the next caller instead of disabling the
      // extension for the life of the loop.
      if ext_unsupported(err) {
        *entry = Some(Err(err));
      }
      Err(ext_code_err(err))
    }
  }
}

/// Whether `code` reports that the provider does not implement the extension.
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
#[inline]
fn ext_unsupported(code: i32) -> bool {
  matches!(code, WSAEINVAL | WSAENOPROTOOPT | WSAEOPNOTSUPP)
}

/// Whether `err` reports that the provider does not implement the extension.
#[cfg(feature = "udp")]
#[inline]
pub(crate) fn ext_unsupported_err(err: &IoError) -> bool {
  err.raw_os_error().is_some_and(ext_unsupported)
}

/// Asks the provider of `sock` for one extension entry point.
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
fn query_one<T: ExtPtr>(sock: SOCKET, guid: &GUID) -> Result<T, i32> {
  let mut fun = MaybeUninit::<T>::uninit();
  let mut got = 0u32;
  // SAFETY: `guid` names one readable `GUID`, `fun` holds one writable
  // pointer-sized slot, and `sock` is a live overlapped socket.
  let res = unsafe {
    WSAIoctl(
      sock,
      SIO_GET_EXTENSION_FUNCTION_POINTER,
      ptr::from_ref(guid).cast::<c_void>(),
      size_of::<GUID>() as u32,
      fun.as_mut_ptr().cast::<c_void>(),
      size_of::<T>() as u32,
      &raw mut got,
      ptr::null_mut(),
      None,
    )
  };
  if res == 0 {
    if got as usize == size_of::<T>() {
      // SAFETY: a successful ioctl wrote exactly one entry point of `T` into
      // the buffer it was given.
      return Ok(unsafe { fun.assume_init() });
    }
    // The ioctl succeeded but wrote the wrong length, so no Winsock error is
    // set; reporting the stale one would mislabel the failure.
    return Err(ERROR_INVALID_DATA as i32);
  }
  // SAFETY: `WSAGetLastError` only reads the per-thread Winsock error slot.
  Err(unsafe { WSAGetLastError() })
}

/// Rebuilds the error a cached Winsock code names.
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
#[inline]
fn ext_code_err(code: i32) -> IoError {
  IoError::from(io::Error::from_raw_os_error(code))
}

/// Error reported when a provider resolves an extension to a null pointer.
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
fn extension_missing() -> IoError {
  IoError::from(io::Error::from_raw_os_error(WSAEINVAL))
}
