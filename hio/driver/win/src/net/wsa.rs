//! One-time Winsock initialization and address-family probing.

use std::{
  io,
  mem::{MaybeUninit, size_of},
  ptr,
  sync::OnceLock,
};

use hio_trait::{Domain, IoError, IoResult};
#[cfg(feature = "uds")]
use windows_sys::Win32::Networking::WinSock::AF_UNIX;
use windows_sys::Win32::Networking::WinSock::{
  ADDRESS_FAMILY, AF_INET, AF_INET6, INVALID_SOCKET, SO_PROTOCOL_INFOW, SOCK_STREAM, SOCKET,
  SOL_SOCKET, WSA_FLAG_NO_HANDLE_INHERIT, WSA_FLAG_OVERLAPPED, WSADATA, WSAPROTOCOL_INFOW,
  WSASocketW, WSAStartup, XP1_IFS_HANDLES, closesocket, getsockopt,
};

/// Winsock version every socket asks for: 2.2.
const WSA_VERSION: u16 = 0x0202;

/// Address families a Winsock handle supports.
pub(super) struct WsaState {
  /// `XP1_IFS_HANDLES` holds for an IPv4 stream socket.
  ifs_v4: bool,
  /// `XP1_IFS_HANDLES` holds for an IPv6 stream socket.
  ifs_v6: bool,
  /// `XP1_IFS_HANDLES` holds for an `AF_UNIX` stream socket.
  #[cfg(feature = "uds")]
  ifs_unix: bool,
}

/// Result of the one-time Winsock initialization.
///
/// A failure keeps its Winsock code so a later call can rebuild the same
/// `IoError` without a second `WSAStartup`.
static WSA_STATE: OnceLock<Result<WsaState, i32>> = OnceLock::new();

/// Initializes Winsock once and reports the cached probe result.
pub(super) fn ensure_wsa_init() -> IoResult<&'static WsaState> {
  match WSA_STATE.get_or_init(init_wsa) {
    Ok(state) => Ok(state),
    Err(code) => Err(IoError::from(io::Error::from_raw_os_error(*code))),
  }
}

/// Starts Winsock and probes every supported address family for IFS handles.
fn init_wsa() -> Result<WsaState, i32> {
  let mut data = WSADATA::default();
  // SAFETY: `data` is one writable `WSADATA`, and `WSA_VERSION` is the 2.2
  // version word the call documents.
  let rc = unsafe { WSAStartup(WSA_VERSION, &raw mut data) };
  if rc != 0 {
    return Err(rc);
  }
  Ok(WsaState {
    ifs_v4: probe_ifs(AF_INET),
    ifs_v6: probe_ifs(AF_INET6),
    #[cfg(feature = "uds")]
    ifs_unix: probe_ifs(AF_UNIX),
  })
}

/// Provider information the kernel reports for `sock`.
pub(super) fn protocol_info(sock: SOCKET) -> Option<WSAPROTOCOL_INFOW> {
  let mut info = MaybeUninit::<WSAPROTOCOL_INFOW>::uninit();
  let mut len = size_of::<WSAPROTOCOL_INFOW>() as i32;
  // SAFETY: `info` names one writable provider record of the reported capacity
  // and `sock` is a live socket.
  let res = unsafe {
    getsockopt(
      sock,
      SOL_SOCKET,
      SO_PROTOCOL_INFOW,
      info.as_mut_ptr().cast::<u8>(),
      &raw mut len,
    )
  };
  if res != 0 {
    return None;
  }
  // SAFETY: a successful `getsockopt` initialized the whole record.
  Some(unsafe { info.assume_init() })
}

/// Whether a dummy stream socket of `family` reports `XP1_IFS_HANDLES`.
///
/// The flag lives in the provider information of the socket itself, so a probe
/// socket is opened and closed rather than guessed from the Windows version.
fn probe_ifs(family: ADDRESS_FAMILY) -> bool {
  let sock = open_raw_socket(family, SOCK_STREAM, 0);
  if sock == INVALID_SOCKET {
    return false;
  }
  let info = protocol_info(sock);
  // SAFETY: `sock` was opened by this function and no other owner holds it.
  unsafe { closesocket(sock) };
  info.is_some_and(|info| (info.dwServiceFlags1 & XP1_IFS_HANDLES) != 0)
}

/// Whether a handle of `domain` may skip a completion posted on inline success.
pub(crate) fn is_ifs_supported(domain: Domain) -> bool {
  match ensure_wsa_init() {
    Ok(state) => match domain {
      Domain::V4 => state.ifs_v4,
      Domain::V6 => state.ifs_v6,
    },
    Err(_) => false,
  }
}

/// Whether an `AF_UNIX` handle may skip a completion posted on inline success.
#[cfg(feature = "uds")]
pub(crate) fn is_ifs_unix() -> bool {
  ensure_wsa_init().is_ok_and(|state| state.ifs_unix)
}

/// Opens one overlapped, non-inheritable socket.
///
/// The returned value is a raw socket on purpose: the caller decides whether it
/// becomes an [`crate::net::UnboundSock`] or a probe that is closed right away.
pub(crate) fn open_raw_socket(family: ADDRESS_FAMILY, kind: i32, protocol: i32) -> SOCKET {
  // SAFETY: every argument is a plain value; a successful call returns a fresh
  // socket that no other owner holds, and the flags keep it overlapped and out
  // of any child process.
  unsafe {
    WSASocketW(
      i32::from(family),
      kind,
      protocol,
      ptr::null(),
      0,
      WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT,
    )
  }
}

/// Kernel value of one address family.
#[inline]
pub(crate) fn family_of(domain: Domain) -> ADDRESS_FAMILY {
  match domain {
    Domain::V4 => AF_INET,
    Domain::V6 => AF_INET6,
  }
}
