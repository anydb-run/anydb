//! USO/URO probing and socket-option helpers.

use std::mem::size_of;

use hio_trait::{IoError, IoResult};
use windows_sys::Win32::{
  Foundation::{ERROR_INVALID_PARAMETER, ERROR_NOT_SUPPORTED},
  Networking::WinSock::{
    IPPROTO_UDP, SOCKET, UDP_SEND_MSG_SIZE, WSAEINVAL, WSAENOPROTOOPT, WSAEOPNOTSUPP, getsockopt,
  },
};

use crate::net::wsa_last_error;

/// Whether `err` reports that the provider rejected the segmentation offload.
///
/// The check covers both Winsock synchronous codes (`WSAEINVAL`,
/// `WSAENOPROTOOPT`, `WSAEOPNOTSUPP`) and the Win32 completion codes an IOCP
/// reports for the same rejection (`ERROR_INVALID_PARAMETER`,
/// `ERROR_NOT_SUPPORTED`).
pub(super) fn is_gso_err(err: &IoError) -> bool {
  matches!(
    err.raw_os_error(),
    Some(code)
      if code == WSAEINVAL
        || code == WSAENOPROTOOPT
        || code == WSAEOPNOTSUPP
        || code == ERROR_INVALID_PARAMETER as i32
        || code == ERROR_NOT_SUPPORTED as i32
  )
}

/// Reads one `u32` socket option of `sock`.
pub(super) fn get_sock_opt_u32(sock: SOCKET, level: i32, opt: i32) -> IoResult<u32> {
  let mut val = 0u32;
  let mut len = size_of::<u32>() as i32;
  // SAFETY: `val` is one writable `u32` of the stated length, and `sock` is a
  // live datagram socket this loop owns.
  let res = unsafe { getsockopt(sock, level, opt, (&raw mut val).cast::<u8>(), &raw mut len) };
  if res != 0 {
    Err(wsa_last_error())
  } else {
    Ok(val)
  }
}

/// Whether `sock` accepts a send-side segment size.
///
/// Reading the option back succeeds exactly when the provider implements USO,
/// so this is the cheapest support probe Windows offers.
pub(super) fn uso_supported(sock: SOCKET) -> bool {
  get_sock_opt_u32(sock, IPPROTO_UDP, UDP_SEND_MSG_SIZE).is_ok()
}

/// Treats a socket option the provider does not implement as a no-op.
///
/// The tuning methods describe capabilities a backend may accept and then
/// ignore, so a provider without the option keeps its current behaviour. Every
/// other failure, including a foreign or closed handle, still reaches the
/// caller unchanged.
pub(super) fn ignore_opt_unsupported(res: IoResult<()>) -> IoResult<()> {
  match res {
    Err(err)
      if matches!(
        err.raw_os_error(),
        Some(WSAENOPROTOOPT | WSAEINVAL | WSAEOPNOTSUPP)
      ) =>
    {
      Ok(())
    }
    other => other,
  }
}
