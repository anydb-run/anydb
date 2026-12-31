//! Socket handles and their address families.

use std::{
  cell::{Cell, RefCell},
  marker::PhantomData,
  os::windows::io::{AsRawSocket, AsSocket, BorrowedSocket, OwnedSocket, RawSocket},
  ptr::{self, eq},
  rc::{Rc, Weak},
};

#[cfg(feature = "tcp")]
use hio_trait::AsKtlsFd;
use hio_trait::{Domain, SockType};
use windows_sys::Win32::{
  Foundation::HANDLE,
  Networking::WinSock::{INVALID_SOCKET, SOCKET},
  System::IO::CancelIoEx,
};

use super::wsa::is_ifs_supported;
#[cfg(feature = "uds")]
use super::wsa::is_ifs_unix;
use crate::iocp::DriverInner;

/// Address family a socket handle was opened with.
#[derive(Clone, Copy)]
pub(crate) enum SockFamily {
  /// IPv4 or IPv6.
  Inet(Domain),
  /// Local stream socket with an `AF_UNIX` address.
  #[cfg(feature = "uds")]
  Unix,
}

impl SockFamily {
  /// Family this handle reports to the portable layers.
  ///
  /// A local stream socket reports [`Domain::V4`] because the contract has no
  /// local variant; the true family only matters while the handle is adopted,
  /// which happens before a [`WinSock`] exists.
  #[inline]
  pub(super) fn domain(self) -> Domain {
    match self {
      Self::Inet(domain) => domain,
      #[cfg(feature = "uds")]
      Self::Unix => Domain::V4,
    }
  }
}

/// Whether the kernel may skip a completion for an inline success on `family`.
pub(super) fn ifs_supported(family: SockFamily) -> bool {
  match family {
    SockFamily::Inet(domain) => is_ifs_supported(domain),
    #[cfg(feature = "uds")]
    SockFamily::Unix => is_ifs_unix(),
  }
}

/// Configured socket that no loop owns yet.
///
/// The handle carries linear ownership and is `Send`, so it moves by value to
/// the core that adopts it, including across a thread boundary after an unbound
/// accept. Dropping it only closes the descriptor.
pub struct UnboundSock {
  /// Descriptor opened and configured by [`NetDriver::sock_open`].
  pub(super) sock: OwnedSocket,
  /// Family the descriptor was opened with.
  pub(super) family: SockFamily,
  /// Transport kind the descriptor was opened with.
  pub(super) sock_type: SockType,
}

impl UnboundSock {
  /// Wraps a descriptor an accept opened, before any loop owns it.
  #[cfg(feature = "tcp")]
  #[inline]
  pub(crate) fn from_raw(sock: OwnedSocket, domain: Domain, sock_type: SockType) -> Self {
    Self {
      sock,
      family: SockFamily::Inet(domain),
      sock_type,
    }
  }

  /// Wraps a local stream descriptor an accept or a connect opened.
  #[cfg(feature = "uds")]
  #[inline]
  pub(crate) fn unbound_unix(sock: OwnedSocket) -> Self {
    Self {
      sock,
      family: SockFamily::Unix,
      sock_type: SockType::Stream,
    }
  }

  /// Address family of this socket.
  #[inline]
  pub fn domain(&self) -> Domain {
    self.family.domain()
  }

  /// Transport kind of this socket.
  #[inline]
  pub fn sock_type(&self) -> SockType {
    self.sock_type
  }
}

impl AsRawSocket for UnboundSock {
  #[inline]
  fn as_raw_socket(&self) -> RawSocket {
    self.sock.as_raw_socket()
  }
}

impl AsSocket for UnboundSock {
  #[inline]
  fn as_socket(&self) -> BorrowedSocket<'_> {
    self.sock.as_socket()
  }
}

/// Socket handle adopted by one loop.
///
/// The value is `!Send` because it holds a weak reference to the loop state
/// that owns its completion port; it lives and dies on that loop's thread. A
/// handle whose every operation can complete inline still belongs to the port,
/// so [`WinSock::skip_iocp_on_success`] only decides whether an inline success
/// also enqueues a completion record.
pub struct WinSock {
  /// Descriptor the loop owns, taken away during a close.
  pub(super) sock: Option<OwnedSocket>,
  /// Family the socket was opened with.
  pub(super) family: SockFamily,
  /// Transport kind the socket was opened with.
  pub(super) sock_type: SockType,
  /// Whether an inline success skips the completion record.
  pub(super) skip_iocp: bool,
  /// Whether the socket has a bound local address.
  pub(super) bound: Cell<bool>,
  /// Cached result of the send-side segmentation-offload probe.
  #[cfg(feature = "udp")]
  pub(super) uso_ok: Cell<Option<bool>>,
  /// Loop that owns this handle.
  pub(super) owner: Weak<RefCell<DriverInner>>,
  /// Marks the value as neither `Send` nor `Sync`.
  pub(super) _not_send: PhantomData<*mut ()>,
}

impl WinSock {
  /// Raw socket, or `INVALID_SOCKET` once a close took ownership.
  #[inline]
  pub fn raw_socket(&self) -> SOCKET {
    self
      .sock
      .as_ref()
      .map_or(INVALID_SOCKET, |sock| sock.as_raw_socket() as SOCKET)
  }

  /// Handle of the socket, or null once a close took ownership.
  ///
  /// Winsock uses the socket value itself as the kernel handle for overlapped
  /// operations and cancellation.
  #[inline]
  pub fn raw_handle(&self) -> HANDLE {
    let raw = self.raw_socket();
    if raw == INVALID_SOCKET {
      ptr::null_mut()
    } else {
      raw as HANDLE
    }
  }

  /// Address family of this socket.
  #[inline]
  pub fn domain(&self) -> Domain {
    self.family.domain()
  }

  /// Transport kind of this socket.
  #[inline]
  pub fn sock_type(&self) -> SockType {
    self.sock_type
  }

  /// Whether an inline success skips the completion record.
  #[inline]
  pub fn skip_iocp_on_success(&self) -> bool {
    self.skip_iocp
  }

  /// Whether the socket has a bound local address.
  #[inline]
  pub fn is_bound(&self) -> bool {
    self.bound.get()
  }

  /// Records that the socket now has a bound local address.
  #[inline]
  pub(crate) fn mark_bound(&self) {
    self.bound.set(true);
  }

  /// Result of the send-side segmentation-offload probe, when it already ran.
  #[cfg(feature = "udp")]
  #[inline]
  pub(crate) fn cached_uso(&self) -> Option<bool> {
    self.uso_ok.get()
  }

  /// Remembers the result of the send-side segmentation-offload probe.
  #[cfg(feature = "udp")]
  #[inline]
  pub(crate) fn set_cached_uso(&self, ok: bool) {
    self.uso_ok.set(Some(ok));
  }

  /// Whether this handle was adopted by `inner`.
  #[inline]
  pub(crate) fn belongs_to(&self, inner: &Rc<RefCell<DriverInner>>) -> bool {
    eq(self.owner.as_ptr(), Rc::as_ptr(inner))
  }

  /// Weak reference to the loop that owns this socket handle.
  #[cfg(feature = "idle")]
  #[inline]
  pub(crate) fn owner(&self) -> &Weak<RefCell<DriverInner>> {
    &self.owner
  }
}

impl AsRawSocket for WinSock {
  #[inline]
  fn as_raw_socket(&self) -> RawSocket {
    self
      .sock
      .as_ref()
      .map_or(INVALID_SOCKET as RawSocket, AsRawSocket::as_raw_socket)
  }
}

#[cfg(feature = "tcp")]
impl AsKtlsFd for WinSock {}

impl Drop for WinSock {
  fn drop(&mut self) {
    let Some(sock) = self.sock.take() else {
      return;
    };
    let handle = sock.as_raw_socket() as HANDLE;
    // SAFETY: `handle` is the live socket this value owns, and cancelling with
    // a null overlapped pointer asks the kernel to cancel every operation of
    // the handle. The socket stays open until the owned descriptor drops below,
    // so the cancellations have a live target.
    unsafe { CancelIoEx(handle, ptr::null()) };
  }
}
