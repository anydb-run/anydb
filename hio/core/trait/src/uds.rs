//! Local stream contract: Unix domain sockets behind a portable path address.
//!
//! One interface covers every system that offers local stream sockets. The
//! address is always a [`PathView`], so no descriptor type, address structure or
//! platform constant leaks into a caller: a backend that cannot serve a path
//! returns an [`IoResult`] instead of forcing a compile-time gate on the caller.
//!
//! The handles reuse [`NetDriver`] types. Binding and listening belong to this
//! trait because they only make sense for a local stream, while accepting hands
//! out the same unbound handle a remote accept uses.

use alloc::vec::Vec;
use core::future::Future;

use crate::{
  BufResult, ErrorKind, IoBuf, IoBufMut, IoError, IoResult, NetDriver, PathView, Shutdown,
};

/// Local stream operations layered on top of [`NetDriver`].
///
/// The asynchronous methods carry no `Send` bound, matching the rest of the
/// contract: a single-core driver keeps its completion state on its own thread.
pub trait UdsDriver: NetDriver {
  /// Creates and binds a listening handle at `path`.
  ///
  /// The handle is already owned by the driver, so a caller can listen on it
  /// without a separate adoption step. The backend is responsible for removing
  /// a stale entry at `path` when its platform requires that before binding.
  fn uds_bind(&self, path: PathView<'_>) -> IoResult<Self::Sock>;

  /// Starts listening on a handle produced by [`UdsDriver::uds_bind`].
  fn uds_listen(&self, sock: &Self::Sock, backlog: i32) -> IoResult<()>;

  /// Waits for one incoming connection on `listener`.
  ///
  /// The accepted handle is still unregistered and is adopted later through
  /// [`NetDriver::sock_adopt`], exactly like a remote stream accept.
  fn uds_accept_unbound<'a>(
    &'a self,
    listener: &'a Self::Sock,
  ) -> impl Future<Output = IoResult<Self::UnboundSock>> + use<'a, Self>;

  /// Connects to the local endpoint at `path`.
  ///
  /// `path` has its own lifetime, distinct from the driver borrow, so a caller
  /// may build the path in a short-lived local without extending the driver
  /// borrow to match it.
  fn uds_connect<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<Self::Sock>> + use<'a, 'b, Self>;

  /// Receives into `buf`, returning how many bytes arrived.
  fn uds_recv<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;

  /// Sends `buf`.
  fn uds_send<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;

  /// Half-closes or fully closes `sock`.
  fn uds_shutdown<'a>(
    &'a self,
    sock: &'a Self::Sock,
    how: Shutdown,
  ) -> impl Future<Output = IoResult<()>> + use<'a, Self>;

  /// Waits until `sock` is readable or reached end of stream.
  ///
  /// The wait never consumes a byte, so a caller may keep buffered payload and
  /// only ask when its own buffer runs dry. A backend that cannot observe
  /// readiness reports [`ErrorKind::Unsupported`].
  #[inline]
  fn uds_readable<'a>(
    &'a self,
    sock: &'a Self::Sock,
  ) -> impl Future<Output = IoResult<()>> + use<'a, Self> {
    let _ = sock;
    async move { Err(IoError::new(ErrorKind::Unsupported)) }
  }
}

/// Largest handle list one `SCM_RIGHTS` message or handle-passing frame carries.
pub const MAX_PASS_FD: usize = 64;

/// Atomic multi-handle passing layered onto [`UdsDriver`].
///
/// Transports OS handles atomically with one message payload: `SCM_RIGHTS` on
/// Unix and a pulled `DuplicateHandle` on Windows.
///
/// The two backends differ in when a handle changes ownership. Unix installs
/// the descriptors in the receiver during the receive call. Windows cannot: the
/// receiver resolves each name written in the frame inside the *sender's*
/// handle table, so the transfer completes only once the receiver has
/// duplicated it. A sender must therefore keep every source handle open until
/// the peer reports the frame received at the application layer; closing one
/// earlier makes the peer reject the frame instead of receiving the object.
pub trait UdsHandlePassDriver: UdsDriver {
  /// Native handle type transferred across the local stream.
  type RawHandle: Copy;

  /// Sends `buf` together with all handles in `handle_li` within one message.
  ///
  /// On Windows the frame carries the caller's own handle values and the peer
  /// duplicates them out of this process, so the handles must stay open until
  /// the peer acknowledges the frame; see [`UdsHandlePassDriver`].
  ///
  /// Errors or cancellations must not close handles still owned by the caller.
  ///
  /// `handle_li` carries its own lifetime, distinct from the driver borrow, so
  /// a caller may build the handle list in a short-lived local.
  fn uds_send_with_handle<'a, 'b, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    handle_li: &'b [Self::RawHandle],
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, 'b, Self, B>;

  /// Receives payload bytes into `buf` and appends the transferred handles to
  /// `out_handle_li`.
  ///
  /// Every appended handle is freshly installed in this process by the kernel:
  /// duplicated out of the peer's handle table on Windows, received through
  /// `SCM_RIGHTS` on Unix. A frame naming a handle this side cannot obtain is
  /// rejected as `InvalidData` and appends nothing, so a peer can never reach a
  /// handle it does not already own.
  ///
  /// Truncated control messages must close partial kernel handles cleanly to
  /// prevent descriptor leaks.
  ///
  /// `out_handle_li` carries its own lifetime, distinct from the driver borrow.
  fn uds_recv_with_handle<'a, 'b, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    out_handle_li: &'b mut Vec<Self::RawHandle>,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, 'b, Self, B>;
}
