#![cfg(all(target_os = "windows", any(feature = "tcp", feature = "uds")))]

//! Shared `AcceptEx` submission for remote and local stream accepts.

use std::{
  cell::RefCell,
  ffi::c_void,
  mem::size_of,
  os::windows::io::{AsRawSocket, OwnedSocket},
  rc::Rc,
};

use hio_trait::IoResult;
use windows_sys::Win32::Networking::WinSock::{SOCKADDR_STORAGE, SOCKET};

use super::{
  SockAddrBuf, WinSock, await_sock_call, set_nonblocking, sock_outcome_bool, update_accept_context,
  update_connect_context,
};
use crate::{
  iocp::WinDriver,
  net::ext::{AcceptExFn, ConnectExFn},
  op_pool::{OpCell, OpPool},
};

/// Bytes `AcceptEx` reserves for one reported address.
///
/// MSDN requires at least `sizeof(sockaddr) + 16` per side: a provider may
/// write an address longer than the base `SOCKADDR_STORAGE`, and a slot sized
/// to the bare storage record would overflow the heap on such a provider.
pub(crate) const ADDR_PER_SIDE: usize = size_of::<SOCKADDR_STORAGE>() + 16;

/// Bytes `AcceptEx` writes its two addresses into: one padded slot per side.
pub(crate) const ACCEPT_BUF_SIZE: usize = 2 * ADDR_PER_SIDE;

/// Address storage `AcceptEx` fills with the local and the remote address.
pub(crate) type AcceptBuf = [u8; ACCEPT_BUF_SIZE];

/// Address storage and byte count of one pending accept.
///
/// `AcceptEx` writes both the addresses and the byte count until the completion
/// arrives, so they share one pooled cell whose address never moves.
#[repr(C)]
pub(crate) struct AcceptKernel {
  /// Address storage the kernel fills.
  pub(crate) buf: AcceptBuf,
  /// Byte count the call reports.
  got: u32,
}

/// Destination address and byte count of one pending connect.
#[repr(C)]
pub(crate) struct ConnectKernel {
  /// Destination address the kernel reads.
  addr: SockAddrBuf,
  /// Byte count the call reports.
  sent: u32,
}

thread_local! {
  /// Reusable address storage for a pending accept.
  ///
  /// `AcceptEx` writes into the buffer asynchronously, so it must outlive the
  /// future that submitted the call, including a cancelled one. A pooled cell
  /// keeps that address stable without a per-connection allocation.
  pub(crate) static ACCEPT_POOL: Rc<RefCell<OpPool<AcceptKernel>>> =
    Rc::new(RefCell::new(OpPool::new()));
  /// Reusable destination address for a pending connect.
  ///
  /// `ConnectEx` keeps reading the sockaddr until the completion arrives, so it
  /// must outlive the future that submitted the call, including a cancelled one.
  pub(crate) static CONNECT_POOL: Rc<RefCell<OpPool<ConnectKernel>>> =
    Rc::new(RefCell::new(OpPool::new()));
}

/// Submits one `ConnectEx` with an address that outlives a cancellation.
///
/// The pooled cell and the payload travel together, so a dropped future keeps
/// the destination address alive until the completion that follows `CancelIoEx`
/// releases them. `update_connect_context` runs only after a fulfilled connect,
/// matching the Winsock contract it depends on.
pub(crate) struct ConnectParam {
  /// Destination address the kernel reads until the completion arrives.
  pub(crate) addr: SockAddrBuf,
  /// First payload bytes offered on the handshake, kept alive by the payload.
  pub(crate) send_ptr: *const u8,
  /// Readable bytes at [`ConnectParam::send_ptr`].
  pub(crate) len: u32,
}

pub(crate) async fn connect_overlapped_addr<P: 'static>(
  driver: &WinDriver,
  sock: &WinSock,
  raw: SOCKET,
  connect_fn: ConnectExFn,
  param: ConnectParam,
  payload: P,
) -> (IoResult<usize>, P) {
  let ConnectParam {
    addr,
    send_ptr,
    len,
  } = param;
  let addr_len = addr.len();
  let cell = OpPool::lend(&CONNECT_POOL, ConnectKernel { addr, sent: 0 });
  let base = cell.ptr();
  let (key, ov) = driver.alloc_slot();
  // SAFETY: `cell` owns the destination address and reports its exact length,
  // `send_ptr` names `len` readable bytes kept alive by `payload`, and `ov` is
  // the inline overlay of the slot just allocated. The byte count lives in the
  // pooled cell, so a cancelled connect never writes into its frame.
  let res = unsafe {
    connect_fn(
      raw,
      (*base).addr.as_ptr(),
      addr_len,
      send_ptr.cast::<c_void>(),
      len,
      &raw mut (*base).sent,
      ov,
    )
  };
  // SAFETY: `base` still addresses the live pooled state the call filled.
  let sent = unsafe { (*base).sent };
  let (res, (cell, payload)) = await_sock_call(
    driver,
    sock,
    key,
    sock_outcome_bool(res, sent),
    (cell, payload),
  )
  .await;
  drop(cell);
  if res.is_ok()
    && let Err(err) = update_connect_context(raw)
  {
    return (Err(err), payload);
  }
  (res, payload)
}

/// Submits one `AcceptEx` and updates the accepted socket's context.
///
/// The returned cell still owns the two address slots the kernel filled, so a
/// caller that reports the peer address decodes it before dropping the cell.
pub(crate) async fn accept_overlapped(
  driver: &WinDriver,
  listener_raw: SOCKET,
  listener: &WinSock,
  accept: AcceptExFn,
  accept_sock: OwnedSocket,
) -> IoResult<(OpCell<AcceptKernel>, OwnedSocket)> {
  let accept_raw = accept_sock.as_raw_socket() as SOCKET;
  let cell = OpPool::lend(
    &ACCEPT_POOL,
    AcceptKernel {
      buf: [0u8; ACCEPT_BUF_SIZE],
      got: 0,
    },
  );
  let base = cell.ptr();
  // SAFETY: `base` addresses the live pooled state for the whole submission.
  let buf_ptr = unsafe { &raw mut (*base).buf }.cast::<c_void>();
  let (key, ov) = driver.alloc_slot();
  // The slot count bounds what the kernel may write; the lengths
  // `GetAcceptExSockaddrs` reports stay the kernel's own numbers.
  let addr_len = ADDR_PER_SIDE as u32;
  // SAFETY: `buf_ptr` names one whole address per side of the pooled cell,
  // `accept_raw` is a live unassociated socket, and `ov` is the inline overlay
  // of the slot; the cell and the socket travel with the payload, so a
  // cancellation never frees them before the kernel is done. The byte count
  // lives in the pooled cell, so a cancelled accept never writes into its frame.
  let res = unsafe {
    accept(
      listener_raw,
      accept_raw,
      buf_ptr,
      0,
      addr_len,
      addr_len,
      &raw mut (*base).got,
      ov,
    )
  };
  // SAFETY: `base` still addresses the live pooled state the call filled.
  let got = unsafe { (*base).got };
  let (res, (cell, accept_sock)) = await_sock_call(
    driver,
    listener,
    key,
    sock_outcome_bool(res, got),
    (cell, accept_sock),
  )
  .await;
  res?;
  // The listener is still alive here, which is what the context update needs:
  // it copies the listening socket handle into the accepted one.
  update_accept_context(accept_raw, listener_raw)?;
  set_nonblocking(accept_raw)?;
  Ok((cell, accept_sock))
}
