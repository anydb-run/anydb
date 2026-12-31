//! Overlapped stream operations shared by the protocol modules.

#[cfg(any(feature = "tcp", feature = "uds"))]
use std::{cell::RefCell, mem::size_of, ptr, rc::Rc};

use hio_slab::SlotKey;
use hio_trait::{BufResult, IoResult};
#[cfg(any(feature = "tcp", feature = "uds"))]
use hio_trait::{IoBuf, IoBufMut, Shutdown};
use windows_sys::Win32::Foundation::HANDLE;
#[cfg(any(feature = "udp", feature = "uds"))]
use windows_sys::Win32::Networking::WinSock::connect;
#[cfg(any(feature = "tcp", feature = "uds"))]
use windows_sys::Win32::Networking::WinSock::{
  SD_BOTH, SD_RECEIVE, SD_SEND, SO_UPDATE_ACCEPT_CONTEXT, SO_UPDATE_CONNECT_CONTEXT, SOL_SOCKET,
  WSABUF, WSARecv, WSASend, listen, setsockopt, shutdown,
};
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
use windows_sys::Win32::Networking::WinSock::{SOCKADDR, SOCKET, bind};
#[cfg(any(feature = "net", feature = "tcp", feature = "uds"))]
use windows_sys::Win32::System::IO::OVERLAPPED;

#[cfg(any(feature = "tcp", feature = "uds"))]
use super::err::sock_target;
use super::{err::wsa_last_error, normalize_sock_err, sock::WinSock};
use crate::iocp::{CancelTarget, OvState, OverlappedFuture, WinDriver, submit_ov_state};
#[cfg(any(feature = "tcp", feature = "uds"))]
use crate::op_pool::OpPool;
#[cfg(any(feature = "tcp", feature = "uds"))]
use crate::raw_guard::{IoBufOwner, guard_new, guard_restore};

/// Builds the state of one submitted socket operation.
///
/// A socket layer reports a failure in Win32 terms while the same condition on
/// a synchronous Winsock call surfaces as a `WSAE*` code, so the error is
/// normalized before the shared builder decides whether the slot is still owned
/// by the kernel.
#[inline]
pub(crate) fn submit_sock_state(
  driver: &WinDriver,
  key: SlotKey,
  outcome: IoResult<usize>,
  skip_iocp: bool,
) -> OvState {
  submit_ov_state(driver, key, outcome.map_err(normalize_sock_err), skip_iocp)
}

/// Normalizes a Winsock call that reports success as `res == 0`.
#[inline]
pub(crate) fn sock_outcome(res: i32, got: u32) -> IoResult<usize> {
  if res == 0 {
    Ok(got as usize)
  } else {
    Err(wsa_last_error())
  }
}

/// Binds `raw` to the `len` address bytes at `sa`.
///
/// The failure is normalized like every other socket step, so a synchronous
/// bind reports the same [`ErrorKind`](hio_trait::ErrorKind) on every protocol.
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
#[inline]
pub(crate) fn bind_addr(raw: SOCKET, sa: *const SOCKADDR, len: i32) -> IoResult<()> {
  // SAFETY: `sa` names `len` address bytes owned by the caller, and `raw` is a
  // live socket descriptor the caller owns.
  let res = unsafe { bind(raw, sa, len) };
  if res != 0 {
    Err(normalize_sock_err(wsa_last_error()))
  } else {
    Ok(())
  }
}

/// Connects `raw` to the `len` address bytes at `sa`.
#[cfg(any(feature = "udp", feature = "uds"))]
#[inline]
pub(crate) fn connect_addr(raw: SOCKET, sa: *const SOCKADDR, len: i32) -> IoResult<()> {
  // SAFETY: `sa` names `len` address bytes owned by the caller, and `raw` is a
  // live socket descriptor the caller owns.
  let res = unsafe { connect(raw, sa, len) };
  if res != 0 {
    Err(normalize_sock_err(wsa_last_error()))
  } else {
    Ok(())
  }
}

/// Normalizes an extension call that reports success as `res != 0`.
#[cfg(any(feature = "tcp", feature = "uds"))]
///
/// `AcceptEx`, `ConnectEx` and `TransmitFile` report their result in the
/// byte-count out-parameter, so the success test is inverted.
#[inline]
pub(crate) fn sock_outcome_bool(res: i32, got: u32) -> IoResult<usize> {
  if res != 0 {
    Ok(got as usize)
  } else {
    Err(wsa_last_error())
  }
}

/// Submits one socket call and awaits its completion.
///
/// The skip-completion mode is read from the socket, so a caller cannot forget
/// it, and the cancellation target is the socket handle.
pub(crate) async fn await_sock_call<P: 'static>(
  driver: &WinDriver,
  sock: &WinSock,
  key: SlotKey,
  outcome: IoResult<usize>,
  payload: P,
) -> BufResult<usize, P> {
  let state = submit_sock_state(driver, key, outcome, sock.skip_iocp_on_success());
  await_sock_ov(driver, sock.raw_handle(), state, payload).await
}

/// Awaits one submitted socket operation and hands its payload back.
///
/// The cancellation target is the socket handle, so an early drop cancels the
/// overlapped call with `CancelIoEx` before the payload is released.
pub(crate) async fn await_sock_ov<P: 'static>(
  driver: &WinDriver,
  handle: HANDLE,
  state: OvState,
  payload: P,
) -> BufResult<usize, P> {
  let (res, payload) =
    OverlappedFuture::new(driver, CancelTarget::Overlapped(handle), state, payload).await;
  (res.map_err(normalize_sock_err), payload)
}

/// Starts listening on `sock` with `backlog` queued connections.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) fn stream_listen(driver: &WinDriver, sock: &WinSock, backlog: i32) -> IoResult<()> {
  let raw = sock_target(driver, sock)?;
  // SAFETY: `raw` is a live socket descriptor this loop owns.
  let res = unsafe { listen(raw, backlog) };
  if res != 0 {
    Err(wsa_last_error())
  } else {
    Ok(())
  }
}

/// Half-closes or fully closes `sock`.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) fn stream_shutdown(driver: &WinDriver, sock: &WinSock, how: Shutdown) -> IoResult<()> {
  let raw = sock_target(driver, sock)?;
  let code = match how {
    Shutdown::Read => SD_RECEIVE,
    Shutdown::Write => SD_SEND,
    Shutdown::Both => SD_BOTH,
  };
  // SAFETY: `raw` is a live socket descriptor this loop owns.
  let res = unsafe { shutdown(raw, code) };
  if res != 0 {
    Err(normalize_sock_err(wsa_last_error()))
  } else {
    Ok(())
  }
}

/// Returns the slot-stable flag word of an overlapped socket receive.
///
/// `WSARecv` writes the completed flags into a caller word that must stay valid
/// until the operation completes, including after its future was cancelled. A
/// socket bound to the completion port never uses the `hEvent` field of its
/// overlay, so the word lives inside the in-flight slot and no per-receive
/// storage is allocated.
#[cfg(any(feature = "net", feature = "tcp", feature = "udp", feature = "uds"))]
#[inline]
pub(crate) fn recv_flag_ptr(ov: *mut OVERLAPPED) -> *mut u32 {
  // SAFETY: `ov` addresses the live inline overlay of a slot allocated for this
  // receive, and the completion-port association makes `hEvent` unused.
  unsafe { (&raw mut (*ov).hEvent).cast::<u32>() }
}

/// Zero-length descriptor handed to the readiness probe.
///
/// The probe may stay pending past the frame that submitted it, and Winsock
/// keeps reading the entry until the completion, so the descriptor has a static
/// address instead of a stack lifetime.
#[cfg(any(feature = "tcp", feature = "uds"))]
#[repr(transparent)]
struct SyncWsaBuf(WSABUF);

// SAFETY: the descriptor is never mutated after initialization and a zero
// length entry never addresses memory.
#[cfg(any(feature = "tcp", feature = "uds"))]
unsafe impl Sync for SyncWsaBuf {}

/// Read-only zero-length descriptor of the readiness probe.
#[cfg(any(feature = "tcp", feature = "uds"))]
static ZERO_WSABUF: SyncWsaBuf = SyncWsaBuf(WSABUF {
  len: 0,
  buf: ptr::null_mut(),
});

/// Submits one zero-byte `WSARecv` under `kind`.
///
/// A single zero-length entry is deliberate: `dwBufferCount = 0` is rejected
/// with `WSAEFAULT`, while one entry is accepted and pins no non-paged page.
/// The byte count is omitted because an overlapped call reports it through the
/// completion instead, which keeps the probe frame-free.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) fn submit_zero_recv(driver: &WinDriver, sock: &WinSock, raw: SOCKET) -> OvState {
  let (key, ov) = driver.alloc_slot();
  // SAFETY: `raw` is a live Winsock handle, the static descriptor has length
  // zero so its null address is never dereferenced, and `ov` is the inline
  // overlay of the allocated slot.
  let res = unsafe {
    WSARecv(
      raw,
      &raw const ZERO_WSABUF.0,
      1,
      ptr::null_mut(),
      recv_flag_ptr(ov),
      ov,
      None,
    )
  };
  submit_sock_state(
    driver,
    key,
    sock_outcome(res, 0),
    sock.skip_iocp_on_success(),
  )
}

/// Kernel descriptors of one pending stream operation.
///
/// Winsock keeps reading the entry and writing the byte count until the
/// completion, including after the submitting future was cancelled, so both
/// live in a pooled cell whose address never moves.
#[cfg(any(feature = "tcp", feature = "uds"))]
struct StreamKernel {
  /// Entry the call reads.
  wsabuf: WSABUF,
  /// Byte count the call writes on completion.
  got: u32,
}

#[cfg(any(feature = "tcp", feature = "uds"))]
thread_local! {
  /// Reusable cells for a pending stream receive or send.
  static STREAM_POOL: Rc<RefCell<OpPool<StreamKernel>>> = Rc::new(RefCell::new(OpPool::new()));
}

/// Receives into `buf` on `sock` with one overlapped `WSARecv`.
///
/// The buffer travels with the future, so a cancellation keeps the storage the
/// kernel was offered alive until the completion that releases it.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) async fn stream_recv<B: IoBufMut>(
  driver: &WinDriver,
  sock: &WinSock,
  buf: B,
) -> BufResult<usize, B> {
  let raw = match sock_target(driver, sock) {
    Ok(raw) => raw,
    Err(err) => return (Err(err), buf),
  };
  if buf.buf_cap() == 0 {
    return (Ok(0), buf);
  }
  let (raw_buf, ptr, cap) = buf.into_raw_mut();
  let guard = guard_new::<IoBufOwner<B>>(raw_buf);
  let cell = OpPool::lend(
    &STREAM_POOL,
    StreamKernel {
      wsabuf: WSABUF {
        len: cap.min(u32::MAX as usize) as u32,
        buf: ptr,
      },
      got: 0,
    },
  );
  let base = cell.ptr();
  let (key, ov) = driver.alloc_slot();
  // SAFETY: the pooled entry names `cap` writable bytes kept alive by `guard`,
  // `ov` is the inline overlay of the slot just allocated, and the reported
  // flags land in the slot. The cell travels with the future, so both the entry
  // and the byte count stay valid across a cancellation.
  let res = unsafe {
    WSARecv(
      raw,
      &raw const (*base).wsabuf,
      1,
      &raw mut (*base).got,
      recv_flag_ptr(ov),
      ov,
      None,
    )
  };
  // SAFETY: the call above initialized the byte count and no other borrow of
  // the cell is live.
  let got = unsafe { (*base).got };
  let (res, (cell, guard)) =
    await_sock_call(driver, sock, key, sock_outcome(res, got), (cell, guard)).await;
  drop(cell);
  let mut buf = guard_restore::<IoBufOwner<B>>(guard);
  match res {
    Ok(n) => {
      // SAFETY: the kernel initialized exactly `n` bytes of the storage it was
      // offered, and `n` cannot exceed the capacity.
      unsafe { buf.set_len(n) };
      (Ok(n), buf)
    }
    Err(err) => (Err(err), buf),
  }
}

/// Sends `buf` on `sock` with one overlapped `WSASend`.
///
/// The buffer travels with the future for the same reason as in [`stream_recv`].
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) async fn stream_send<B: IoBuf>(
  driver: &WinDriver,
  sock: &WinSock,
  buf: B,
) -> BufResult<usize, B> {
  let raw = match sock_target(driver, sock) {
    Ok(raw) => raw,
    Err(err) => return (Err(err), buf),
  };
  if buf.buf_len() == 0 {
    return (Ok(0), buf);
  }
  let (raw_buf, ptr, len) = buf.into_raw();
  let guard = guard_new::<IoBufOwner<B>>(raw_buf);
  let cell = OpPool::lend(
    &STREAM_POOL,
    StreamKernel {
      wsabuf: WSABUF {
        len: len.min(u32::MAX as usize) as u32,
        buf: ptr.cast_mut(),
      },
      got: 0,
    },
  );
  let base = cell.ptr();
  let (key, ov) = driver.alloc_slot();
  // SAFETY: the pooled entry names `len` readable bytes kept alive by `guard`,
  // and `ov` is the inline overlay of the slot just allocated. The cell travels
  // with the future, so the entry outlives a cancelled send.
  let res = unsafe {
    WSASend(
      raw,
      &raw const (*base).wsabuf,
      1,
      &raw mut (*base).got,
      0,
      ov,
      None,
    )
  };
  // SAFETY: the call above initialized the byte count and no other borrow of
  // the cell is live.
  let sent = unsafe { (*base).got };
  let (res, (cell, guard)) =
    await_sock_call(driver, sock, key, sock_outcome(res, sent), (cell, guard)).await;
  drop(cell);
  (res, guard_restore::<IoBufOwner<B>>(guard))
}

/// Records the accept context on a socket an `AcceptEx` just produced.
///
/// The listening handle must still be alive: the kernel copies it into the
/// accepted socket, which is what lets the accepted handle inherit the
/// listener's local address.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) fn update_accept_context(accept_raw: SOCKET, listener_raw: SOCKET) -> IoResult<()> {
  // SAFETY: `accept_raw` is a live socket and the option reads exactly one
  // `SOCKET` from `ctx`.
  let res = unsafe {
    setsockopt(
      accept_raw,
      SOL_SOCKET,
      SO_UPDATE_ACCEPT_CONTEXT,
      (&raw const listener_raw).cast::<u8>(),
      size_of::<SOCKET>() as i32,
    )
  };
  if res != 0 {
    Err(normalize_sock_err(wsa_last_error()))
  } else {
    Ok(())
  }
}

/// Records the connection context after a successful `ConnectEx`.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) fn update_connect_context(raw: SOCKET) -> IoResult<()> {
  // SAFETY: `raw` is a live connected socket, and the option takes a null value
  // with a zero length.
  let res = unsafe { setsockopt(raw, SOL_SOCKET, SO_UPDATE_CONNECT_CONTEXT, ptr::null(), 0) };
  if res != 0 {
    Err(normalize_sock_err(wsa_last_error()))
  } else {
    Ok(())
  }
}
