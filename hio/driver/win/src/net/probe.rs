//! Zero-byte `WSARecv` readiness probes.

use std::{
  cell::RefCell,
  future::poll_fn,
  marker::PhantomData,
  rc::{Rc, Weak},
  task::{Context, Poll},
};

#[cfg(feature = "tcp")]
use hio_buf::SizeClass;
use hio_slab::SlotKey;
use hio_trait::{ErrorKind, IoError, IoResult};
#[cfg(feature = "tcp")]
use hio_trait::{IoBufMut, SetLen};
#[cfg(feature = "tcp")]
use windows_sys::Win32::Networking::WinSock::{FIONREAD, ioctlsocket};
use windows_sys::Win32::{
  Foundation::HANDLE,
  Networking::WinSock::{INVALID_SOCKET, MSG_PEEK, WSAEWOULDBLOCK, recv, send},
};

#[cfg(feature = "tcp")]
use crate::net::{WinBufPool, WinManagedBuf};
use crate::{
  iocp::{CancelTarget, DriverInner, OvState, WinDriver, abandon_slot_in, poll_slot_in},
  net::{WinSock, normalize_sock_err, sock_target, submit_zero_recv, wsa_last_error},
};

impl WinDriver {
  /// Submits one zero-byte `WSARecv` that only waits for readability.
  pub(crate) async fn wait_readable(&self, sock: &WinSock) -> IoResult<()> {
    let mut probe = ZeroRecvProbe::arm(self, sock)?;
    poll_fn(|cx| probe.poll(cx)).await
  }

  /// Classifies readiness on `sock` after a zero-byte receive completed.
  ///
  /// Returns `Some(false)` when at least one byte is queued, `Some(true)` on
  /// peer EOF or socket error, and `None` if `recv(MSG_PEEK)` reports
  /// `WSAEWOULDBLOCK` (spurious wake).
  pub fn peek_read_hup(sock: &WinSock) -> Option<bool> {
    let raw = sock.raw_socket();
    if raw == INVALID_SOCKET {
      return Some(true);
    }
    let mut byte = 0u8;
    // SAFETY: `raw` is a live Winsock handle and `byte` is a 1-byte writable buffer.
    let res = unsafe { recv(raw, &raw mut byte, 1, MSG_PEEK) };
    if res > 0 {
      Some(false)
    } else if res == 0 {
      Some(true)
    } else if wsa_last_error().raw_os_error() == Some(WSAEWOULDBLOCK) {
      None
    } else {
      Some(true)
    }
  }

  /// Issues one non-blocking `recv` on `sock`, mapping `WSAEWOULDBLOCK` to `WouldBlock`.
  pub fn try_recv_sock(sock: &WinSock, buf: &mut [u8]) -> IoResult<usize> {
    let raw = sock.raw_socket();
    if raw == INVALID_SOCKET {
      return Err(IoError::closed());
    }
    let cap = buf.len().min(i32::MAX as usize) as i32;
    // SAFETY: `raw` is a live Winsock handle and `buf` provides `cap` writable bytes.
    let res = unsafe { recv(raw, buf.as_mut_ptr(), cap, 0) };
    if res >= 0 {
      return Ok(res as usize);
    }
    let err = wsa_last_error();
    if err.raw_os_error() == Some(WSAEWOULDBLOCK) {
      Err(IoError::new(ErrorKind::WouldBlock))
    } else {
      Err(normalize_sock_err(err))
    }
  }

  /// Issues one non-blocking `send` on `sock`, mapping `WSAEWOULDBLOCK` to `WouldBlock`.
  pub fn try_send_sock(sock: &WinSock, buf: &[u8]) -> IoResult<usize> {
    let raw = sock.raw_socket();
    if raw == INVALID_SOCKET {
      return Err(IoError::closed());
    }
    let cap = buf.len().min(i32::MAX as usize) as i32;
    // SAFETY: `raw` is a live Winsock handle and `buf` provides `cap` readable bytes.
    let res = unsafe { send(raw, buf.as_ptr(), cap, 0) };
    if res >= 0 {
      return Ok(res as usize);
    }
    let err = wsa_last_error();
    if err.raw_os_error() == Some(WSAEWOULDBLOCK) {
      Err(IoError::new(ErrorKind::WouldBlock))
    } else {
      Err(normalize_sock_err(err))
    }
  }

  /// Receives one pooled block after a readiness probe.
  #[cfg(feature = "tcp")]
  pub(crate) async fn recv_managed<'a>(
    &'a self,
    sock: &'a WinSock,
    pool: &'a WinBufPool,
  ) -> IoResult<WinManagedBuf> {
    let raw = sock_target(self, sock)?;
    loop {
      // Park on readability without owning a buffer: the zero-byte receive
      // completes as soon as a byte is queued, and it pins no page while it
      // waits.
      self.wait_readable(sock).await?;
      let mut avail = 0u32;
      // SAFETY: `avail` is one writable `u32` and `raw` is a live socket.
      let res = unsafe { ioctlsocket(raw, FIONREAD, &raw mut avail) };
      if res != 0 {
        return Err(normalize_sock_err(wsa_last_error()));
      }
      let mut buf = pool.alloc_class(SizeClass::for_hint(avail as usize));
      let cap = buf.buf_cap().min(i32::MAX as usize) as i32;
      // SAFETY: the kernel writes at most `cap` bytes into the block
      // `buf_mut_ptr` names, which `buf` owns for the whole call.
      let res = unsafe { recv(raw, buf.buf_mut_ptr(), cap, 0) };
      if res >= 0 {
        // SAFETY: the kernel initialized exactly `res` bytes of the block it
        // was offered, and `res` cannot exceed its capacity.
        unsafe { buf.set_len(res as usize) };
        return Ok(buf);
      }
      let err = wsa_last_error();
      if err.raw_os_error() == Some(WSAEWOULDBLOCK) {
        // The announced data was consumed by another reader, so the block
        // returns to the pool and the zero-byte probe is armed again.
        drop(buf);
        continue;
      }
      return Err(normalize_sock_err(err));
    }
  }
}

/// One zero-byte `WSARecv` readiness probe.
///
/// The probe owns its slot: dropping it before the completion arrives orphans
/// the slot and cancels the operation, so the slot and the page it lives in are
/// released even when the caller never polls. An operation that completed
/// inline is recorded as `slot == None`, which makes every later poll report the
/// submission result.
///
/// The `'a` bound ties the probe to the socket whose handle a cancellation
/// names: safe code cannot drop or close the socket while the probe still holds
/// a pending slot, which would make `CancelIoEx` target a closed or reused
/// kernel handle.
pub struct ZeroRecvProbe<'a> {
  /// Loop that owns the slot.
  driver: Weak<RefCell<DriverInner>>,
  /// Socket whose pending probe a cancellation names.
  handle: HANDLE,
  /// Slot the kernel holds until the probe completes.
  slot: Option<SlotKey>,
  /// Borrow of the socket the cancellation handle came from.
  _sock: PhantomData<&'a WinSock>,
}

impl<'a> ZeroRecvProbe<'a> {
  /// Arms one zero-byte `WSARecv` readiness probe on `sock`.
  ///
  /// The submission never waits: an inline completion leaves the probe ready,
  /// and a refusal is reported here because no slot is owed.
  pub fn arm(driver: &WinDriver, sock: &'a WinSock) -> IoResult<Self> {
    let raw = sock_target(driver, sock)?;
    let state = submit_zero_recv(driver, sock, raw);
    let slot = match state {
      OvState::Ready(res) => {
        res.map_err(normalize_sock_err)?;
        None
      }
      OvState::Pending(key) => Some(key),
    };
    Ok(Self {
      driver: Rc::downgrade(driver.inner()),
      handle: sock.raw_handle(),
      slot,
      _sock: PhantomData,
    })
  }

  /// Creates an already-armed probe wrapper from an existing pending slot on `sock`.
  #[cfg(feature = "idle")]
  #[inline]
  pub(crate) fn from_slot(driver: &WinDriver, sock: &'a WinSock, slot: SlotKey) -> Self {
    Self {
      driver: Rc::downgrade(driver.inner()),
      handle: sock.raw_handle(),
      slot: Some(slot),
      _sock: PhantomData,
    }
  }

  /// Extracts the pending slot key without cancelling the underlying operation.
  #[cfg(feature = "idle")]
  #[inline]
  pub(crate) fn into_slot(mut self) -> Option<SlotKey> {
    self.slot.take()
  }

  /// Polls the pending probe and reports readiness.
  ///
  /// A slot that is already gone (cancelled or completed elsewhere) reports a
  /// closed operation, which a readable check treats like a hung-up peer.
  pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<IoResult<()>> {
    let Some(key) = self.slot else {
      return Poll::Ready(Ok(()));
    };
    let Some(rc) = self.driver.upgrade() else {
      self.slot = None;
      return Poll::Ready(Err(IoError::closed()));
    };
    let res = poll_slot_in(&rc, key, cx);
    if res.is_ready() {
      self.slot = None;
    }
    res.map(|res| res.map(|_| ()).map_err(normalize_sock_err))
  }
}

impl Drop for ZeroRecvProbe<'_> {
  fn drop(&mut self) {
    let Some(key) = self.slot.take() else {
      return;
    };
    if let Some(rc) = self.driver.upgrade() {
      abandon_slot_in(&rc, key, CancelTarget::Overlapped(self.handle), ());
    }
  }
}
