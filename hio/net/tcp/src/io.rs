//! Shared receive windows and socket I/O helpers of the TCP stream.

use core::ptr::copy_nonoverlapping;
use std::net::SocketAddr;

use hio_net::NetCore;
use hio_trait::{BufResult, ErrorKind, IoBuf, IoBufMut, IoError, IoResult, NetDriver, TcpDriver};

/// Payload size from which a send takes the zero-copy path.
///
/// A smaller payload is cheaper to copy into the kernel than to register for a
/// zero-copy completion, so the threshold keeps small frames on the plain path.
const SEND_ZC_THRESHOLD: usize = 16 * 1024;

/// Error reported by a vector read while a managed window is still pending.
#[inline]
pub(crate) fn pending_vec_err() -> IoError {
  IoError::new(ErrorKind::InvalidInput)
}

/// Reports the local address of `sock`.
pub(crate) fn local_addr_of<D: TcpDriver>(
  core: &NetCore<D>,
  sock: &D::Sock,
) -> IoResult<SocketAddr> {
  core.driver().tcp_local_addr(sock)
}

/// Reports the peer address of `sock`.
pub(crate) fn peer_addr_of<D: TcpDriver>(
  core: &NetCore<D>,
  sock: &D::Sock,
) -> IoResult<SocketAddr> {
  core.driver().tcp_peer_addr(sock)
}

/// Sends `buf` through the path its size selects.
pub(crate) async fn send_adaptive<D: TcpDriver, B: IoBuf>(
  driver: &D,
  sock: &D::Sock,
  buf: B,
) -> BufResult<usize, B> {
  if buf.buf_len() >= SEND_ZC_THRESHOLD {
    driver.tcp_send_zc(sock, buf).await
  } else {
    driver.tcp_send(sock, buf).await
  }
}

/// Fills the pending window from `sock` when it is empty, then lends it.
///
/// The window block is allocated on the first call that actually parks bytes,
/// so a stream that only reads and writes borrowed buffers never pays for it.
pub(crate) async fn fill_window<'a, D: TcpDriver>(
  slot: &'a mut RxSlot<D>,
  core: &NetCore<D>,
  sock: &D::Sock,
) -> IoResult<&'a [u8]> {
  if !window_pending(slot) {
    let buf = recv_managed_of(core, sock).await?;
    if buf.buf_len() == 0 {
      return Ok(&[]);
    }
    slot
      .get_or_insert_with(|| Box::new(RxWindow::new()))
      .set_buf(buf);
  }
  Ok(slot.as_ref().map_or(&[], |rx| rx.pending_slice()))
}

/// Pending managed receive window of one stream, allocated on demand.
///
/// A stream keeps this slot empty until a managed receive parks bytes, so an
/// idle connection owns no window block at all.
pub(crate) type RxSlot<D> = Option<Box<RxWindow<D>>>;

/// Owning network core and registered driver socket returned by `TcpStream::into_raw_sock`.
pub type RawSockParts<D> = (NetCore<D>, <D as NetDriver>::Sock);

/// Whether `slot` still holds bytes a later read must deliver first.
#[inline]
pub(crate) fn window_pending<D: TcpDriver>(slot: &RxSlot<D>) -> bool {
  slot.as_ref().is_some_and(|rx| !rx.is_empty())
}

/// Copies the pending prefix of `slot` into `dst`, returning the byte count.
///
/// Returns `None` when nothing is pending, so a caller falls through to the
/// driver without paying for an empty copy.
#[inline]
pub(crate) fn drain_pending<D: TcpDriver>(
  slot: &mut RxSlot<D>,
  dst: &mut impl IoBufMut,
) -> Option<usize> {
  slot.as_mut().and_then(|rx| rx.try_drain_into(dst))
}

/// Retires `amt` bytes of the pending window of `slot`.
#[inline]
pub(crate) fn consume_pending<D: TcpDriver>(slot: &mut RxSlot<D>, amt: usize) {
  if let Some(rx) = slot.as_mut() {
    rx.consume(amt);
  }
}

/// Pending managed receive window of one stream.
///
/// The buffer is dropped as soon as its last byte is consumed, so an idle
/// connection returns its pooled block instead of pinning it.
pub(crate) struct RxWindow<D: TcpDriver> {
  /// Rented block holding the window, if one is still live.
  buf: Option<D::ManagedBuf>,
  /// Bytes of `buf` already retired.
  pos: usize,
}

impl<D: TcpDriver> RxWindow<D> {
  /// Creates an empty window.
  #[inline]
  pub(crate) const fn new() -> Self {
    Self { buf: None, pos: 0 }
  }

  /// Whether no byte of the window is left.
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    match &self.buf {
      Some(buf) => self.pos >= buf.buf_len(),
      None => true,
    }
  }

  /// Bytes of the window that were not retired yet.
  #[inline]
  pub(crate) fn pending_slice(&self) -> &[u8] {
    match &self.buf {
      // `pos` is maintained at or below the visible length by `set_buf` and
      // `consume`.
      Some(buf) => &buf.as_init()[self.pos..],
      None => &[],
    }
  }

  /// Installs a freshly received non-empty block.
  pub(crate) fn set_buf(&mut self, buf: D::ManagedBuf) {
    self.pos = 0;
    self.buf = Some(buf);
  }

  /// Retires `amt` bytes, releasing the block once the window is drained.
  ///
  /// The caller guarantees `amt <=` [`Self::pending_slice`] length.
  pub(crate) fn consume(&mut self, amt: usize) {
    let Some(buf) = &self.buf else {
      return;
    };
    self.pos += amt;
    if self.pos == buf.buf_len() {
      self.buf = None;
      self.pos = 0;
    }
  }

  /// Copies the pending prefix into `dst` when a window is still live.
  ///
  /// Returns `None` when nothing is pending, so a caller falls through to the
  /// driver without paying for an empty copy.
  pub(crate) fn try_drain_into(&mut self, dst: &mut impl IoBufMut) -> Option<usize> {
    if self.is_empty() {
      return None;
    }
    Some(self.drain_into_buf(dst))
  }

  /// Copies the pending prefix into `dst`, replacing its visible prefix.
  ///
  /// Returns how many bytes were copied and retires exactly those bytes. A
  /// `dst` without writable capacity copies nothing and leaves the window
  /// untouched.
  fn drain_into_buf(&mut self, dst: &mut impl IoBufMut) -> usize {
    let src = self.pending_slice();
    // A receive replaces the visible prefix, so the copy starts at the base of
    // the capacity rather than after the bytes the caller left there.
    let cnt = src.len().min(dst.buf_cap());
    if cnt == 0 {
      return 0;
    }
    // SAFETY: `cnt` never exceeds `dst.buf_cap()` or the window length, and the
    // pooled window and the caller's buffer are distinct allocations, so the
    // regions cannot overlap.
    unsafe {
      copy_nonoverlapping(src.as_ptr(), dst.as_uninit().as_mut_ptr().cast::<u8>(), cnt);
    }
    // SAFETY: `cnt` never exceeds `dst.buf_cap()`, and the copy above
    // initialized exactly the first `cnt` bytes.
    unsafe { dst.set_len(cnt) };
    self.consume(cnt);
    cnt
  }
}

impl<D: TcpDriver> Default for RxWindow<D> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Rents one managed block from the driver pool and receives into it.
pub(crate) async fn recv_managed_of<D: TcpDriver>(
  core: &NetCore<D>,
  sock: &D::Sock,
) -> IoResult<D::ManagedBuf> {
  core
    .driver()
    .tcp_recv_managed(sock, core.driver_pool()?)
    .await
}
