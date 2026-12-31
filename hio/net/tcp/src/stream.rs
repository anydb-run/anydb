//! Connected TCP stream: managed receives and a send path that selects zero
//! copy for large payloads, all on a compact state that keeps an idle
//! connection under 128 bytes.
//!
//! The stream never pre-allocates a kernel buffer. Plain reads borrow the
//! caller's buffer, and [`TcpStream::recv_managed`] rents a block from the
//! driver pool only when the caller asks for one. A pending managed window is
//! kept in a small slot beside the handle and is consumed before any later
//! single-buffer read, so the two styles mix without losing a byte. That slot
//! is an empty one-word pointer until a managed receive parks bytes, so a
//! stream that never mixes the styles allocates nothing. A vector read cannot
//! adopt a pending window and reports an error until it is consumed.
//!
//! One read and one write may be outstanding at a time. Both directions can run
//! at once through the halves, but the readiness layer keeps a single waiter per
//! direction, so a second task must not park on the same direction.

use std::{
  net::{SocketAddr, TcpStream as StdTcpStream},
  rc::Rc,
  time::Duration,
};

use hio_net::{NetCore, OwnedSock, SockDropGuard, ToSockAddr, Unbound};
use hio_trait::{
  AsDriverSock, AsKtlsFd, AsyncReadManaged, AsyncReadRent, AsyncReadRentVec, AsyncReadable,
  AsyncWriteRent, AsyncWriteRentVec, BufResult, IoBuf, IoBufMut, IoError, IoResult, IoVecBuf,
  IoVecBufMut, KtlsKey, NetExtDriver, NetStdDriver, Shutdown, SockCfg, SockKeepAlive, TcpDriver,
};

pub use crate::io::RawSockParts;
use crate::split::{OwnedReadHalf, OwnedWriteHalf, ReadHalf, WriteHalf};
pub(crate) use crate::{
  connect::{candidates, connect_any_with, connect_first, open_stream},
  io::{
    RxSlot, consume_pending, drain_pending, fill_window, local_addr_of, peer_addr_of,
    pending_vec_err, recv_managed_of, send_adaptive, window_pending,
  },
};

/// Connected TCP stream.
///
/// The value holds no kernel buffer at rest: one shared driver handle, the
/// registered handle and a slot that only owns a receive window once a managed
/// receive parks bytes.
pub struct TcpStream<D: TcpDriver> {
  /// Managed receive window consumed before the next borrowed read.
  ///
  /// Declared before the handle so the window block returns to the pool before
  /// the core that owns that pool can be released.
  rx: RxSlot<D>,
  /// Registered handle together with the core that drives it.
  sock: OwnedSock<D>,
}

impl<D: TcpDriver> TcpStream<D> {
  /// Wraps an already registered handle.
  #[inline]
  pub fn from_raw_sock(core: NetCore<D>, sock: D::Sock) -> Self {
    Self {
      rx: None,
      sock: OwnedSock::new(core, sock),
    }
  }

  /// Wraps an already registered handle together with a pending window.
  #[inline]
  pub(crate) fn from_window(core: NetCore<D>, sock: D::Sock, rx: RxSlot<D>) -> Self {
    Self {
      rx,
      sock: OwnedSock::new(core, sock),
    }
  }

  /// Connects to the first reachable address of `addr`.
  ///
  /// Each attempt opens a fresh socket, so a failed connect never leaves a
  /// half-configured handle behind.
  ///
  /// # Errors
  ///
  /// Returns the last connect failure, or an invalid-input error when the
  /// source produced no address at all.
  pub async fn connect(core: NetCore<D>, addr: impl ToSockAddr) -> IoResult<Self> {
    let (first, rest) = candidates(addr.to_sock_addr()?, None)?;
    let sock = connect_first(&core, &SockCfg::new(), first, rest).await?;
    Ok(Self::from_raw_sock(core, sock))
  }

  /// Connects to `addr` and sends `init` as the first payload.
  ///
  /// # Errors
  ///
  /// Returns the last connect failure together with the untouched buffer, or
  /// an invalid-input error when the source produced no address.
  pub async fn connect_with<B: IoBuf>(
    core: NetCore<D>,
    addr: impl ToSockAddr,
    init: B,
  ) -> BufResult<(Self, usize), B> {
    let (first, rest) = match addr.to_sock_addr().map_err(IoError::from) {
      Ok(addr_li) => match candidates(addr_li, None) {
        Ok(pair) => pair,
        Err(err) => return (Err(err.into()), init),
      },
      Err(err) => return (Err(err), init),
    };
    let (res, buf) = connect_any_with(&core, &SockCfg::new(), first, rest, init).await;
    match res {
      Ok((sock, sent)) => (Ok((Self::from_raw_sock(core, sock), sent)), buf),
      Err(err) => (Err(err), buf),
    }
  }

  /// Takes over a connected standard stream without reopening it.
  ///
  /// # Errors
  ///
  /// Reports a backend that cannot adopt a standard descriptor.
  pub fn from_std(core: NetCore<D>, std_sock: StdTcpStream) -> IoResult<Self>
  where
    D: NetStdDriver,
  {
    let sock = core.driver().sock_from_std_tcp(std_sock)?;
    Ok(Self::from_raw_sock(core, sock))
  }

  /// Whether decrypted or managed bytes are already waiting locally.
  ///
  /// A parked managed window means a read would make progress without touching
  /// the transport, so [`Self::readable`] can answer immediately.
  #[inline]
  pub fn has_buffered_read(&self) -> bool {
    window_pending(&self.rx)
  }

  /// Returns the unread bytes of the pending managed receive window without
  /// consuming or releasing the underlying buffer.
  #[inline]
  pub fn buffered_slice(&self) -> &[u8] {
    self.rx.as_ref().map_or(&[], |rx| rx.pending_slice())
  }

  /// Waits until a read would make progress.
  ///
  /// A buffered window answers at once; otherwise the wait parks on the driver
  /// without consuming a byte.
  ///
  /// # Errors
  ///
  /// Reports a backend that cannot observe readiness.
  pub async fn readable(&self) -> IoResult<()> {
    if self.has_buffered_read() {
      return Ok(());
    }
    self
      .sock
      .core()
      .driver()
      .tcp_readable(self.sock.sock())
      .await
  }

  /// Sets the `TCP_USER_TIMEOUT` value of the connection.
  ///
  /// # Errors
  ///
  /// Reports a backend that cannot express the option.
  pub fn set_tcp_user_timeout(&self, dur: Duration) -> IoResult<()>
  where
    D: NetExtDriver,
  {
    self
      .sock
      .core()
      .driver()
      .set_tcp_user_timeout(self.sock.sock(), dur)
  }

  /// Updates keep-alive configuration on this stream.
  pub fn set_keepalive(&self, cfg: SockKeepAlive) -> IoResult<()>
  where
    D: NetExtDriver,
  {
    self
      .sock
      .core()
      .driver()
      .set_keepalive(self.sock.sock(), cfg)
  }

  /// Unwraps the owning core and driver socket when no read window holds
  /// buffered bytes.
  ///
  /// # Errors
  ///
  /// Returns the unchanged stream when a managed receive window still holds
  /// unconsumed bytes.
  #[inline]
  pub fn into_raw_sock(self) -> Result<RawSockParts<D>, Self> {
    if self.has_buffered_read() {
      return Err(self);
    }
    let Self { rx, sock } = self;
    drop(rx);
    Ok(sock.into_parts())
  }

  /// Registers an unbound handle, such as one produced by an accept.
  ///
  /// # Errors
  ///
  /// Reports a backend that rejects the handle.
  pub fn from_unbound(core: NetCore<D>, unbound: Unbound<D>) -> IoResult<Self> {
    let sock = unbound.adopt(core.driver())?;
    Ok(Self::from_raw_sock(core, sock))
  }

  /// Driver and buffer pools of the owning core.
  #[inline]
  pub fn net_core(&self) -> &NetCore<D> {
    self.sock.core()
  }

  /// Local address of the connection.
  ///
  /// # Errors
  ///
  /// Reports a lookup failure.
  pub fn local_addr(&self) -> IoResult<SocketAddr> {
    local_addr_of(self.sock.core(), self.sock.sock())
  }

  /// Peer address of the connection.
  ///
  /// # Errors
  ///
  /// Reports a lookup failure.
  pub fn peer_addr(&self) -> IoResult<SocketAddr> {
    peer_addr_of(self.sock.core(), self.sock.sock())
  }

  /// Selects whether Nagle's algorithm is disabled.
  ///
  /// # Errors
  ///
  /// Reports a rejected option.
  pub fn set_nodelay(&self, nodelay: bool) -> IoResult<()> {
    self
      .sock
      .core()
      .driver()
      .tcp_set_nodelay(self.sock.sock(), nodelay)
  }

  /// Half-closes or fully closes the connection.
  ///
  /// # Errors
  ///
  /// Reports a failed shut-down call.
  pub async fn shutdown(&self, how: Shutdown) -> IoResult<()> {
    shutdown_of(self.sock.core(), self.sock.sock(), how).await
  }

  /// Closes the handle and waits for the completion.
  ///
  /// # Errors
  ///
  /// Reports a failed close; the handle is released either way.
  pub async fn close(mut self) -> IoResult<()> {
    self.rx = None;
    self.sock.close().await
  }

  /// Receives one managed block rented from the core pool.
  ///
  /// # Errors
  ///
  /// Reports an exhausted pool or a failed receive.
  ///
  /// A window left pending by [`AsyncReadManaged::fill_buf`] is not consulted
  /// here, so drain it before mixing the two receive styles.
  pub async fn recv_managed(&self) -> IoResult<D::ManagedBuf> {
    recv_managed_of(self.sock.core(), self.sock.sock()).await
  }

  /// Splits the stream into borrowed halves without allocating.
  pub fn split(&mut self) -> (ReadHalf<'_, D>, WriteHalf<'_, D>) {
    let Self { sock, rx } = self;
    (
      ReadHalf::new(sock.core(), sock.sock(), rx),
      WriteHalf::new(sock.core(), sock.sock()),
    )
  }

  /// Splits the stream into two independently owned halves.
  ///
  /// The shared guard closes the handle once the last half is dropped.
  pub fn into_split(self) -> (OwnedReadHalf<D>, OwnedWriteHalf<D>) {
    let Self { sock, rx } = self;
    let (core, sock) = sock.into_parts();
    let (rd_guard, wr_guard) = SockDropGuard::split_pair(core, sock);
    (
      OwnedReadHalf::new(rd_guard, rx),
      OwnedWriteHalf::new(wr_guard),
    )
  }
}

/// Half-closes or fully closes a TCP connection.
///
/// One body serves the whole stream and every split half.
pub(crate) async fn shutdown_of<D: TcpDriver>(
  core: &NetCore<D>,
  sock: &D::Sock,
  how: Shutdown,
) -> IoResult<()> {
  core.driver().tcp_shutdown(sock, how).await
}

impl<D: TcpDriver> AsyncReadRent for TcpStream<D> {
  /// A zero-capacity destination reads nothing and returns `Ok(0)` without an
  /// EOF implication.
  async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
    self.split().0.read_impl(buf).await
  }
}

impl<D: TcpDriver> AsyncReadRentVec for TcpStream<D> {
  async fn read_vec<B: IoVecBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
    self.split().0.read_vec_impl(buf).await
  }
}

impl<D: TcpDriver> AsyncWriteRent for TcpStream<D> {
  /// Selects zero copy for payloads of at least `SEND_ZC_THRESHOLD` bytes and
  /// the plain send path below it.
  async fn write<B: IoBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    self.split().1.write_impl(buf).await
  }

  async fn flush(&mut self) -> IoResult<()> {
    Ok(())
  }

  async fn shutdown(&mut self) -> IoResult<()> {
    self.split().1.shutdown(Shutdown::Write).await
  }
}

impl<D: TcpDriver> AsyncWriteRentVec for TcpStream<D> {
  async fn write_vec<B: IoVecBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    self.split().1.write_vec_impl(buf).await
  }
}

impl<D: TcpDriver> AsyncReadManaged for TcpStream<D> {
  async fn fill_buf(&mut self) -> IoResult<&[u8]> {
    fill_window(&mut self.rx, self.sock.core(), self.sock.sock()).await
  }

  fn consume(&mut self, amt: usize) {
    consume_pending(&mut self.rx, amt);
  }
}

impl<D: TcpDriver> AsyncReadable for TcpStream<D> {
  #[inline]
  fn has_buffered_read(&self) -> bool {
    TcpStream::has_buffered_read(self)
  }

  async fn readable(&self) -> IoResult<()> {
    TcpStream::readable(self).await
  }
}

impl<D: TcpDriver> AsDriverSock<D> for TcpStream<D> {
  #[inline]
  fn driver(&self) -> &Rc<D> {
    self.sock.driver()
  }

  #[inline]
  fn driver_sock(&self) -> &D::Sock {
    self.sock.driver_sock()
  }
}

impl<D: TcpDriver> AsKtlsFd for TcpStream<D>
where
  D::Sock: AsKtlsFd,
{
  #[inline]
  fn ktls_supported(&self) -> bool {
    self.sock.ktls_supported()
  }

  #[inline]
  fn ktls_raw_fd(&self) -> Option<i32> {
    self.sock.ktls_raw_fd()
  }

  #[inline]
  fn install_ktls(&self, tx: &KtlsKey, rx: &KtlsKey) -> IoResult<()> {
    self.sock.install_ktls(tx, rx)
  }

  #[inline]
  fn ktls_consume_close_notify(&self) -> bool {
    self.sock.ktls_consume_close_notify()
  }
}
