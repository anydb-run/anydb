//! Protocol-agnostic socket and TLS connection wrappers backed by [`hio_conn`].

use std::{
  net::{Shutdown as NetShutdown, SocketAddr},
  ops::{Deref, DerefMut},
  rc::Rc,
};

use anydb_spi_net::{AsyncByteStream, IdleTlsMode, NetErr, NetResult};
use hio::{
  PlatDriver,
  tcp::TcpStream,
  tls::TlsState,
  uds::UnixStream,
};
use hio_buf::{BufPool, WriteRentExt};
use hio_conn::{
  IdleTls as HioIdleTls, IdleTransport as HioIdleTransport, IoStream, NetConn as HioNetConn,
};
use hio_trait::{AsyncReadRent, AsyncWriteRent};

use crate::{error::Result, tls::TlsAcceptorSlot};

/// Compact TLS payload of one parked connection.
pub enum IdleTls {
  /// Plaintext TCP.
  Plain,
  /// Kernel TLS; no userspace state is retained.
  Ktls,
  /// Userspace TLS; the handshake state is parked beside the socket.
  UserTls(Box<TlsState>),
}

impl IdleTls {
  /// Record protection mode of this parked transport.
  #[inline]
  #[must_use]
  pub const fn mode(&self) -> IdleTlsMode {
    match self {
      Self::Plain => IdleTlsMode::Plain,
      Self::Ktls => IdleTlsMode::Ktls,
      Self::UserTls(_) => IdleTlsMode::UserTls,
    }
  }

  /// Whether a parked userspace TLS state still holds unread records or
  /// decrypted plaintext.
  #[inline]
  #[must_use]
  pub fn has_buffered_read(&self) -> bool {
    match self {
      Self::UserTls(state) => state.has_buffered_read(),
      Self::Plain | Self::Ktls => false,
    }
  }
}

/// Converts an AnyDB parked TLS payload into its `hio_conn` equivalent.
#[inline]
pub(crate) fn to_hio_idle_tls(tls: IdleTls) -> HioIdleTls {
  match tls {
    IdleTls::Plain => HioIdleTls::Plain,
    IdleTls::Ktls => HioIdleTls::Ktls,
    IdleTls::UserTls(state) => HioIdleTls::UserTls(state),
  }
}

/// Converts a `hio_conn` parked TLS payload into its AnyDB equivalent.
#[inline]
pub(crate) fn from_hio_idle_tls(tls: HioIdleTls) -> IdleTls {
  match tls {
    HioIdleTls::Plain => IdleTls::Plain,
    HioIdleTls::Ktls => IdleTls::Ktls,
    HioIdleTls::UserTls(state) => IdleTls::UserTls(state),
  }
}

/// Dehydrated socket and TLS state ready for [`IdleConnPool`](crate::IdleConnPool).
pub struct IdleTransport {
  /// Raw connected TCP socket.
  pub io: TcpStream,
  /// Record-protection state parked beside the socket.
  pub tls: IdleTls,
  /// Per-core pool restored on wake.
  pub pool: Rc<BufPool>,
}

/// Accepted connection bundled with its remote peer and per-core pool.
pub struct NetConn {
  /// Peer address for TCP connections, or `None` for local sockets.
  pub peer: Option<SocketAddr>,
  /// Plain TCP, Unix domain or TLS stream.
  pub io: IoStream<PlatDriver>,
  /// Per-core buffer pool inherited from the listener.
  pub pool: Rc<BufPool>,
  /// Client SNI host seen during the TLS handshake, if any.
  sni: Option<Box<str>>,
  /// Application protocol selected by the TLS handshake, if any.
  alpn: Option<Box<[u8]>>,
}

impl NetConn {
  /// Wraps a `hio_conn::NetConn` while preserving its captured SNI and ALPN metadata.
  #[inline]
  pub(crate) fn from_hio(mut conn: HioNetConn<PlatDriver>) -> Self {
    let sni = conn.take_sni();
    let alpn = conn.alpn().map(Box::<[u8]>::from);
    Self {
      peer: conn.peer,
      io: conn.io,
      pool: conn.pool,
      sni,
      alpn,
    }
  }

  /// Unwraps into a `hio_conn::NetConn` for transport operations.
  #[inline]
  fn into_hio(self) -> HioNetConn<PlatDriver> {
    HioNetConn::new(self.peer, self.io, self.pool)
  }

  /// Wraps an already accepted or restored stream with its peer and buffer pool.
  #[must_use]
  pub fn new(peer: Option<SocketAddr>, io: IoStream<PlatDriver>, pool: Rc<BufPool>) -> Self {
    Self::from_hio(HioNetConn::new(peer, io, pool))
  }

  /// Client SNI hostname captured during the TLS handshake, if any.
  #[inline]
  #[must_use]
  pub fn sni_host(&self) -> Option<&str> {
    self.sni.as_deref()
  }

  /// Takes ownership of the captured TLS SNI hostname, if any.
  #[inline]
  pub fn take_sni(&mut self) -> Option<Box<str>> {
    self.sni.take()
  }

  /// Application protocol negotiated during the TLS handshake, if any.
  #[inline]
  #[must_use]
  pub fn alpn(&self) -> Option<&[u8]> {
    self.alpn.as_deref()
  }

  /// Whether the connection negotiated TLS.
  #[inline]
  #[must_use]
  pub const fn is_tls(&self) -> bool {
    self.io.is_tls()
  }

  /// Upgrades a plain TCP connection to TLS using `slot`, capturing SNI and ALPN.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NotTcp`](crate::Error::NotTcp) for UDS,
  /// [`Error::State`](crate::Error::State) if already upgraded, or the TLS
  /// handshake failure.
  pub async fn upgrade_tls(self, slot: &TlsAcceptorSlot) -> Result<Self> {
    let conn = self.into_hio().upgrade_tls(slot.inner()).await?;
    Ok(Self::from_hio(conn))
  }

  /// Dehydrates this connection into its raw TCP handle and parked TLS state.
  ///
  /// # Errors
  ///
  /// Returns [`Error::IdleWouldBlock`](crate::Error::IdleWouldBlock) when
  /// unread data remains buffered in the transport, and
  /// [`Error::NotTcp`](crate::Error::NotTcp) for UDS.
  pub fn into_idle_transport(self) -> Result<IdleTransport> {
    let transport = self.into_hio().into_idle_transport()?;
    Ok(IdleTransport {
      io: transport.io,
      tls: from_hio_idle_tls(transport.tls),
      pool: transport.pool,
    })
  }

  /// Rebuilds a connection from a dehydrated transport.
  #[must_use]
  pub fn from_idle_transport(peer: Option<SocketAddr>, transport: IdleTransport) -> Self {
    let hio_transport = HioIdleTransport {
      io: transport.io,
      tls: to_hio_idle_tls(transport.tls),
      pool: transport.pool,
    };
    Self::from_hio(HioNetConn::from_idle_transport(peer, hio_transport))
  }
}

/// [`AsyncByteStream`] adapter over `hio::tcp::TcpStream`.
pub struct NetTcpStream(pub TcpStream);

impl NetTcpStream {
  /// Wraps a `hio` TCP stream.
  #[inline]
  #[must_use]
  pub const fn new(inner: TcpStream) -> Self {
    Self(inner)
  }

  /// Extracts the underlying `hio` TCP stream.
  #[inline]
  #[must_use]
  pub fn into_inner(self) -> TcpStream {
    self.0
  }
}

impl From<TcpStream> for NetTcpStream {
  #[inline]
  fn from(inner: TcpStream) -> Self {
    Self(inner)
  }
}

impl From<NetTcpStream> for TcpStream {
  #[inline]
  fn from(stream: NetTcpStream) -> Self {
    stream.0
  }
}

impl Deref for NetTcpStream {
  type Target = TcpStream;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl DerefMut for NetTcpStream {
  #[inline]
  fn deref_mut(&mut self) -> &mut Self::Target {
    &mut self.0
  }
}

impl AsyncByteStream for NetTcpStream {
  async fn read_into(&mut self, dst: &mut [u8]) -> NetResult<usize> {
    if dst.is_empty() {
      return Ok(0);
    }
    let (res, buf) = AsyncReadRent::read(&mut self.0, vec![0_u8; dst.len()]).await;
    let n = res.map_err(|err| NetErr::Io(err.to_string().into()))?;
    dst[..n].copy_from_slice(&buf[..n]);
    Ok(n)
  }

  async fn write_all(&mut self, src: &[u8]) -> NetResult<()> {
    let (res, _) = WriteRentExt::write_all(&mut self.0, src.to_vec()).await;
    res.map_err(|err| NetErr::Io(err.to_string().into()))
  }

  async fn flush(&mut self) -> NetResult<()> {
    AsyncWriteRent::flush(&mut self.0)
      .await
      .map_err(|err| NetErr::Io(err.to_string().into()))
  }

  async fn shutdown(&mut self) -> NetResult<()> {
    self
      .0
      .shutdown(NetShutdown::Write.into())
      .await
      .map_err(|err| NetErr::Io(err.to_string().into()))
  }
}

/// [`AsyncByteStream`] adapter over `hio::uds::UnixStream`.
pub struct NetUdsStream(pub UnixStream);

impl NetUdsStream {
  /// Wraps a `hio` Unix domain stream.
  #[inline]
  #[must_use]
  pub const fn new(inner: UnixStream) -> Self {
    Self(inner)
  }

  /// Extracts the underlying `hio` Unix domain stream.
  #[inline]
  #[must_use]
  pub fn into_inner(self) -> UnixStream {
    self.0
  }
}

impl From<UnixStream> for NetUdsStream {
  #[inline]
  fn from(inner: UnixStream) -> Self {
    Self(inner)
  }
}

impl From<NetUdsStream> for UnixStream {
  #[inline]
  fn from(stream: NetUdsStream) -> Self {
    stream.0
  }
}

impl Deref for NetUdsStream {
  type Target = UnixStream;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl DerefMut for NetUdsStream {
  #[inline]
  fn deref_mut(&mut self) -> &mut Self::Target {
    &mut self.0
  }
}

impl AsyncByteStream for NetUdsStream {
  async fn read_into(&mut self, dst: &mut [u8]) -> NetResult<usize> {
    if dst.is_empty() {
      return Ok(0);
    }
    let (res, buf) = AsyncReadRent::read(&mut self.0, vec![0_u8; dst.len()]).await;
    let n = res.map_err(|err| NetErr::Io(err.to_string().into()))?;
    dst[..n].copy_from_slice(&buf[..n]);
    Ok(n)
  }

  async fn write_all(&mut self, src: &[u8]) -> NetResult<()> {
    let (res, _) = WriteRentExt::write_all(&mut self.0, src.to_vec()).await;
    res.map_err(|err| NetErr::Io(err.to_string().into()))
  }

  async fn flush(&mut self) -> NetResult<()> {
    AsyncWriteRent::flush(&mut self.0)
      .await
      .map_err(|err| NetErr::Io(err.to_string().into()))
  }

  async fn shutdown(&mut self) -> NetResult<()> {
    self
      .0
      .shutdown(NetShutdown::Write.into())
      .await
      .map_err(|err| NetErr::Io(err.to_string().into()))
  }
}
