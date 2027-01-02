//! Plain TCP, local socket, and TLS transports with ALPN/SNI capture and idle dehydration.

use core::{convert::Infallible, future::Future};
use std::{net::SocketAddr, rc::Rc};

use hio_buf::BufPool;
use hio_tcp::TcpStream;
#[cfg(feature = "tls")]
use hio_tls::{TlsState, TlsStream};
use hio_trait::{
  AsKtlsFd, AsyncReadManaged, AsyncReadRent, AsyncReadRentVec, AsyncReadable, AsyncWriteRent,
  AsyncWriteRentVec, BufResult, IoBuf, IoBufMut, IoResult, IoVecBuf, IoVecBufMut, TcpDriver,
};
#[cfg(feature = "uds")]
use hio_trait::{ErrorKind, IoError, UdsDriver};
#[cfg(feature = "uds")]
use hio_uds::UnixStream;

#[cfg(feature = "tls")]
use crate::tls::TlsAcceptorSlot;
use crate::{
  driver::ConnDriver,
  error::{Error, Result},
};

/// Error reported by a transport that has no scatter/gather call.
#[cfg(feature = "uds")]
#[cold]
#[inline(never)]
fn vec_unsupported() -> IoError {
  IoError::new(ErrorKind::Unsupported)
}

/// Accepted raw transport before any protocol negotiation or TLS upgrade.
pub enum RawConn<D: ConnDriver> {
  /// Plain TCP stream and its peer address.
  Tcp(TcpStream<D>, SocketAddr),
  /// Local Unix domain socket stream.
  #[cfg(feature = "uds")]
  Uds(UnixStream<D>),
}

/// Linux `EIO` errno value returned by kTLS `recv` on non-data control records
/// such as TLS `close_notify` alerts.
#[cfg(target_os = "linux")]
const LINUX_EIO: i32 = 5;

/// How a parked TCP transport protects its records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdleTlsMode {
  /// Plaintext TCP.
  Plain,
  /// Kernel TLS; no userspace state is retained.
  Ktls,
  /// Userspace TLS; the handshake state is parked beside the socket.
  UserTls,
}

/// Default userspace TLS payload carried by [`IdleTls`] when `U` is omitted.
#[cfg(feature = "tls")]
pub type DefaultUserTls = Box<TlsState>;
/// Default userspace TLS payload carried by [`IdleTls`] when the `tls` feature is disabled.
#[cfg(not(feature = "tls"))]
pub type DefaultUserTls = Infallible;

/// Capability trait for userspace TLS payloads carried inside [`IdleTls`].
pub trait IdleTlsState {
  /// Whether the parked state already offloaded record protection to kTLS.
  #[inline]
  fn is_ktls_offloaded(&self) -> bool {
    false
  }

  /// Whether the parked userspace state still holds unread records or plaintext.
  #[inline]
  fn has_buffered_read(&self) -> bool {
    false
  }
}

impl IdleTlsState for Infallible {}
impl IdleTlsState for () {}

#[cfg(feature = "tls")]
impl IdleTlsState for Box<TlsState> {
  #[inline]
  fn is_ktls_offloaded(&self) -> bool {
    (**self).is_ktls_offloaded()
  }

  #[inline]
  fn has_buffered_read(&self) -> bool {
    (**self).has_buffered_read()
  }
}

/// Compact TLS payload of one parked connection.
///
/// A kTLS-offloaded stream dehydrated by [`IoStream::into_idle`] parks as
/// [`IdleTls::UserTls`]: its detached [`TlsState`] keeps the negotiated ALPN,
/// the kernel-offload stage, and the consumed `close_notify` marker even though
/// the userspace machine is already gone. [`IdleTls::Ktls`] is the single state
/// for a transport parked outside that path that holds no userspace state at
/// all, so it cannot carry ALPN.
#[derive(Debug, PartialEq, Eq)]
pub enum IdleTls<U = DefaultUserTls> {
  /// Plaintext TCP.
  Plain,
  /// Kernel TLS parked without userspace state; ALPN and `close_notify`
  /// history are not recoverable from this state.
  Ktls,
  /// Userspace TLS; the detached handshake state is parked beside the socket.
  UserTls(U),
}

impl<U: IdleTlsState> IdleTls<U> {
  /// Record protection mode of this parked transport.
  #[inline]
  #[must_use]
  pub fn mode(&self) -> IdleTlsMode {
    match self {
      Self::Plain => IdleTlsMode::Plain,
      Self::Ktls => IdleTlsMode::Ktls,
      Self::UserTls(state) if state.is_ktls_offloaded() => IdleTlsMode::Ktls,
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

/// Kernel-TLS TCP transport resumed from [`IdleTls::Ktls`] without a userspace
/// [`TlsState`].
///
/// Preserves TLS identity (`IoStream::is_tls()`), disables plain managed
/// receive, and translates Linux kTLS `EIO` from a peer `close_notify` control
/// record into clean EOF (`Ok(0)`). The wrapper holds no negotiated ALPN:
/// kTLS connections dehydrated by [`IoStream::into_idle`] keep their [`TlsState`]
/// and therefore never travel through [`IdleTls::Ktls`].
pub struct KtlsStream<D: TcpDriver>
where
  D::Sock: AsKtlsFd,
{
  io: TcpStream<D>,
  peer_closed: bool,
}

impl<D: TcpDriver> KtlsStream<D>
where
  D::Sock: AsKtlsFd,
{
  /// Wraps a TCP stream whose kernel TLS session was offloaded prior to parking.
  #[inline]
  #[must_use]
  pub fn new(io: TcpStream<D>) -> Self {
    Self {
      io,
      peer_closed: false,
    }
  }

  /// Borrows the underlying TCP stream.
  #[inline]
  #[must_use]
  pub fn get_ref(&self) -> &TcpStream<D> {
    &self.io
  }

  /// Consumes this wrapper and returns the underlying TCP stream.
  #[inline]
  #[must_use]
  pub fn into_inner(self) -> TcpStream<D> {
    self.io
  }

  fn finish_read<B>(&mut self, res: IoResult<usize>, buf: B) -> BufResult<usize, B> {
    #[cfg(target_os = "linux")]
    if let Err(ref err) = res
      && err.raw_os_error() == Some(LINUX_EIO)
      && self.io.ktls_consume_close_notify()
    {
      self.peer_closed = true;
      return (Ok(0), buf);
    }
    (res, buf)
  }
}

/// Transport selected after startup negotiation.
///
/// Every variant implements the `hio` ownership-lending contracts, so protocol
/// channels see a single stream type whether the connection is TCP, a local
/// socket, or a TCP connection upgraded to TLS.
pub enum IoStream<D: ConnDriver>
where
  D::Sock: AsKtlsFd,
{
  /// Plaintext TCP connection.
  Tcp(TcpStream<D>),
  /// Kernel-offloaded TLS connection resumed from [`IdleTls::Ktls`].
  Ktls(KtlsStream<D>),
  /// Unix domain socket connection.
  #[cfg(feature = "uds")]
  Uds(UnixStream<D>),
  /// TCP connection upgraded to TLS (userspace or kTLS-offloaded with `TlsState`).
  #[cfg(feature = "tls")]
  Tls(TlsStream<TcpStream<D>>),
}

impl<D: ConnDriver> IoStream<D>
where
  D::Sock: AsKtlsFd,
{
  /// Whether the connection negotiated TLS.
  #[inline]
  #[must_use]
  pub const fn is_tls(&self) -> bool {
    #[cfg(feature = "tls")]
    {
      matches!(self, Self::Tls(_) | Self::Ktls(_))
    }
    #[cfg(not(feature = "tls"))]
    {
      matches!(self, Self::Ktls(_))
    }
  }

  /// Application protocol negotiated during the TLS handshake, if any.
  #[inline]
  pub(crate) fn alpn_protocol(&self) -> Option<&[u8]> {
    match self {
      #[cfg(feature = "tls")]
      Self::Tls(io) => io.alpn_protocol(),
      Self::Tcp(_) | Self::Ktls(_) => None,
      #[cfg(feature = "uds")]
      Self::Uds(_) => None,
    }
  }

  /// Dehydrates the transport into a raw TCP handle and parked TLS state.
  ///
  /// Both userspace TLS and kTLS-offloaded TLS park their detached [`TlsState`],
  /// so negotiated ALPN, the kTLS offload stage, and a consumed `close_notify`
  /// marker all survive a full idle pool roundtrip. [`IdleTls::mode`] still
  /// reports [`IdleTlsMode::Ktls`] for an offloaded state.
  ///
  /// # Errors
  ///
  /// Returns [`Error::IdleWouldBlock`] when unread data remains buffered and
  /// [`Error::NotTcp`] for UDS.
  pub fn into_idle(self, pool: Rc<BufPool>) -> Result<IdleTransport<D>> {
    if self.has_buffered_read() {
      return Err(Error::IdleWouldBlock);
    }
    match self {
      Self::Tcp(io) => Ok(IdleTransport {
        io,
        tls: IdleTls::Plain,
        pool,
      }),
      Self::Ktls(ktls) => Ok(IdleTransport {
        io: ktls.into_inner(),
        tls: IdleTls::Ktls,
        pool,
      }),
      #[cfg(feature = "uds")]
      Self::Uds(_) => Err(Error::NotTcp),
      #[cfg(feature = "tls")]
      Self::Tls(tls) => {
        let (io, state) = tls.into_parts();
        Ok(IdleTransport {
          io,
          tls: IdleTls::UserTls(Box::new(state)),
          pool,
        })
      }
    }
  }

  /// Rebuilds a transport from a dehydrated one.
  ///
  /// Restores exactly what [`IoStream::into_idle`] parked: a plain transport,
  /// a kernel-offloaded TLS transport without userspace state, or a TLS
  /// transport with its detached state so ALPN, the offload stage, and the
  /// `close_notify` history match the value before dehydration.
  #[must_use]
  pub fn from_idle(transport: IdleTransport<D>) -> Self {
    match transport.tls {
      IdleTls::Plain => Self::Tcp(transport.io),
      IdleTls::Ktls => Self::Ktls(KtlsStream::new(transport.io)),
      #[cfg(feature = "tls")]
      IdleTls::UserTls(state) => Self::Tls(TlsStream::from_parts(transport.io, *state)),
      #[cfg(not(feature = "tls"))]
      IdleTls::UserTls(never) => match never {},
    }
  }
}

impl<D: ConnDriver> AsyncReadable for IoStream<D>
where
  D::Sock: AsKtlsFd,
{
  #[inline]
  fn has_buffered_read(&self) -> bool {
    match self {
      Self::Tcp(io) => io.has_buffered_read(),
      Self::Ktls(ktls) => ktls.peer_closed || ktls.io.has_buffered_read(),
      #[cfg(feature = "tls")]
      Self::Tls(io) => <TlsStream<TcpStream<D>> as AsyncReadable>::has_buffered_read(io),
      #[cfg(feature = "uds")]
      Self::Uds(_) => false,
    }
  }

  async fn readable(&self) -> IoResult<()> {
    match self {
      Self::Tcp(io) => io.readable().await,
      Self::Ktls(ktls) => {
        if ktls.peer_closed {
          return Ok(());
        }
        ktls.io.readable().await
      }
      #[cfg(feature = "tls")]
      Self::Tls(io) => io.readable().await,
      #[cfg(feature = "uds")]
      Self::Uds(io) => io.readable().await,
    }
  }
}

impl<D: ConnDriver> AsyncReadRent for IoStream<D>
where
  D::Sock: AsKtlsFd,
{
  async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
    match self {
      Self::Tcp(io) => io.read(buf).await,
      Self::Ktls(ktls) => {
        if ktls.peer_closed {
          return (Ok(0), buf);
        }
        let (res, buf) = ktls.io.read(buf).await;
        ktls.finish_read(res, buf)
      }
      #[cfg(feature = "uds")]
      Self::Uds(io) => io.read(buf).await,
      #[cfg(feature = "tls")]
      Self::Tls(io) => io.read(buf).await,
    }
  }
}

impl<D: ConnDriver> AsyncReadRentVec for IoStream<D>
where
  D::Sock: AsKtlsFd,
{
  async fn read_vec<B: IoVecBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
    match self {
      Self::Tcp(io) => io.read_vec(buf).await,
      Self::Ktls(ktls) => {
        if ktls.peer_closed {
          return (Ok(0), buf);
        }
        let (res, buf) = ktls.io.read_vec(buf).await;
        ktls.finish_read(res, buf)
      }
      #[cfg(feature = "uds")]
      Self::Uds(_) => (Err(vec_unsupported()), buf),
      #[cfg(feature = "tls")]
      Self::Tls(io) => io.read_vec(buf).await,
    }
  }
}

impl<D: ConnDriver> AsyncWriteRent for IoStream<D>
where
  D::Sock: AsKtlsFd,
{
  async fn write<B: IoBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    match self {
      Self::Tcp(io) => io.write(buf).await,
      Self::Ktls(ktls) => ktls.io.write(buf).await,
      #[cfg(feature = "uds")]
      Self::Uds(io) => io.write(buf).await,
      #[cfg(feature = "tls")]
      Self::Tls(io) => io.write(buf).await,
    }
  }

  async fn flush(&mut self) -> IoResult<()> {
    match self {
      Self::Tcp(io) => io.flush().await,
      Self::Ktls(ktls) => ktls.io.flush().await,
      #[cfg(feature = "uds")]
      Self::Uds(io) => io.flush().await,
      #[cfg(feature = "tls")]
      Self::Tls(io) => io.flush().await,
    }
  }

  async fn shutdown(&mut self) -> IoResult<()> {
    match self {
      Self::Tcp(io) => io.shutdown().await,
      Self::Ktls(ktls) => AsyncWriteRent::shutdown(&mut ktls.io).await,
      #[cfg(feature = "uds")]
      Self::Uds(io) => io.shutdown().await,
      #[cfg(feature = "tls")]
      Self::Tls(io) => io.shutdown().await,
    }
  }
}

impl<D: ConnDriver> AsyncWriteRentVec for IoStream<D>
where
  D::Sock: AsKtlsFd,
{
  async fn write_vec<B: IoVecBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    match self {
      Self::Tcp(io) => io.write_vec(buf).await,
      Self::Ktls(ktls) => ktls.io.write_vec(buf).await,
      #[cfg(feature = "uds")]
      Self::Uds(_) => (Err(vec_unsupported()), buf),
      #[cfg(feature = "tls")]
      Self::Tls(io) => io.write_vec(buf).await,
    }
  }
}

/// Optional zero-copy managed receive capability for framed channels.
///
/// Plain TCP returns slices directly from the driver's managed buffer ring so
/// complete frames avoid both readiness polls and `BufPool` leases. UDS and
/// TLS keep the default fallback to caller-supplied `AsyncReadRent` buffers.
pub trait ManagedFrameRead {
  /// Whether this transport exposes a managed receive window.
  #[inline]
  fn supports_managed_read(&self) -> bool {
    false
  }

  /// Returns unread bytes from the pending managed receive window without
  /// consuming or releasing the underlying buffer.
  #[inline]
  fn managed_buffered_slice(&self) -> &[u8] {
    &[]
  }

  /// Fills the managed receive window and returns its unread slice, or
  /// `Ok(None)` when the transport uses `AsyncReadRent`.
  fn fill_managed_buf(&mut self) -> impl Future<Output = IoResult<Option<&[u8]>>> {
    async { Ok(None) }
  }

  /// Retires `amt` bytes from the pending managed receive window.
  #[inline]
  fn consume_managed(&mut self, _amt: usize) {}
}

impl<D: ConnDriver> ManagedFrameRead for IoStream<D>
where
  D::Sock: AsKtlsFd,
{
  #[inline]
  fn supports_managed_read(&self) -> bool {
    matches!(self, Self::Tcp(_))
  }

  #[inline]
  fn managed_buffered_slice(&self) -> &[u8] {
    match self {
      Self::Tcp(io) => io.buffered_slice(),
      Self::Ktls(_) => &[],
      #[cfg(feature = "tls")]
      Self::Tls(_) => &[],
      #[cfg(feature = "uds")]
      Self::Uds(_) => &[],
    }
  }

  async fn fill_managed_buf(&mut self) -> IoResult<Option<&[u8]>> {
    match self {
      Self::Tcp(io) => io.fill_buf().await.map(Some),
      Self::Ktls(_) => Ok(None),
      #[cfg(feature = "tls")]
      Self::Tls(_) => Ok(None),
      #[cfg(feature = "uds")]
      Self::Uds(_) => Ok(None),
    }
  }

  #[inline]
  fn consume_managed(&mut self, amt: usize) {
    if let Self::Tcp(io) = self {
      io.consume(amt);
    }
  }
}

impl<D: TcpDriver> ManagedFrameRead for TcpStream<D> {
  #[inline]
  fn supports_managed_read(&self) -> bool {
    true
  }

  #[inline]
  fn managed_buffered_slice(&self) -> &[u8] {
    self.buffered_slice()
  }

  async fn fill_managed_buf(&mut self) -> IoResult<Option<&[u8]>> {
    self.fill_buf().await.map(Some)
  }

  #[inline]
  fn consume_managed(&mut self, amt: usize) {
    self.consume(amt);
  }
}

#[cfg(feature = "uds")]
impl<D: UdsDriver> ManagedFrameRead for UnixStream<D> {}

#[cfg(feature = "tls")]
impl<D: TcpDriver> ManagedFrameRead for TlsStream<TcpStream<D>> where D::Sock: AsKtlsFd {}

/// Dehydrated TCP transport and parked TLS state for idle parking.
pub struct IdleTransport<D: TcpDriver> {
  /// Plain TCP transport below TLS.
  pub io: TcpStream<D>,
  /// Parked TLS mode and optional userspace state.
  pub tls: IdleTls,
  /// Per-core buffer pool associated with this connection.
  pub pool: Rc<BufPool>,
}

/// Protocol-agnostic network connection with peer metadata, SNI, and ALPN.
pub struct NetConn<D: ConnDriver>
where
  D::Sock: AsKtlsFd,
{
  /// Peer address; `None` for a local socket.
  pub peer: Option<SocketAddr>,
  /// Active plain, UDS, or TLS transport.
  pub io: IoStream<D>,
  /// Per-core buffer pool.
  pub pool: Rc<BufPool>,
  /// Client SNI hostname captured during TLS negotiation, if any.
  sni: Option<Box<str>>,
  /// Negotiated ALPN protocol identifier captured during TLS negotiation, if any.
  alpn: Option<Box<[u8]>>,
}

impl<D: ConnDriver> NetConn<D>
where
  D::Sock: AsKtlsFd,
{
  /// Wraps a transport into a [`NetConn`], capturing ALPN if already TLS.
  pub fn new(peer: Option<SocketAddr>, io: IoStream<D>, pool: Rc<BufPool>) -> Self {
    let alpn = io.alpn_protocol().map(Box::from);
    Self {
      peer,
      io,
      pool,
      sni: None,
      alpn,
    }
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
  /// Returns [`Error::NotTcp`] for UDS, [`Error::State`] if already upgraded,
  /// or the TLS handshake failure.
  #[cfg(feature = "tls")]
  pub async fn upgrade_tls(self, slot: &TlsAcceptorSlot) -> Result<Self> {
    let stream = match self.io {
      IoStream::Tcp(stream) => stream,
      #[cfg(feature = "uds")]
      IoStream::Uds(_) => return Err(Error::NotTcp),
      IoStream::Tls(_) | IoStream::Ktls(_) => {
        return Err(Error::State("connection is already TLS"));
      }
    };
    let acceptor = slot.get();
    let (tls, sni) = acceptor.accept_with_sni(stream).await?;
    let alpn = TlsAcceptorSlot::negotiated_alpn(tls.alpn_protocol());
    Ok(Self {
      peer: self.peer,
      io: IoStream::Tls(tls),
      pool: self.pool,
      sni,
      alpn,
    })
  }

  /// Dehydrates this connection into its raw TCP handle and parked TLS state.
  ///
  /// # Errors
  ///
  /// Returns [`Error::IdleWouldBlock`] when unread data remains buffered in the
  /// transport, and [`Error::NotTcp`] for UDS.
  pub fn into_idle_transport(self) -> Result<IdleTransport<D>> {
    self.io.into_idle(self.pool)
  }

  /// Rebuilds a connection from a dehydrated transport.
  #[must_use]
  pub fn from_idle_transport(peer: Option<SocketAddr>, transport: IdleTransport<D>) -> Self {
    let pool = transport.pool.clone();
    Self::new(peer, IoStream::from_idle(transport), pool)
  }
}
