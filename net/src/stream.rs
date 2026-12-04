//! Plain TCP, local socket and TLS transports with ALPN/SNI capture and idle dehydration.

use std::{net::SocketAddr, rc::Rc};

use hio::{
  IoError, IoResult,
  buf::{
    AsyncReadRent, AsyncWriteRent, BufPool, BufResult, IoBuf, IoBufMut, IoVecBuf, IoVecBufMut,
  },
  net::AsyncReadable,
  tcp::TcpStream,
  uds::UnixStream,
};
use hio_tls::{KtlsState, TlsState, TlsStream};
use hio_trait::{AsDriverSock, TcpDriver};

use crate::{
  error::{Error, Result},
  idle::IdleTlsMode,
  tls::TlsAcceptorSlot,
};

/// Whether a kernel-offloaded read failed because the peer sent `close_notify`.
///
/// kTLS surfaces control records through the error queue, not as data. A
/// transport that cannot read that queue reports `EIO` at the record boundary,
/// which is a clean end of stream rather than a transport failure. The check is
/// only meaningful after [`IoStream::is_ktls_offloaded`] returns true.
#[inline]
pub fn is_ktls_close_notify(err: &IoError) -> bool {
  err.raw_os_error() == Some(5)
}

/// Transport selected after startup negotiation.
///
/// Every variant implements the hio ownership-lending contracts, so protocol
/// channels see a single stream type whether the connection is TCP, a local
/// socket or a TCP connection upgraded to TLS.
pub enum IoStream {
  /// Plaintext TCP connection.
  Tcp(TcpStream),
  /// Unix domain socket connection.
  Uds(UnixStream),
  /// TCP connection upgraded to TLS.
  Tls(TlsStream<TcpStream>),
}

impl IoStream {
  /// Whether the connection negotiated TLS.
  #[inline]
  pub const fn is_tls(&self) -> bool {
    matches!(self, Self::Tls(_))
  }

  /// Kernel offload state of a TLS connection; `None` for a plain transport.
  #[inline]
  pub fn ktls_state(&self) -> Option<KtlsState> {
    match self {
      Self::Tls(io) => Some(io.ktls_state()),
      Self::Tcp(_) | Self::Uds(_) => None,
    }
  }

  /// Whether record protection belongs to the kernel.
  #[inline]
  pub fn is_ktls_offloaded(&self) -> bool {
    match self {
      Self::Tls(io) => io.is_ktls_offloaded(),
      Self::Tcp(_) | Self::Uds(_) => false,
    }
  }

  /// Application protocol negotiated during the TLS handshake, if any.
  #[inline]
  pub fn alpn_protocol(&self) -> Option<&[u8]> {
    match self {
      Self::Tls(io) => io.alpn_protocol(),
      Self::Tcp(_) | Self::Uds(_) => None,
    }
  }
}

impl AsyncReadable for IoStream {
  #[inline]
  fn has_buffered_read(&self) -> bool {
    match self {
      Self::Tcp(io) => io.has_buffered_read(),
      Self::Tls(io) => io.has_buffered_read(),
      // A local socket readiness probe is issued explicitly via the driver.
      Self::Uds(_) => false,
    }
  }

  async fn readable(&self) -> IoResult<()> {
    match self {
      Self::Tcp(io) => io.readable().await,
      Self::Tls(io) => io.readable().await,
      Self::Uds(io) => io.driver().tcp_readable(io.driver_sock()).await,
    }
  }
}

impl AsyncReadRent for IoStream {
  async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
    match self {
      Self::Tcp(io) => io.read(buf).await,
      Self::Uds(io) => io.read(buf).await,
      Self::Tls(io) => {
        let offloaded = io.is_ktls_offloaded();
        let (res, buf) = io.read(buf).await;
        let res = match res {
          Err(err) if offloaded && is_ktls_close_notify(&err) => Ok(0),
          other => other,
        };
        (res, buf)
      }
    }
  }

  async fn read_vec<B: IoVecBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
    match self {
      Self::Tcp(io) => io.read_vec(buf).await,
      Self::Uds(io) => io.read_vec(buf).await,
      Self::Tls(io) => {
        let offloaded = io.is_ktls_offloaded();
        let (res, buf) = io.read_vec(buf).await;
        let res = match res {
          Err(err) if offloaded && is_ktls_close_notify(&err) => Ok(0),
          other => other,
        };
        (res, buf)
      }
    }
  }
}

impl AsyncWriteRent for IoStream {
  async fn write<B: IoBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    match self {
      Self::Tcp(io) => io.write(buf).await,
      Self::Uds(io) => io.write(buf).await,
      Self::Tls(io) => io.write(buf).await,
    }
  }

  async fn write_vec<B: IoVecBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    match self {
      Self::Tcp(io) => io.write_vec(buf).await,
      Self::Uds(io) => io.write_vec(buf).await,
      Self::Tls(io) => io.write_vec(buf).await,
    }
  }

  async fn flush(&mut self) -> IoResult<()> {
    match self {
      Self::Tcp(io) => io.flush().await,
      Self::Uds(io) => io.flush().await,
      Self::Tls(io) => io.flush().await,
    }
  }

  async fn shutdown(&mut self) -> IoResult<()> {
    match self {
      Self::Tcp(io) => io.shutdown().await,
      Self::Uds(io) => io.shutdown().await,
      Self::Tls(io) => io.shutdown().await,
    }
  }
}

/// Dehydrated TCP transport and optional userspace TLS state for idle parking.
pub struct IdleTransport {
  /// Plain TCP transport below TLS.
  pub io: TcpStream,
  /// Userspace TLS state; `None` after kernel offload or for a plain stream.
  pub tls: Option<TlsState>,
  /// Per-core buffer pool associated with this connection.
  pub pool: Rc<BufPool>,
}

/// Protocol-agnostic network connection with peer metadata, SNI and ALPN.
pub struct NetConn {
  /// Peer address; `None` for a local socket.
  pub peer: Option<SocketAddr>,
  /// Active plain, UDS or TLS transport.
  pub io: IoStream,
  /// Per-core buffer pool.
  pub pool: Rc<BufPool>,
  /// Client SNI hostname captured during TLS negotiation, if any.
  sni: Option<Box<str>>,
  /// Negotiated ALPN protocol identifier captured during TLS negotiation, if any.
  alpn: Option<Box<[u8]>>,
}

impl NetConn {
  /// Wraps a transport into a [`NetConn`], capturing ALPN if already TLS.
  pub fn new(peer: Option<SocketAddr>, io: IoStream, pool: Rc<BufPool>) -> Self {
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
  pub fn alpn(&self) -> Option<&[u8]> {
    self.alpn.as_deref()
  }

  /// Whether the connection negotiated TLS.
  #[inline]
  pub const fn is_tls(&self) -> bool {
    self.io.is_tls()
  }

  /// Whether TLS record protection belongs to the kernel.
  #[inline]
  pub fn is_ktls_offloaded(&self) -> bool {
    self.io.is_ktls_offloaded()
  }

  /// Upgrades a plain TCP connection to TLS using `slot`, capturing SNI and ALPN.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NotTcp`] for UDS, [`Error::State`] if already upgraded,
  /// or the TLS handshake failure.
  pub async fn upgrade_tls(self, slot: &TlsAcceptorSlot) -> Result<Self> {
    let stream = match self.io {
      IoStream::Tcp(stream) => stream,
      IoStream::Uds(_) => return Err(Error::NotTcp),
      IoStream::Tls(_) => return Err(Error::State("connection is already TLS")),
    };
    let acceptor = slot.get();
    let (tls, sni) = acceptor.accept_with_sni(stream).await?;
    let alpn = tls.alpn_protocol().map(Box::from);
    Ok(Self {
      peer: self.peer,
      io: IoStream::Tls(tls),
      pool: self.pool,
      sni,
      alpn,
    })
  }

  /// Dehydrates this connection into its raw TCP handle and optional TLS state.
  ///
  /// # Errors
  ///
  /// Returns [`Error::IdleWouldBlock`] when unread data remains buffered in the
  /// transport or kTLS cannot yield the socket, and [`Error::NotTcp`] for UDS.
  pub fn into_idle_transport(self) -> Result<(IdleTransport, IdleTlsMode)> {
    if self.io.has_buffered_read() {
      return Err(Error::IdleWouldBlock);
    }
    let Self { io, pool, .. } = self;
    match io {
      IoStream::Tcp(io) => Ok((
        IdleTransport {
          io,
          tls: None,
          pool,
        },
        IdleTlsMode::Plain,
      )),
      IoStream::Tls(tls) => {
        if tls.is_ktls_offloaded() {
          match tls.into_inner_ktls() {
            Ok(io) => Ok((
              IdleTransport {
                io,
                tls: None,
                pool,
              },
              IdleTlsMode::Ktls,
            )),
            Err(_) => Err(Error::IdleWouldBlock),
          }
        } else {
          let (io, state) = tls.into_parts();
          Ok((
            IdleTransport {
              io,
              tls: Some(state),
              pool,
            },
            IdleTlsMode::UserTls,
          ))
        }
      }
      IoStream::Uds(_) => Err(Error::NotTcp),
    }
  }

  /// Rebuilds a connection from a dehydrated transport.
  pub fn from_idle_transport(peer: Option<SocketAddr>, transport: IdleTransport) -> Self {
    let io = match transport.tls {
      Some(state) => IoStream::Tls(TlsStream::from_parts(transport.io, state)),
      None => IoStream::Tcp(transport.io),
    };
    Self::new(peer, io, transport.pool)
  }
}
