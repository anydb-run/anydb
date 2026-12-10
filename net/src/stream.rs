//! Plain TCP, local socket and TLS transports with ALPN/SNI capture and idle dehydration.

use std::{net::SocketAddr, rc::Rc};

use anydb_engine_spi::IdleTls;
use hio::{
  IoError, IoResult,
  buf::{
    AsyncReadRent, AsyncWriteRent, BufPool, BufResult, IoBuf, IoBufMut, IoVecBuf, IoVecBufMut,
  },
  net::{AsDriverSock, AsyncReadable},
  tcp::TcpStream,
  tls::TlsStream,
  uds::UnixStream,
};
use hio_trait::TcpDriver;

use crate::{
  error::{Error, Result},
  tls::TlsAcceptorSlot,
};

/// Linux `EIO` raised by a kTLS read that hit the peer's `close_notify`.
#[cfg(target_os = "linux")]
const KTLS_CLOSE_NOTIFY_EIO: i32 = 5;

/// Whether a kernel-offloaded read failed because the peer sent `close_notify`.
///
/// kTLS surfaces control records through the error queue, not as data. A
/// transport that cannot read that queue reports `EIO` at the record boundary,
/// which is a clean end of stream rather than a transport failure. The check is
/// only meaningful after [`IoStream::is_ktls_offloaded`] returns true, and it
/// is restricted to Linux because other platforms use code 5 for unrelated
/// errors.
#[inline]
pub fn is_ktls_close_notify(err: &IoError) -> bool {
  ktls_close_raw(err.raw_os_error())
}

/// Whether a raw operating-system code represents a kTLS `close_notify`.
///
/// Shared with the idle fast path, which carries a standard I/O error rather
/// than the allocation-free driver error.
#[inline]
pub(crate) fn ktls_close_raw(raw: Option<i32>) -> bool {
  #[cfg(target_os = "linux")]
  {
    raw == Some(KTLS_CLOSE_NOTIFY_EIO)
  }
  #[cfg(not(target_os = "linux"))]
  {
    let _ = raw;
    false
  }
}

/// Transport selected after startup negotiation.
///
/// Every variant implements the hio ownership-lending contracts, so protocol
/// channels see a single stream type whether the connection is TCP, a local
/// socket or a TCP connection upgraded to TLS. [`Self::Ktls`] is the
/// kernel-offloaded form: it carries no userspace TLS state but still reports
/// itself as TLS so `close_notify` keeps translating to a clean end of stream.
pub enum IoStream {
  /// Plaintext TCP connection.
  Tcp(TcpStream),
  /// Unix domain socket connection.
  Uds(UnixStream),
  /// TCP connection upgraded to TLS.
  Tls(TlsStream<TcpStream>),
  /// TCP connection whose TLS records are protected by the kernel.
  Ktls(TcpStream),
}

impl IoStream {
  /// Whether the connection negotiated TLS.
  #[inline]
  pub const fn is_tls(&self) -> bool {
    matches!(self, Self::Tls(_) | Self::Ktls(_))
  }

  /// Whether record protection belongs to the kernel.
  #[inline]
  pub fn is_ktls_offloaded(&self) -> bool {
    match self {
      Self::Tls(io) => io.is_ktls_offloaded(),
      Self::Ktls(_) => true,
      Self::Tcp(_) | Self::Uds(_) => false,
    }
  }

  /// Application protocol negotiated during the TLS handshake, if any.
  #[inline]
  pub(crate) fn alpn_protocol(&self) -> Option<&[u8]> {
    match self {
      Self::Tls(io) => io.alpn_protocol(),
      Self::Tcp(_) | Self::Uds(_) | Self::Ktls(_) => None,
    }
  }

  /// Whether unread bytes live only in the socket's managed read window.
  ///
  /// A userspace TLS record machine keeps the decrypted plaintext, the unread
  /// ciphertext and a peer close inside its detached TLS state, which
  /// dehydration hands over intact beside the transport. Only bytes parked
  /// below it in the socket window would be dropped when the idle pool rebuilds
  /// the socket from its raw descriptor, so the check must not include the TLS
  /// state itself.
  #[inline]
  fn has_transport_buffered_read(&self) -> bool {
    match self {
      Self::Tcp(io) | Self::Ktls(io) => io.has_buffered_read(),
      Self::Tls(io) => io.get_ref().has_buffered_read(),
      Self::Uds(_) => false,
    }
  }
}

impl AsyncReadable for IoStream {
  #[inline]
  fn has_buffered_read(&self) -> bool {
    match self {
      Self::Tcp(io) | Self::Ktls(io) => io.has_buffered_read(),
      // The inherent `TlsStream` method only inspects the userspace record
      // machine; the trait implementation also checks the underlying transport,
      // which is the only buffer left once kTLS owns the record protection.
      Self::Tls(io) => <TlsStream<TcpStream> as AsyncReadable>::has_buffered_read(io),
      // A local socket readiness probe is issued explicitly via the driver.
      Self::Uds(_) => false,
    }
  }

  async fn readable(&self) -> IoResult<()> {
    match self {
      Self::Tcp(io) | Self::Ktls(io) => io.readable().await,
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
      Self::Ktls(io) => {
        let (res, buf) = io.read(buf).await;
        let res = match res {
          Err(err) if is_ktls_close_notify(&err) => Ok(0),
          other => other,
        };
        (res, buf)
      }
      Self::Tls(io) => {
        let (res, buf) = io.read(buf).await;
        // `TlsStream::read` may offload inside this very call, so the state is
        // read after the transfer instead of before it.
        let res = match res {
          Err(err) if io.is_ktls_offloaded() && is_ktls_close_notify(&err) => Ok(0),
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
      Self::Ktls(io) => {
        let (res, buf) = io.read_vec(buf).await;
        let res = match res {
          Err(err) if is_ktls_close_notify(&err) => Ok(0),
          other => other,
        };
        (res, buf)
      }
      Self::Tls(io) => {
        let (res, buf) = io.read_vec(buf).await;
        let res = match res {
          Err(err) if io.is_ktls_offloaded() && is_ktls_close_notify(&err) => Ok(0),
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
      Self::Tcp(io) | Self::Ktls(io) => io.write(buf).await,
      Self::Uds(io) => io.write(buf).await,
      Self::Tls(io) => io.write(buf).await,
    }
  }

  async fn write_vec<B: IoVecBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    match self {
      Self::Tcp(io) | Self::Ktls(io) => io.write_vec(buf).await,
      Self::Uds(io) => io.write_vec(buf).await,
      Self::Tls(io) => io.write_vec(buf).await,
    }
  }

  async fn flush(&mut self) -> IoResult<()> {
    match self {
      Self::Tcp(io) | Self::Ktls(io) => io.flush().await,
      Self::Uds(io) => io.flush().await,
      Self::Tls(io) => io.flush().await,
    }
  }

  async fn shutdown(&mut self) -> IoResult<()> {
    match self {
      Self::Tcp(io) | Self::Ktls(io) => io.shutdown().await,
      Self::Uds(io) => io.shutdown().await,
      Self::Tls(io) => io.shutdown().await,
    }
  }
}

/// Dehydrated TCP transport and parked TLS state for idle parking.
pub struct IdleTransport {
  /// Plain TCP transport below TLS.
  pub io: TcpStream,
  /// Parked TLS mode and optional userspace state.
  pub tls: IdleTls,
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
      IoStream::Tls(_) | IoStream::Ktls(_) => {
        return Err(Error::State("connection is already TLS"));
      }
    };
    let acceptor = slot.get();
    let (tls, sni) = acceptor.accept_with_sni(stream).await?;
    let alpn = slot.negotiated_alpn(tls.alpn_protocol(), tls.is_ktls_offloaded());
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
  /// Returns [`Error::IdleWouldBlock`] when unread bytes remain in the socket's
  /// managed read window or kTLS cannot yield the socket, and [`Error::NotTcp`]
  /// for UDS. Userspace TLS state travels with the transport, so decrypted or
  /// record bytes parked inside it do not block dehydration.
  pub fn into_idle_transport(self) -> Result<IdleTransport> {
    if self.io.has_transport_buffered_read() {
      return Err(Error::IdleWouldBlock);
    }
    let Self { io, pool, .. } = self;
    match io {
      IoStream::Tcp(io) => Ok(IdleTransport {
        io,
        tls: IdleTls::Plain,
        pool,
      }),
      IoStream::Ktls(io) => Ok(IdleTransport {
        io,
        tls: IdleTls::Ktls,
        pool,
      }),
      IoStream::Uds(_) => Err(Error::NotTcp),
      IoStream::Tls(tls) => {
        if tls.is_ktls_offloaded() {
          match tls.into_inner_ktls() {
            Ok(io) => Ok(IdleTransport {
              io,
              tls: IdleTls::Ktls,
              pool,
            }),
            Err(_) => Err(Error::IdleWouldBlock),
          }
        } else {
          let (io, state) = tls.into_parts();
          Ok(IdleTransport {
            io,
            tls: IdleTls::UserTls(Box::new(state)),
            pool,
          })
        }
      }
    }
  }

  /// Rebuilds a connection from a dehydrated transport.
  pub fn from_idle_transport(peer: Option<SocketAddr>, transport: IdleTransport) -> Self {
    let io = match transport.tls {
      IdleTls::Plain => IoStream::Tcp(transport.io),
      IdleTls::Ktls => IoStream::Ktls(transport.io),
      IdleTls::UserTls(state) => IoStream::Tls(TlsStream::from_parts(transport.io, *state)),
    };
    Self::new(peer, io, transport.pool)
  }
}
