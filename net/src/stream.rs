//! Protocol-agnostic socket and TLS connection wrappers backed by `hio_conn`.

use std::{
  net::SocketAddr,
  ops::{Deref, DerefMut},
  rc::Rc,
};

use anydb_spi_net::IdleTls as SpiIdleTls;
use hio_buf::BufPool;
use hio_conn::{
  IdleTls as HioIdleTls, IdleTransport as HioIdleTransport, IoStream, NetConn as HioNetConn,
};
use hio_tls::TlsState;

use crate::{PlatDriver, Result, TcpStream, UnixStream, tls::TlsAcceptorSlot};

/// Compact TLS payload of one parked connection.
pub type IdleTls = SpiIdleTls<Box<TlsState>>;

#[inline]
pub(crate) fn into_hio_tls(tls: IdleTls) -> HioIdleTls {
  match tls {
    IdleTls::Plain => HioIdleTls::Plain,
    IdleTls::Ktls => HioIdleTls::Ktls,
    IdleTls::UserTls(state) => HioIdleTls::UserTls(state),
  }
}

#[inline]
pub(crate) fn from_hio_tls(tls: HioIdleTls) -> IdleTls {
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
  sni: Option<Box<str>>,
  alpn: Option<Box<[u8]>>,
}

impl NetConn {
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
  pub async fn upgrade_tls(self, slot: &TlsAcceptorSlot) -> Result<Self> {
    let conn = HioNetConn::new(self.peer, self.io, self.pool)
      .upgrade_tls(slot)
      .await?;
    Ok(Self::from_hio(conn))
  }

  /// Dehydrates this connection into its raw TCP handle and parked TLS state.
  pub fn into_idle_transport(self) -> Result<IdleTransport> {
    let transport = HioNetConn::new(self.peer, self.io, self.pool).into_idle_transport()?;
    Ok(IdleTransport {
      io: transport.io,
      tls: from_hio_tls(transport.tls),
      pool: transport.pool,
    })
  }

  /// Rebuilds a connection from a dehydrated transport.
  #[must_use]
  pub fn from_idle_transport(peer: Option<SocketAddr>, transport: IdleTransport) -> Self {
    Self::from_hio(HioNetConn::from_idle_transport(
      peer,
      HioIdleTransport {
        io: transport.io,
        tls: into_hio_tls(transport.tls),
        pool: transport.pool,
      },
    ))
  }
}

macro_rules! net_stream_wrapper {
  ($(#[$doc:meta])* $name:ident, $inner:ty) => {
    $(#[$doc])*
    pub struct $name(pub $inner);

    impl $name {
      /// Wraps the underlying `hio` stream.
      #[inline]
      #[must_use]
      pub const fn new(inner: $inner) -> Self {
        Self(inner)
      }

      /// Extracts the underlying `hio` stream.
      #[inline]
      #[must_use]
      pub fn into_inner(self) -> $inner {
        self.0
      }
    }

    impl From<$inner> for $name {
      #[inline]
      fn from(inner: $inner) -> Self {
        Self(inner)
      }
    }

    impl From<$name> for $inner {
      #[inline]
      fn from(stream: $name) -> Self {
        stream.0
      }
    }

    impl Deref for $name {
      type Target = $inner;

      #[inline]
      fn deref(&self) -> &Self::Target {
        &self.0
      }
    }

    impl DerefMut for $name {
      #[inline]
      fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
      }
    }
  };
}

net_stream_wrapper!(
  /// Thin newtype wrapper over `hio::tcp::TcpStream`.
  NetTcpStream,
  TcpStream
);
net_stream_wrapper!(
  /// Thin newtype wrapper over `hio::uds::UnixStream`.
  NetUdsStream,
  UnixStream
);
