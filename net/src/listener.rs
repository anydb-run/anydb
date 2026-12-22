//! Per-core TCP and Unix domain socket listener backed by [`hio_conn::NetListener`].

use std::{net::SocketAddr, path::Path, rc::Rc};

use anydb_engine_spi::RawConn;
use hio::{
  PlatDriver,
  net::{NetCore, ToSockAddr},
};
use hio_buf::BufPool;
use hio_conn::{ListenerCfg, NetListener as HioNetListener, RawConn as HioRawConn};

use crate::{error::Result, stream::NetConn, tls::TlsAcceptorSlot};

/// Protocol-agnostic per-core TCP or Unix domain socket listener.
pub struct NetListener {
  /// Underlying protocol-agnostic listener.
  inner: HioNetListener<PlatDriver>,
}

impl NetListener {
  /// Binds and listens on a TCP address on the calling core with address/port reuse.
  ///
  /// # Errors
  ///
  /// Returns the socket binding or option failure.
  #[inline]
  pub fn bind_tcp(core: NetCore, addr: impl ToSockAddr, cfg: ListenerCfg) -> Result<Self> {
    Ok(Self {
      inner: HioNetListener::bind_tcp(core, addr, cfg)?,
    })
  }

  /// Binds and listens on a Unix domain socket path on the calling core.
  ///
  /// # Errors
  ///
  /// Returns the socket binding failure.
  #[inline]
  pub fn bind_uds(core: NetCore, path: impl AsRef<Path>, cfg: ListenerCfg) -> Result<Self> {
    Ok(Self {
      inner: HioNetListener::bind_uds(core, path, cfg)?,
    })
  }

  /// Local bound TCP socket address.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NotTcp`](crate::Error::NotTcp) on a UDS listener.
  #[inline]
  pub fn tcp_addr(&self) -> Result<SocketAddr> {
    Ok(self.inner.tcp_addr()?)
  }

  /// Local bound Unix socket path, if this listener is UDS.
  #[inline]
  #[must_use]
  pub fn uds_path(&self) -> Option<&Path> {
    self.inner.uds_path()
  }

  /// Per-core buffer pool shared with connections accepted on this listener.
  #[inline]
  #[must_use]
  pub fn pool(&self) -> &Rc<BufPool> {
    self.inner.pool()
  }

  /// Exposes the underlying [`hio_conn::NetListener`].
  #[inline]
  pub(crate) fn into_inner(self) -> HioNetListener<PlatDriver> {
    self.inner
  }

  /// Accepts one connection before any socket tuning beyond keep-alive/nodelay,
  /// returning the raw [`RawConn`] expected by protocol handshakes.
  ///
  /// # Errors
  ///
  /// Forwards any accept failure.
  pub async fn accept_raw(&self) -> Result<RawConn> {
    match self.inner.accept_raw().await? {
      HioRawConn::Tcp(stream, peer) => Ok(RawConn::Tcp(stream, peer)),
      HioRawConn::Uds(stream) => Ok(RawConn::Uds(stream)),
    }
  }

  /// Accepts one plaintext connection wrapped in [`NetConn`].
  ///
  /// # Errors
  ///
  /// Forwards any accept failure.
  #[inline]
  pub async fn accept_plain(&self) -> Result<NetConn> {
    Ok(NetConn::from_hio(self.inner.accept_plain().await?))
  }

  /// Accepts one connection and immediately upgrades it to TLS.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NotTcp`](crate::Error::NotTcp) on a UDS listener or
  /// forwards accept/TLS errors.
  #[inline]
  pub async fn accept_tls(&self, slot: &TlsAcceptorSlot) -> Result<NetConn> {
    Ok(NetConn::from_hio(
      self.inner.accept_tls(slot.inner()).await?,
    ))
  }

  /// Closes the listener and awaits driver completion.
  ///
  /// # Errors
  ///
  /// Forwards the close failure.
  #[inline]
  pub async fn close(self) -> Result<()> {
    Ok(self.inner.close().await?)
  }
}
