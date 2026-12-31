//! Per-core TCP and Unix domain socket listener backed by [`hio_conn::NetListener`].

use core::ops::Deref;
use std::path::Path;

use hio_conn::{ListenerCfg, NetListener as HioNetListener};
use hio_net::{NetCore, ToSockAddr};

use crate::{error::Result, rt::PlatDriver, stream::NetConn, tls::TlsAcceptorSlot};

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
  pub fn bind_tcp(
    core: NetCore<PlatDriver>,
    addr: impl ToSockAddr,
    cfg: ListenerCfg,
  ) -> Result<Self> {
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
  pub fn bind_uds(
    core: NetCore<PlatDriver>,
    path: impl AsRef<Path>,
    cfg: ListenerCfg,
  ) -> Result<Self> {
    Ok(Self {
      inner: HioNetListener::bind_uds(core, path, cfg)?,
    })
  }

  /// Exposes the underlying [`hio_conn::NetListener`].
  #[inline]
  pub(crate) fn into_inner(self) -> HioNetListener<PlatDriver> {
    self.inner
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
    Ok(NetConn::from_hio(self.inner.accept_tls(slot).await?))
  }

  /// Closes the listener and awaits driver completion.
  ///
  /// # Errors
  ///
  /// Forwards the close failure.
  #[inline]
  pub async fn close(self) -> Result<()> {
    self.inner.close().await
  }
}

impl Deref for NetListener {
  type Target = HioNetListener<PlatDriver>;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.inner
  }
}
