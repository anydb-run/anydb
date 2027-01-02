//! Per-core TCP and Unix domain socket listener backed by `hio_conn::NetListener`.

use core::ops::Deref;
use std::path::Path;

use hio_conn::{ListenerCfg, NetListener as HioNetListener};
use hio_net::ToSockAddr;

use crate::{NetCore, PlatDriver, Result, stream::NetConn, tls::TlsAcceptorSlot};

/// Protocol-agnostic per-core TCP or Unix domain socket listener.
pub struct NetListener(HioNetListener<PlatDriver>);

impl NetListener {
  /// Binds and listens on a TCP address on the calling core with address/port reuse.
  #[inline]
  pub fn bind_tcp(core: NetCore, addr: impl ToSockAddr, cfg: ListenerCfg) -> Result<Self> {
    Ok(Self(HioNetListener::bind_tcp(core, addr, cfg)?))
  }

  /// Binds and listens on a Unix domain socket path on the calling core.
  #[inline]
  pub fn bind_uds(core: NetCore, path: impl AsRef<Path>, cfg: ListenerCfg) -> Result<Self> {
    Ok(Self(HioNetListener::bind_uds(core, path, cfg)?))
  }

  #[inline]
  pub(crate) fn into_inner(self) -> HioNetListener<PlatDriver> {
    self.0
  }

  /// Accepts one plaintext connection wrapped in [`NetConn`].
  #[inline]
  pub async fn accept_plain(&self) -> Result<NetConn> {
    Ok(NetConn::from_hio(self.0.accept_plain().await?))
  }

  /// Accepts one connection and immediately upgrades it to TLS.
  #[inline]
  pub async fn accept_tls(&self, slot: &TlsAcceptorSlot) -> Result<NetConn> {
    Ok(NetConn::from_hio(self.0.accept_tls(slot).await?))
  }

  /// Closes the listener and awaits driver completion.
  #[inline]
  pub async fn close(self) -> Result<()> {
    self.0.close().await
  }
}

impl Deref for NetListener {
  type Target = HioNetListener<PlatDriver>;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.0
  }
}
