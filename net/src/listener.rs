//! Per-core TCP and Unix domain socket listeners with socket option tuning.

use core::time::Duration;
use std::{
  net::SocketAddr,
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_engine_spi::RawConn;
use hio::{
  buf::BufPool,
  net::{NetCore, SockKeepAlive, SockOpt, ToSockAddr},
  tcp::{DEFAULT_BACKLOG, TcpListener},
  uds::UnixListener,
};
use hio_trait::{AsDriverSock, NetExtDriver};

use crate::{
  error::{Error, Result},
  stream::{IoStream, NetConn},
  tls::TlsAcceptorSlot,
};

/// Socket-level tuning applied to a [`NetListener`] and accepted TCP streams.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListenerCfg {
  /// Disable Nagle's algorithm on accepted TCP streams.
  pub nodelay: bool,
  /// `TCP_DEFER_ACCEPT` timeout of the listening socket, in seconds.
  pub tcp_defer_accept: Option<u32>,
  /// Keep-alive probe schedule applied to accepted TCP streams.
  pub keep_alive: Option<SockKeepAlive>,
  /// `TCP_USER_TIMEOUT` bounding an unacknowledged write, per connection.
  pub tcp_user_timeout: Option<Duration>,
}

impl Default for ListenerCfg {
  fn default() -> Self {
    Self {
      nodelay: true,
      tcp_defer_accept: None,
      keep_alive: None,
      tcp_user_timeout: None,
    }
  }
}

/// Bound handle of the selected address family.
enum ListenerKind {
  /// TCP listener.
  Tcp(TcpListener),
  /// Unix domain socket listener and its path.
  Uds {
    /// Bound handle.
    listener: UnixListener,
    /// Path the listener owns.
    path: PathBuf,
  },
}

/// Protocol-agnostic per-core TCP or Unix domain socket listener.
pub struct NetListener {
  /// Bound handle and its address family.
  kind: ListenerKind,
  /// Socket tuning applied at bind and accept time.
  cfg: ListenerCfg,
  /// Per-core buffer pool shared by accepted connections.
  pool: Rc<BufPool>,
}

impl NetListener {
  /// Binds and listens on a TCP address on the calling core with address/port reuse.
  ///
  /// # Errors
  ///
  /// Forwards the bind, listen or address resolution failure.
  pub fn bind_tcp(core: NetCore, addr: impl ToSockAddr, cfg: ListenerCfg) -> Result<Self> {
    let pool = core.shared_pool();
    let mut opt = SockOpt::new()
      .with_reuse_addr_port()
      .with_nodelay(cfg.nodelay);
    if let Some(secs) = cfg.tcp_defer_accept {
      opt = opt.with_tcp_defer_accept(secs);
    }
    let listener = TcpListener::bind_with_opt(core, addr, &opt, DEFAULT_BACKLOG)?;
    Ok(Self {
      kind: ListenerKind::Tcp(listener),
      cfg,
      pool,
    })
  }

  /// Binds a Unix domain socket on the calling core.
  ///
  /// # Errors
  ///
  /// Forwards the bind or listen failure.
  pub fn bind_uds(core: NetCore, path: impl AsRef<Path>, cfg: ListenerCfg) -> Result<Self> {
    let pool = core.shared_pool();
    let path = path.as_ref().to_path_buf();
    let listener = UnixListener::bind(core, &path)?;
    Ok(Self {
      kind: ListenerKind::Uds { listener, path },
      cfg,
      pool,
    })
  }

  /// Local TCP address the listener is bound to.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NotTcp`] for a local-socket listener and forwards driver errors.
  pub fn tcp_addr(&self) -> Result<SocketAddr> {
    match &self.kind {
      ListenerKind::Tcp(listener) => Ok(listener.local_addr()?),
      ListenerKind::Uds { .. } => Err(Error::NotTcp),
    }
  }

  /// Path of a local-socket listener, or `None` for TCP.
  #[inline]
  pub fn uds_path(&self) -> Option<&Path> {
    match &self.kind {
      ListenerKind::Tcp(_) => None,
      ListenerKind::Uds { path, .. } => Some(path),
    }
  }

  /// Shared per-core buffer pool associated with this listener.
  #[inline]
  pub fn pool(&self) -> &Rc<BufPool> {
    &self.pool
  }

  /// Accepts one raw connection and applies configured socket options.
  ///
  /// # Errors
  ///
  /// Forwards the accept or `nodelay` error.
  pub async fn accept_raw(&self) -> Result<RawConn> {
    match &self.kind {
      ListenerKind::Tcp(listener) => {
        let (stream, peer) = listener.accept().await?;
        if let Some(keep_alive) = self.cfg.keep_alive {
          let driver = stream.driver().as_ref();
          if let Err(err) = NetExtDriver::set_keepalive(driver, stream.driver_sock(), keep_alive) {
            log::debug!("anydb_net: keep-alive unavailable: {err:?}");
          }
        }
        if let Some(dur) = self.cfg.tcp_user_timeout
          && let Err(err) = stream.set_tcp_user_timeout(dur)
        {
          log::debug!("anydb_net: TCP_USER_TIMEOUT unavailable: {err:?}");
        }
        if self.cfg.nodelay
          && let Err(err) = stream.set_nodelay(true)
        {
          // A peer that already reset the connection must not turn into an
          // accept-loop stall; the listening socket already requested nodelay,
          // so the accepted stream normally inherits it.
          log::debug!("anydb_net: TCP_NODELAY unavailable: {err:?}");
        }
        Ok(RawConn::Tcp(stream, peer))
      }
      ListenerKind::Uds { listener, .. } => Ok(RawConn::Uds(listener.accept().await?)),
    }
  }

  /// Accepts one plaintext connection wrapped in [`NetConn`].
  ///
  /// # Errors
  ///
  /// Forwards any accept failure.
  pub async fn accept_plain(&self) -> Result<NetConn> {
    match self.accept_raw().await? {
      RawConn::Tcp(stream, peer) => Ok(NetConn::new(
        Some(peer),
        IoStream::Tcp(stream),
        Rc::clone(&self.pool),
      )),
      RawConn::Uds(stream) => Ok(NetConn::new(
        None,
        IoStream::Uds(stream),
        Rc::clone(&self.pool),
      )),
    }
  }

  /// Accepts one connection and immediately upgrades it to TLS.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NotTcp`] on a UDS listener or forwards accept/TLS errors.
  pub async fn accept_tls(&self, slot: &TlsAcceptorSlot) -> Result<NetConn> {
    if matches!(&self.kind, ListenerKind::Uds { .. }) {
      return Err(Error::NotTcp);
    }
    self.accept_plain().await?.upgrade_tls(slot).await
  }

  /// Closes the listener and awaits driver completion.
  ///
  /// # Errors
  ///
  /// Forwards the close failure.
  pub async fn close(self) -> Result<()> {
    match self.kind {
      ListenerKind::Tcp(listener) => Ok(listener.close().await?),
      ListenerKind::Uds { listener, .. } => Ok(listener.close().await?),
    }
  }
}
