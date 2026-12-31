//! Static `hio_srv` assembly bound to the active platform driver.
//!
//! The protocol package stays below this facade and generic over its driver.
//! This module fixes the driver to [`PlatDriver`] and adds the two
//! runtime-aware entry points that need the facade's thread-local driver
//! lookup, so application code keeps the ergonomic `Server::bind` and
//! `with_ctrl_c` spelling without an upward dependency from `hio_srv`.
//!
//! Export boundary: this facade names the application-facing server types
//! (`Server`, routing/response vocabulary, middleware and shared response/trace
//! helpers). Everything else is imported from its defining crate.

use core::net::SocketAddr;

#[cfg(feature = "srv-cert")]
pub use hio_cert::{
  CertError, CertStore, CertStoreCfg, Clock, SharedCfg, SharedQuicServerConfig, StaticCert,
  SweepHandle, SystemClock,
};
#[cfg(feature = "srv-cert")]
pub use hio_cert_trait::{CertBundle, CertChain, CertLoader, CertScope, ExpiredCert, PrivateKey};
#[cfg(feature = "srv-h3")]
pub use hio_h3::{ALPN_H3, H3ConnCfg};
pub use hio_http_base::{
  grammar::DEFAULT_MAX_FIELD_CNT,
  vocab::{Method, StatusCode},
};
// `Method` and `StatusCode` are the same `hio_http_base::vocab` types the
// request facade re-exports, so one value matches both sides.
pub use hio_http1::{BodyMode, DEFAULT_MAX_HEAD_LEN, H1Cfg};
use hio_net::{NetCore, ToSockAddr};
#[cfg(feature = "srv-h3")]
pub use hio_quic::{EndpointCfg, ServerCfg};
#[cfg(feature = "srv-h3")]
pub use hio_srv::H3Cfg;
#[cfg(feature = "srv-mw")]
pub use hio_srv::mw::{
  BearerAuthLayer, BearerAuthLayerSvc, BodyLimit, BodyLimitSvc, Cors, CorsOrigin, DurFmt, Ip,
  RealIp, TraceLog, ct_eq, real_ip_of, set_real_ip, verify_bearer,
};
#[cfg(feature = "srv-h2")]
pub use hio_srv::{ALPN_PROTOCOL_H2, ALPN_PROTOCOL_HTTP11};
pub use hio_srv::{
  ALT_SVC_MAX_AGE, AttrValue, Body, ChunkSendErr, ChunkTx, Ctx, DEFAULT_BODY_TIMEOUT,
  DEFAULT_DRAIN_TIMEOUT, DEFAULT_HEAD_TIMEOUT, DEFAULT_MAX_BODY_LEN, DEFAULT_MAX_REQUEST,
  DEFAULT_MAX_STREAM_LIMIT, DEFAULT_READ_TIMEOUT, Fallback, H1Conn, Handler, HeaderLi, HeaderPair,
  IntoResponse, Layer, Merge, MethodFilter, Nest, NoRoute, PeerAddr, ReqBody, RequestHead,
  Response, Result, RouteNode, Router, Server as RawServer, Service, ServiceFn, SrvCfg, SrvError,
  StreamBody, StreamClosed, StreamDone, StreamOutcome, Version, WithFallback,
};
#[cfg(any(
  feature = "compress-zstd",
  feature = "compress-br",
  feature = "compress-gzip"
))]
pub use hio_srv::{CompressCfg, CompressLayer};
#[cfg(feature = "sync")]
use hio_sync::AbortToken;
use hio_trait::IoResult;

#[cfg(feature = "srv-tls")]
use crate::tls::TlsAcceptor;
use crate::{
  rt::{PlatDriver, current_net_core},
  signal::ShutdownFlag,
  tcp::TcpListener,
};

/// HTTP server bound to the active platform driver.
///
/// Every method delegates to [`hio_srv::Server`] with the driver fixed to
/// [`PlatDriver`]. The inner value stays reachable through [`Server::as_inner`]
/// and [`Server::into_inner`] for the driver-explicit API.
pub struct Server(RawServer<PlatDriver>);

impl Server {
  /// Binds a listener on the current runtime.
  ///
  /// # Errors
  ///
  /// Returns the address parse, driver open, bind or listen failure, or panics
  /// outside an active runtime, mirroring `current_net_core`.
  #[inline]
  pub fn bind(addr: impl ToSockAddr) -> IoResult<Self> {
    Self::on(current_net_core(), addr)
  }

  /// Binds a listener on an explicit network core.
  ///
  /// # Errors
  ///
  /// Returns the address parse, driver open, bind or listen failure.
  #[inline]
  pub fn on(core: NetCore<PlatDriver>, addr: impl ToSockAddr) -> IoResult<Self> {
    Ok(Self(RawServer::on(core, addr)?))
  }

  /// Wraps an already bound listener with the default configuration.
  #[inline]
  pub fn with_listener(listener: TcpListener) -> Self {
    Self(RawServer::with_listener(listener))
  }

  /// Installs a Ctrl+C / `SIGTERM` shutdown latch.
  ///
  /// [`Server::serve`] arms exactly one signal watch for the latch, so this
  /// method itself registers no signal task.
  #[must_use]
  #[inline]
  pub fn with_ctrl_c(self) -> Self {
    self.with_shutdown_flag(ShutdownFlag::new())
  }

  /// Replaces the server tuning.
  #[must_use]
  #[inline]
  pub fn cfg(self, cfg: SrvCfg) -> Self {
    Self(self.0.cfg(cfg))
  }

  /// Sets the shutdown latch observed by the accept loop and every connection.
  #[must_use]
  #[inline]
  pub fn with_shutdown_flag(self, flag: ShutdownFlag) -> Self {
    Self(self.0.with_shutdown_flag(flag))
  }

  /// Sets the cooperative abort token observed by the accept loop and every connection.
  #[cfg(feature = "sync")]
  #[must_use]
  #[inline]
  pub fn with_abort_token(self, abort: AbortToken) -> Self {
    Self(self.0.with_abort_token(abort))
  }

  /// Advertises an HTTP/3 port in `Alt-Svc`.
  #[must_use]
  #[inline]
  pub fn with_alt_svc(self, port: u16) -> Self {
    Self(self.0.with_alt_svc(port))
  }

  /// Installs the server-side TLS acceptor.
  #[cfg(feature = "srv-tls")]
  #[must_use]
  #[inline]
  pub fn with_tls(self, acceptor: TlsAcceptor) -> Self {
    Self(self.0.with_tls(acceptor))
  }

  /// Returns the bound local address.
  ///
  /// # Errors
  ///
  /// Returns the driver lookup failure.
  #[inline]
  pub fn local_addr(&self) -> IoResult<SocketAddr> {
    self.0.local_addr()
  }

  /// Borrows the driver-explicit inner server.
  #[inline]
  pub fn as_inner(&self) -> &RawServer<PlatDriver> {
    &self.0
  }

  /// Unwraps the driver-explicit inner server.
  #[inline]
  pub fn into_inner(self) -> RawServer<PlatDriver> {
    self.0
  }

  /// Accepts connections and dispatches each to `router`.
  ///
  /// # Errors
  ///
  /// Returns the accept failure; a connection failure closes only its own
  /// connection.
  pub async fn serve<S, C>(self, router: Router<S, C>) -> IoResult<()>
  where
    S: 'static,
    C: Service<S> + 'static,
  {
    self.0.serve(router).await
  }

  /// Serves HTTP/1.1 over TCP and HTTP/3 over UDP on the same address.
  ///
  /// The TCP side also speaks HTTP/2 when the `srv-h2` feature is enabled;
  /// without it an `h2` ALPN connection is closed after the handshake.
  ///
  /// # Errors
  ///
  /// Returns the UDP bind, QUIC endpoint creation or TCP accept failure.
  #[cfg(feature = "srv-h3")]
  pub async fn serve_h3<S, C>(self, router: Router<S, C>, h3: H3Cfg) -> IoResult<()>
  where
    S: 'static,
    C: Service<S> + 'static,
  {
    self.0.serve_h3(router, h3).await
  }
}
