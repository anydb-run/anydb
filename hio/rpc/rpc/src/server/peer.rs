//! Unified mixed-transport server accepting both plaintext CRC32C and mTLS peers.

use std::{net::SocketAddr, time::Duration};

use hio_exec::join;
use hio_quic::{Error as QuicErr, QuicEndpointSet};
use hio_quic_core::error::Error as PlainQuicErr;
use hio_quic_plain::PlainEndpointSet;
use hio_trait::UdpDriver;

use super::{
  dispatch::{ResetWatcher, RpcAcceptConn, RpcServerCore, RpcServerStream, StreamRpcHandler},
  limits::{ServerLimits, ServerMetrics},
  mtls::QuicStreamGuard,
};
use crate::{
  error::{RpcErr, RpcResult},
  peer::{PeerResetWatch, PeerRpcConn, PeerRpcStream},
};

impl ResetWatcher for PeerResetWatch {
  async fn wait(&self) {
    PeerResetWatch::wait(self).await;
  }
}

impl<D: UdpDriver + 'static> RpcServerStream for PeerRpcStream<D> {
  type ResetWatch = PeerResetWatch;
  type DropGuard = Option<QuicStreamGuard>;

  #[inline]
  fn reset_watcher(&self) -> Self::ResetWatch {
    PeerRpcStream::reset_watch(self)
  }

  #[inline]
  fn drop_guard(&self) -> Self::DropGuard {
    match self {
      Self::Plain(_) => None,
      Self::Mtls(s) => Some(QuicStreamGuard(s.clone())),
    }
  }
}

impl<D: UdpDriver + 'static> RpcAcceptConn for PeerRpcConn<D> {
  type Stream = PeerRpcStream<D>;

  async fn accept_bidi(&self) -> RpcResult<Self::Stream> {
    PeerRpcConn::accept_bidi(self).await
  }
}

/// Multi-socket per-core `!Send` RPC server concurrently serving plaintext and mTLS listeners
/// behind a single [`StreamRpcHandler`] and shared [`ServerLimits`].
pub struct PeerRpcSetServer<D: UdpDriver> {
  plain: Option<PlainEndpointSet<D>>,
  mtls: Option<QuicEndpointSet<D>>,
  core: RpcServerCore,
}

impl<D: UdpDriver + 'static> PeerRpcSetServer<D> {
  /// Wraps optional plaintext and mTLS endpoint sets with default [`ServerLimits`].
  #[must_use]
  pub fn new(plain: Option<PlainEndpointSet<D>>, mtls: Option<QuicEndpointSet<D>>) -> Self {
    Self::with_limits(plain, mtls, ServerLimits::default())
  }

  /// Wraps optional plaintext and mTLS endpoint sets with explicit [`ServerLimits`].
  #[must_use]
  pub fn with_limits(
    plain: Option<PlainEndpointSet<D>>,
    mtls: Option<QuicEndpointSet<D>>,
    limits: ServerLimits,
  ) -> Self {
    Self {
      plain,
      mtls,
      core: RpcServerCore::new(limits),
    }
  }

  /// Returns all local addresses bound by the plaintext listener set, if present.
  pub fn plain_addr_li(&self) -> RpcResult<Vec<SocketAddr>> {
    match &self.plain {
      Some(set) => set
        .local_addr_li()
        .map_err(|e| RpcErr::Transport(e.to_string().into())),
      None => Ok(Vec::new()),
    }
  }

  /// Returns all local addresses bound by the mTLS listener set, if present.
  pub fn mtls_addr_li(&self) -> RpcResult<Vec<SocketAddr>> {
    match &self.mtls {
      Some(set) => set
        .local_addr_li()
        .map_err(|e| RpcErr::Transport(e.to_string().into())),
      None => Ok(Vec::new()),
    }
  }

  /// Signals graceful draining on both plaintext and mTLS listener sets.
  pub fn begin_drain(&self) {
    if let Some(plain) = &self.plain {
      plain.begin_drain();
    }
    if let Some(mtls) = &self.mtls {
      mtls.begin_drain();
    }
  }

  /// Returns `true` when every configured listener set is draining.
  #[must_use]
  pub fn is_draining(&self) -> bool {
    let plain_ok = self
      .plain
      .as_ref()
      .is_none_or(PlainEndpointSet::is_draining);
    let mtls_ok = self.mtls.as_ref().is_none_or(QuicEndpointSet::is_draining);
    plain_ok && mtls_ok
  }

  /// Immediately drains/closes listeners and waits for active connection tasks to exit.
  pub async fn shutdown(&self) {
    self.begin_drain();
    if let Some(plain) = &self.plain {
      plain.close_now();
    }
    if let Some(mtls) = &self.mtls {
      mtls.close_now();
    }
    self.core.shutdown().await;
  }

  /// Returns live admission, cancellation, and connection task counters.
  #[must_use]
  pub fn metrics(&self) -> ServerMetrics {
    self.core.metrics()
  }

  /// Waits until every admitted and queued stream finishes, bounded by `budget`.
  pub async fn wait_drained(&self, budget: Duration) {
    self.core.wait_drained(budget).await;
  }

  /// Runs the unified accept loop across both plaintext and mTLS listeners until draining.
  pub async fn serve<H>(&self, handler: H) -> RpcResult<()>
  where
    H: StreamRpcHandler<PeerRpcStream<D>> + Clone + 'static,
  {
    match (&self.plain, &self.mtls) {
      (Some(plain), Some(mtls)) => {
        let plain_loop = self.serve_plain(plain, handler.clone());
        let mtls_loop = self.serve_mtls(mtls, handler);
        let (plain_res, mtls_res) = join(plain_loop, mtls_loop).await;
        plain_res?;
        mtls_res
      }
      (Some(plain), None) => self.serve_plain(plain, handler).await,
      (None, Some(mtls)) => self.serve_mtls(mtls, handler).await,
      (None, None) => Ok(()),
    }
  }

  async fn serve_plain<H>(&self, set: &PlainEndpointSet<D>, handler: H) -> RpcResult<()>
  where
    H: StreamRpcHandler<PeerRpcStream<D>> + Clone + 'static,
  {
    loop {
      let conn = match set.accept().await {
        Ok(c) => c,
        Err(PlainQuicErr::Draining) => return Ok(()),
        Err(e) => {
          self.begin_drain();
          return Err(RpcErr::Transport(e.to_string().into()));
        }
      };
      self
        .core
        .spawn_conn(PeerRpcConn::Plain(conn), handler.clone());
    }
  }

  async fn serve_mtls<H>(&self, set: &QuicEndpointSet<D>, handler: H) -> RpcResult<()>
  where
    H: StreamRpcHandler<PeerRpcStream<D>> + Clone + 'static,
  {
    loop {
      let conn = match set.accept().await {
        Ok(c) => c,
        Err(QuicErr::Draining) => return Ok(()),
        Err(e) => {
          self.begin_drain();
          return Err(RpcErr::Transport(e.to_string().into()));
        }
      };
      self
        .core
        .spawn_conn(PeerRpcConn::Mtls(conn), handler.clone());
    }
  }
}
