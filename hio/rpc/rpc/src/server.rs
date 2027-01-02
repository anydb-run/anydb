//! Per-core `!Send` RPC server with stream/byte limits, deadline checks, and execution cancel.

#[cfg(feature = "quic-plain")]
use std::{future::Future, net::SocketAddr, rc::Rc, time::Duration};

#[cfg(feature = "quic-plain")]
use hio_quic_core::error::Error as QuicErr;
#[cfg(feature = "quic-plain")]
use hio_quic_plain::{
  EndpointCaps, EndpointStats, PlainConn, PlainEndpoint, PlainEndpointSet, PlainStream, ResetWatch,
};
#[cfg(feature = "quic-plain")]
use hio_trait::UdpDriver;

pub mod dispatch;
mod limits;
#[cfg(feature = "quic-mtls")]
mod mtls;
#[cfg(all(feature = "quic-plain", feature = "quic-mtls"))]
mod peer;

pub use dispatch::{
  ResetWatcher, RpcAcceptConn, RpcServerCore, RpcServerStream, StreamRpcHandler, send_rpc_err,
};
pub use limits::{ServerLimits, ServerMetrics};
#[cfg(feature = "quic-mtls")]
pub use mtls::{MtlsRpcServer, MtlsRpcSetServer};
#[cfg(all(feature = "quic-plain", feature = "quic-mtls"))]
pub use peer::PeerRpcSetServer;

#[cfg(feature = "quic-plain")]
use crate::{
  ctx::CallCtx,
  error::{RpcErr, RpcResult},
  frame::{RpcFrame, map_quic_err},
};

#[cfg(feature = "quic-plain")]
impl ResetWatcher for ResetWatch {
  async fn wait(&self) {
    ResetWatch::wait(self).await;
  }
}

#[cfg(feature = "quic-plain")]
impl<D: UdpDriver + 'static> RpcServerStream for PlainStream<D> {
  type ResetWatch = ResetWatch;
  type DropGuard = ();

  #[inline]
  fn reset_watcher(&self) -> Self::ResetWatch {
    PlainStream::reset_watch(self)
  }

  #[inline]
  fn drop_guard(&self) {}
}

#[cfg(feature = "quic-plain")]
impl<D: UdpDriver + 'static> RpcAcceptConn for PlainConn<D> {
  type Stream = PlainStream<D>;

  async fn accept_bidi(&self) -> RpcResult<Self::Stream> {
    PlainConn::accept_bidi(self).await.map_err(map_quic_err)
  }
}

/// Application handler invoked per incoming RPC stream.
#[cfg(feature = "quic-plain")]
pub trait RpcHandler<D: UdpDriver + 'static> {
  /// Handles one RPC call (unary or streaming) over `stream`.
  fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    stream: PlainStream<D>,
  ) -> impl Future<Output = RpcResult<()>>;
}

#[cfg(feature = "quic-plain")]
#[derive(Clone)]
struct PlainHandlerAdapter<H>(H);

#[cfg(feature = "quic-plain")]
impl<D: UdpDriver + 'static, H: RpcHandler<D>> StreamRpcHandler<PlainStream<D>>
  for PlainHandlerAdapter<H>
{
  fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    stream: PlainStream<D>,
  ) -> impl Future<Output = RpcResult<()>> {
    self.0.handle(ctx, first, stream)
  }
}

/// Per-core `!Send` RPC server bound to a [`PlainEndpoint`].
#[cfg(feature = "quic-plain")]
pub struct RpcServer<D: UdpDriver> {
  endpoint: Rc<PlainEndpoint<D>>,
  core: RpcServerCore,
}

#[cfg(feature = "quic-plain")]
impl<D: UdpDriver + 'static> RpcServer<D> {
  /// Wraps a bound plaintext QUIC endpoint with default [`ServerLimits`].
  pub fn new(endpoint: PlainEndpoint<D>) -> Self {
    Self::with_limits(endpoint, ServerLimits::default())
  }

  /// Wraps a bound plaintext QUIC endpoint with explicit [`ServerLimits`].
  pub fn with_limits(endpoint: PlainEndpoint<D>, limits: ServerLimits) -> Self {
    Self {
      endpoint: Rc::new(endpoint),
      core: RpcServerCore::new(limits),
    }
  }

  /// Signals graceful hot-restart draining: stops accepting new connections while in-flight RPCs finish.
  pub fn begin_drain(&self) {
    self.endpoint.begin_drain();
  }

  /// Immediately closes the endpoint and waits for active connection tasks to drop.
  pub async fn shutdown(&self) {
    self.endpoint.close_now();
    self.core.shutdown().await;
  }

  /// Returns `true` when this server is draining.
  pub fn is_draining(&self) -> bool {
    self.endpoint.is_draining()
  }

  /// Returns the probed batch/GSO/GRO capabilities of the underlying endpoint.
  pub fn caps(&self) -> EndpointCaps {
    self.endpoint.caps()
  }

  /// Returns cumulative batch/offload/pool telemetry of the underlying endpoint.
  pub fn stats(&self) -> EndpointStats {
    self.endpoint.stats()
  }

  /// Returns live admission, cancellation, and connection task counters.
  pub fn metrics(&self) -> ServerMetrics {
    self.core.metrics()
  }

  /// Waits until every admitted and queued stream finishes, bounded by `budget`.
  pub async fn wait_drained(&self, budget: Duration) {
    self.core.wait_drained(budget).await;
  }

  /// Runs the accept loop until draining or endpoint closure.
  pub async fn serve<H: RpcHandler<D> + Clone + 'static>(&self, handler: H) -> RpcResult<()> {
    let adapter = PlainHandlerAdapter(handler);
    loop {
      let conn = match self.endpoint.accept().await {
        Ok(c) => c,
        Err(QuicErr::Draining) => return Ok(()),
        Err(e) => return Err(RpcErr::Transport(e.to_string().into())),
      };
      self.core.spawn_conn(conn, adapter.clone());
    }
  }
}

/// Multi-socket per-core `!Send` RPC server backed by a [`PlainEndpointSet`].
#[cfg(feature = "quic-plain")]
pub struct RpcSetServer<D: UdpDriver> {
  set: PlainEndpointSet<D>,
  core: RpcServerCore,
}

#[cfg(feature = "quic-plain")]
impl<D: UdpDriver + 'static> RpcSetServer<D> {
  /// Wraps a multi-socket [`PlainEndpointSet`] with default [`ServerLimits`].
  #[must_use]
  pub fn new(set: PlainEndpointSet<D>) -> Self {
    Self::with_limits(set, ServerLimits::default())
  }

  /// Wraps a multi-socket [`PlainEndpointSet`] with explicit [`ServerLimits`].
  #[must_use]
  pub fn with_limits(set: PlainEndpointSet<D>, limits: ServerLimits) -> Self {
    Self {
      set,
      core: RpcServerCore::new(limits),
    }
  }

  /// Returns all local socket addresses bound by the underlying endpoint set.
  pub fn local_addr_li(&self) -> RpcResult<Vec<SocketAddr>> {
    self
      .set
      .local_addr_li()
      .map_err(|e| RpcErr::Transport(e.to_string().into()))
  }

  /// Signals graceful hot-restart draining across all sockets in the set.
  pub fn begin_drain(&self) {
    self.set.begin_drain();
  }

  /// Immediately closes all sockets in the set and waits for active connection tasks to drop.
  pub async fn shutdown(&self) {
    self.set.close_now();
    self.core.shutdown().await;
  }

  /// Returns `true` when the set is draining.
  #[must_use]
  pub fn is_draining(&self) -> bool {
    self.set.is_draining()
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

  /// Runs the accept loop across all sockets until draining or closure.
  pub async fn serve<H: RpcHandler<D> + Clone + 'static>(&self, handler: H) -> RpcResult<()> {
    let adapter = PlainHandlerAdapter(handler);
    loop {
      let conn = match self.set.accept().await {
        Ok(c) => c,
        Err(QuicErr::Draining) => return Ok(()),
        Err(e) => return Err(RpcErr::Transport(e.to_string().into())),
      };
      self.core.spawn_conn(conn, adapter.clone());
    }
  }
}

/// Convenience helper sending an error response frame with write timeout and zero payload copy.
#[cfg(feature = "quic-plain")]
pub async fn send_err<D: UdpDriver + 'static>(
  stream: &mut PlainStream<D>,
  service_id: u32,
  method_id: u32,
  code: u16,
  msg: &str,
) -> RpcResult<()> {
  send_rpc_err(stream, service_id, method_id, code, msg).await
}
