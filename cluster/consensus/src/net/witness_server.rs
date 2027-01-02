//! Witness RPC server front end that accepts connections over one socket or an endpoint set.

use std::{future::Future, net::SocketAddr, pin::Pin, time::Duration};

use hio_quic_plain::{PlainConn, PlainEndpoint, PlainEndpointSet, PlainStream};
use hio_rpc::{
  CallCtx, NetClass, RpcConn, RpcFrame, RpcHandler, RpcResult, RpcServer, RpcSetServer,
  ServerMetrics, StreamRpcHandler,
};
use hio_trait::UdpDriver;

use crate::error::{DriverErr, DriverResult};

/// Transport abstraction for [`super::WitnessNode`] serving inbound RPCs and dialing peers.
pub trait WitnessTransport<C: RpcConn>: 'static {
  /// Returns every local socket address bound by the server, in binding order.
  fn local_addrs(&self) -> &[SocketAddr];

  /// Signals graceful draining so new connections are rejected while in-flight RPCs finish.
  fn begin_drain(&self);

  /// Returns live admission, cancellation, and connection task counters.
  fn metrics(&self) -> ServerMetrics;

  /// Runs the accept loop dispatching incoming streams to `handler`.
  fn serve<H: StreamRpcHandler<C::Stream> + Clone + 'static>(
    &self,
    handler: H,
  ) -> Pin<Box<dyn Future<Output = RpcResult<()>> + '_>>;

  /// Closes endpoints/listeners and waits for server tasks to drain.
  fn shutdown(&self) -> Pin<Box<dyn Future<Output = ()> + '_>>;

  /// Dials an outbound peer connection to `addr` honoring `net_class`.
  fn dial(
    &self,
    addr: SocketAddr,
    net_class: NetClass,
  ) -> Pin<Box<dyn Future<Output = DriverResult<C>> + '_>>;

  /// Gracefully closes an outbound peer connection.
  fn close_conn(&self, _conn: C) -> Pin<Box<dyn Future<Output = ()> + '_>> {
    Box::pin(async {})
  }

  /// Returns `true` when `conn` still holds transport streams pending flush/ack
  /// that should finish draining before graceful retirement closes the connection.
  fn has_pending_streams(&self, _conn: &C) -> bool {
    false
  }
}

pub(super) trait WitnessTransportOps<C: RpcConn>: 'static {
  fn begin_drain(&self);
  fn metrics(&self) -> ServerMetrics;
  fn shutdown(&self) -> Pin<Box<dyn Future<Output = ()> + '_>>;
  fn dial(
    &self,
    addr: SocketAddr,
    net_class: NetClass,
  ) -> Pin<Box<dyn Future<Output = DriverResult<C>> + '_>>;
  fn close_conn(&self, conn: C) -> Pin<Box<dyn Future<Output = ()> + '_>>;
  fn has_pending_streams(&self, conn: &C) -> bool;
}

impl<C: RpcConn, T: WitnessTransport<C>> WitnessTransportOps<C> for T {
  fn begin_drain(&self) {
    WitnessTransport::begin_drain(self);
  }

  fn metrics(&self) -> ServerMetrics {
    WitnessTransport::metrics(self)
  }

  fn shutdown(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
    WitnessTransport::shutdown(self)
  }

  fn dial(
    &self,
    addr: SocketAddr,
    net_class: NetClass,
  ) -> Pin<Box<dyn Future<Output = DriverResult<C>> + '_>> {
    WitnessTransport::dial(self, addr, net_class)
  }

  fn close_conn(&self, conn: C) -> Pin<Box<dyn Future<Output = ()> + '_>> {
    WitnessTransport::close_conn(self, conn)
  }

  fn has_pending_streams(&self, conn: &C) -> bool {
    WitnessTransport::has_pending_streams(self, conn)
  }
}

#[derive(Clone)]
struct StreamToPlainHandler<H>(H);

impl<D: UdpDriver + 'static, H: StreamRpcHandler<PlainStream<D>>> RpcHandler<D>
  for StreamToPlainHandler<H>
{
  async fn handle(&self, ctx: CallCtx, first: RpcFrame, stream: PlainStream<D>) -> RpcResult<()> {
    self.0.handle(ctx, first, stream).await
  }
}

/// Default plaintext QUIC transport for [`super::WitnessNode`] over [`PlainEndpoint`] / [`PlainEndpointSet`].
pub struct PlainWitnessTransport<D: UdpDriver> {
  server: WitnessServer<D>,
  local_addrs: Vec<SocketAddr>,
  client_ep: PlainEndpoint<D>,
  alt_client_ep: Option<PlainEndpoint<D>>,
}

impl<D: UdpDriver + 'static> PlainWitnessTransport<D> {
  /// Wraps a single [`RpcServer`] together with an outbound client endpoint.
  pub fn new(
    server: RpcServer<D>,
    local_addrs: Vec<SocketAddr>,
    client_ep: PlainEndpoint<D>,
    alt_client_ep: Option<PlainEndpoint<D>>,
  ) -> Self {
    Self {
      server: WitnessServer::Single(server),
      local_addrs,
      client_ep,
      alt_client_ep,
    }
  }

  /// Wraps a multi-socket [`RpcSetServer`] together with outbound client endpoints.
  pub fn from_set(
    server: RpcSetServer<D>,
    local_addrs: Vec<SocketAddr>,
    client_ep: PlainEndpoint<D>,
    alt_client_ep: Option<PlainEndpoint<D>>,
  ) -> Self {
    Self {
      server: WitnessServer::Set(server),
      local_addrs,
      client_ep,
      alt_client_ep,
    }
  }

  fn client_ep_for(&self, addr: SocketAddr) -> DriverResult<&PlainEndpoint<D>> {
    let primary_local = self
      .client_ep
      .local_addr()
      .map_err(|e| DriverErr::Rpc(e.to_string().into()))?;
    if primary_local.is_ipv6() == addr.is_ipv6() {
      return Ok(&self.client_ep);
    }
    if let Some(alt) = self.alt_client_ep.as_ref() {
      let alt_local = alt
        .local_addr()
        .map_err(|e| DriverErr::Rpc(e.to_string().into()))?;
      if alt_local.is_ipv6() == addr.is_ipv6() {
        return Ok(alt);
      }
    }
    Err(DriverErr::InvalidState(
      "no client endpoint matching target IP family".into(),
    ))
  }
}

impl<D: UdpDriver + 'static> WitnessTransport<PlainConn<D>> for PlainWitnessTransport<D> {
  fn local_addrs(&self) -> &[SocketAddr] {
    &self.local_addrs
  }

  fn begin_drain(&self) {
    self.server.begin_drain();
  }

  fn metrics(&self) -> ServerMetrics {
    self.server.metrics()
  }

  fn serve<H: StreamRpcHandler<PlainStream<D>> + Clone + 'static>(
    &self,
    handler: H,
  ) -> Pin<Box<dyn Future<Output = RpcResult<()>> + '_>> {
    Box::pin(self.server.serve(StreamToPlainHandler(handler)))
  }

  fn shutdown(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
    Box::pin(async move {
      self.client_ep.close_now();
      if let Some(alt) = self.alt_client_ep.as_ref() {
        alt.close_now();
      }
      self.server.shutdown().await;
    })
  }

  fn dial(
    &self,
    addr: SocketAddr,
    _net_class: NetClass,
  ) -> Pin<Box<dyn Future<Output = DriverResult<PlainConn<D>>> + '_>> {
    Box::pin(async move {
      self
        .client_ep_for(addr)?
        .connect(addr)
        .await
        .map_err(|e| DriverErr::Rpc(e.to_string().into()))
    })
  }

  fn close_conn(&self, conn: PlainConn<D>) -> Pin<Box<dyn Future<Output = ()> + '_>> {
    Box::pin(async move {
      conn.close().await;
    })
  }

  fn has_pending_streams(&self, conn: &PlainConn<D>) -> bool {
    !conn.is_closing_or_closed() && conn.active_stream_cnt() > 0
  }
}

const SET_SHUTDOWN_DRAIN_BUDGET: Duration = Duration::from_millis(200);

/// Server front end that accepts witness RPC connections from one socket or a multi-socket set.
pub(super) enum WitnessServer<D: UdpDriver> {
  /// Single-socket RPC server bound to exactly one local address.
  Single(RpcServer<D>),
  /// Multi-socket RPC server spanning every endpoint of a plaintext endpoint set.
  Set(RpcSetServer<D>),
}

impl<D: UdpDriver + 'static> WitnessServer<D> {
  /// Stops accepting new connections while in-flight RPCs finish.
  pub(super) fn begin_drain(&self) {
    match self {
      Self::Single(s) => s.begin_drain(),
      Self::Set(s) => s.begin_drain(),
    }
  }

  /// Returns live admission, cancellation, and connection task counters.
  pub(super) fn metrics(&self) -> ServerMetrics {
    match self {
      Self::Single(s) => s.metrics(),
      Self::Set(s) => s.metrics(),
    }
  }

  /// Runs the accept loop over every bound socket until draining or closure.
  pub(super) async fn serve<H: RpcHandler<D> + Clone + 'static>(
    &self,
    handler: H,
  ) -> RpcResult<()> {
    match self {
      Self::Single(s) => s.serve(handler).await,
      Self::Set(s) => s.serve(handler).await,
    }
  }

  /// Stops accepting connections, drains briefly, and closes all server endpoints and tasks.
  pub(super) async fn shutdown(&self) {
    match self {
      Self::Single(s) => s.shutdown().await,
      Self::Set(s) => {
        s.begin_drain();
        s.wait_drained(SET_SHUTDOWN_DRAIN_BUDGET).await;
        s.shutdown().await;
      }
    }
  }
}

/// Collects every bound address of a witness server endpoint set, rejecting empty sets.
pub(super) fn endpoint_set_local_addrs<D: UdpDriver + 'static>(
  set: &PlainEndpointSet<D>,
) -> DriverResult<Vec<SocketAddr>> {
  let addrs = set
    .local_addr_li()
    .map_err(|e| DriverErr::Rpc(e.to_string().into()))?;
  if addrs.is_empty() {
    return Err(DriverErr::InvalidState(
      "witness server endpoint set cannot be empty".into(),
    ));
  }
  Ok(addrs)
}
