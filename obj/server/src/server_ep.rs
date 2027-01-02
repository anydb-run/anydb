//! Endpoint wrapper that runs [`ObjRpcHandler`] on a [`PlainEndpoint`] or [`PlainEndpointSet`].

use std::net::SocketAddr;

use anydb_spi_obj::{ObjErr, ObjResult, ObjStore, ObjStreamStore, PinnedSource};
use hio_quic_plain::{PlainEndpoint, PlainEndpointSet};
use hio_rpc::{IdemTable, RpcResult, RpcServer, RpcSetServer, ServerLimits, ServerMetrics};
use hio_trait::UdpDriver;

use crate::{proto::FreshGroup, server::ObjRpcHandler, slot::PoolSlotHandle};

enum ServerKind<D: UdpDriver> {
  Single(RpcServer<D>),
  Set(RpcSetServer<D>),
}

/// Convenience wrapper running [`ObjRpcHandler`] on a [`PlainEndpoint`] or [`PlainEndpointSet`].
pub struct ObjRpcServer<D: UdpDriver, S, P = S> {
  server: ServerKind<D>,
  local_addrs: Vec<SocketAddr>,
  handler: ObjRpcHandler<S, P>,
}

impl<D: UdpDriver + 'static, S: ObjStore + ObjStreamStore + Clone + 'static> ObjRpcServer<D, S, S> {
  /// Constructs a peer object server backed by `store` with default limits and idempotency table.
  pub fn new(endpoint: PlainEndpoint<D>, store: S) -> Self {
    Self::with_limits(endpoint, store, ServerLimits::default())
  }

  /// Constructs a peer object server with explicit [`ServerLimits`].
  pub fn with_limits(endpoint: PlainEndpoint<D>, store: S, limits: ServerLimits) -> Self {
    let local_addrs = endpoint.local_addr().into_iter().collect();
    Self {
      server: ServerKind::Single(RpcServer::with_limits(endpoint, limits)),
      local_addrs,
      handler: ObjRpcHandler::new(store),
    }
  }

  /// Constructs a multi-socket peer object server backed by `store` across `set`.
  pub fn new_set(set: PlainEndpointSet<D>, store: S) -> ObjResult<Self> {
    Self::with_limits_set(set, store, ServerLimits::default())
  }

  /// Constructs a multi-socket peer object server with explicit [`ServerLimits`].
  pub fn with_limits_set(
    set: PlainEndpointSet<D>,
    store: S,
    limits: ServerLimits,
  ) -> ObjResult<Self> {
    let local_addrs = set
      .local_addr_li()
      .map_err(|err| ObjErr::Backend(err.to_string().into()))?;
    Ok(Self {
      server: ServerKind::Set(RpcSetServer::with_limits(set, limits)),
      local_addrs,
      handler: ObjRpcHandler::new(store),
    })
  }

  /// Constructs a multi-drive peer object server (`drive_id = 0..n`) with default limits.
  pub fn new_multi(endpoint: PlainEndpoint<D>, store_li: Vec<S>) -> ObjResult<Self> {
    Self::with_limits_multi(endpoint, store_li, ServerLimits::default())
  }

  /// Constructs a multi-drive peer object server (`drive_id = 0..n`) with explicit [`ServerLimits`].
  pub fn with_limits_multi(
    endpoint: PlainEndpoint<D>,
    store_li: Vec<S>,
    limits: ServerLimits,
  ) -> ObjResult<Self> {
    let local_addrs = endpoint.local_addr().into_iter().collect();
    Ok(Self {
      server: ServerKind::Single(RpcServer::with_limits(endpoint, limits)),
      local_addrs,
      handler: ObjRpcHandler::new_multi(store_li)?,
    })
  }
}

impl<
  D: UdpDriver + 'static,
  S: ObjStore + ObjStreamStore + Clone + 'static,
  P: ObjStore + ObjStreamStore + Clone + 'static,
> ObjRpcServer<D, S, P>
where
  P::PinnedFile: PinnedSource<Duplicate = <S::PinnedFile as PinnedSource>::Duplicate>,
{
  /// Constructs a server exposing physical drive slots (`0..n`) and a deferred logical pool (`POOL_DRIVE_ID`).
  pub fn new_multi_with_pool_handle(
    endpoint: PlainEndpoint<D>,
    drive_li: Vec<(S, [u8; 16])>,
    pool_handle: PoolSlotHandle<P>,
  ) -> ObjResult<Self> {
    Self::with_limits_multi_pool_handle(endpoint, drive_li, pool_handle, ServerLimits::default())
  }

  /// Constructs a server exposing physical drives and a deferred logical pool with explicit [`ServerLimits`].
  pub fn with_limits_multi_pool_handle(
    endpoint: PlainEndpoint<D>,
    drive_li: Vec<(S, [u8; 16])>,
    pool_handle: PoolSlotHandle<P>,
    limits: ServerLimits,
  ) -> ObjResult<Self> {
    let local_addrs = endpoint.local_addr().into_iter().collect();
    Ok(Self {
      server: ServerKind::Single(RpcServer::with_limits(endpoint, limits)),
      local_addrs,
      handler: ObjRpcHandler::new_multi_with_pool_handle(drive_li, pool_handle)?,
    })
  }

  /// Advertise a fresh group only if every drive was formatted at this mount.
  #[must_use]
  pub fn with_fresh_mount(mut self, fresh: Option<FreshGroup>) -> Self {
    self.handler = self.handler.with_fresh_mount(fresh);
    self
  }

  /// Bound local UDP socket addresses in binding order.
  #[must_use]
  pub fn local_addr_li(&self) -> &[SocketAddr] {
    &self.local_addrs
  }

  /// Number of mounted local drive slots.
  #[must_use]
  pub fn drive_cnt(&self) -> usize {
    self.handler.drive_cnt()
  }

  /// Returns live admission, cancellation, and connection task counters.
  pub fn metrics(&self) -> ServerMetrics {
    match &self.server {
      ServerKind::Single(srv) => srv.metrics(),
      ServerKind::Set(srv) => srv.metrics(),
    }
  }

  /// Returns the server-side idempotency table for `drive_id = 0`.
  pub fn idem_table(&self) -> &IdemTable {
    self.handler.idem_table()
  }

  /// Returns the server-side idempotency table for `drive_id`, if mounted.
  #[must_use]
  pub fn drive_idem_table(&self, drive_id: u16) -> Option<&IdemTable> {
    self.handler.drive_idem_table(drive_id)
  }

  /// Begins graceful hot-restart draining.
  pub fn begin_drain(&self) {
    match &self.server {
      ServerKind::Single(srv) => srv.begin_drain(),
      ServerKind::Set(srv) => srv.begin_drain(),
    }
  }

  /// Serves incoming peer RPCs until draining or closure.
  pub async fn serve(&self) -> RpcResult<()> {
    match &self.server {
      ServerKind::Single(srv) => srv.serve(self.handler.clone()).await,
      ServerKind::Set(srv) => srv.serve(self.handler.clone()).await,
    }
  }
}
