//! Witness consensus transport adapter supporting mixed plaintext CRC32C and mTLS/AEAD links (`G11`).

#[cfg(feature = "quic-mtls")]
use core::future::Future;
use std::net::SocketAddr;
#[cfg(feature = "quic-mtls")]
use std::pin::Pin;

use anydb_runtime_meta::ResolvedPeerMtlsCfg;
use anydb_spi_type::{NetClass as SpiNetClass, NodeEndpointSet};
use hio::{PlatDriver, current_net_core};
#[cfg(not(feature = "quic-mtls"))]
use hio_quic_plain::PlainEndpoint;
#[cfg(feature = "quic-mtls")]
use hio_rpc::{PeerRpcConn, PeerRpcSetServer, PeerRpcStream, ServerMetrics, StreamRpcHandler};
#[cfg(feature = "quic-mtls")]
use {
  anydb_cluster_consensus::{DriverErr, DriverResult, WitnessNetCfg, WitnessTransport},
  hio_rpc::{NetClass as RpcNetClass, RpcResult},
};

pub(super) use super::super::node::resolve_net_class;
#[cfg(not(feature = "quic-mtls"))]
use super::super::node::{ephemeral_bind_for, plain_cfg};
#[cfg(feature = "quic-mtls")]
use super::super::peer_mtls::{DEFAULT_PEER_ALPN, PeerClientEndpoint, PeerTransportCfg};
use crate::error::{Error, Result};

/// Rejects witness mTLS configuration or `NetClass::Public` addresses when `quic-mtls` is disabled.
#[cfg(not(feature = "quic-mtls"))]
pub(super) fn ensure_plain_witness_allowed(
  peer_mtls: Option<&ResolvedPeerMtlsCfg>,
  listen_addrs: &[SocketAddr],
  endpoint_sets: &[(u32, NodeEndpointSet)],
  endpoints: Option<&NodeEndpointSet>,
) -> Result<()> {
  if peer_mtls.is_some() {
    return Err(Error::Invalid(String::from(
      "peer mTLS configuration (peer_ca_cert, peer_cert, peer_key) requires the `quic-mtls` feature",
    )));
  }
  if listen_addrs
    .iter()
    .any(|&addr| resolve_net_class(addr, endpoints, 2) == SpiNetClass::Public)
  {
    return Err(Error::Invalid(String::from(
      "NetClass::Public peer link requires the `quic-mtls` feature and peer mTLS credentials",
    )));
  }
  if endpoint_sets
    .iter()
    .any(|(_, set)| set.iter().any(|ep| ep.net_class == SpiNetClass::Public))
  {
    return Err(Error::Invalid(String::from(
      "NetClass::Public peer link requires the `quic-mtls` feature and peer mTLS credentials",
    )));
  }
  Ok(())
}

/// Binds primary and optional opposite-family plaintext client endpoints for witness RPCs.
#[cfg(not(feature = "quic-mtls"))]
pub(super) fn bind_client_eps(
  listen_addr: SocketAddr,
  listen_addrs: &[SocketAddr],
  node_id: u32,
  core_idx: usize,
  peer_li: &[(u32, SocketAddr)],
) -> Result<(PlainEndpoint<PlatDriver>, Option<PlainEndpoint<PlatDriver>>)> {
  let pcfg = plain_cfg(core_idx).with_accept_enabled(false);
  let mut peers = peer_li
    .iter()
    .filter(|(id, _)| *id != node_id)
    .map(|(_, a)| *a);
  // Dial from the listen family only when every peer shares one family, else match the listener.
  let client_addr = match peers.next() {
    Some(first) if peers.all(|addr| addr.is_ipv6() == first.is_ipv6()) => first,
    _ => listen_addr,
  };
  let client_ep = PlainEndpoint::bind(current_net_core(), ephemeral_bind_for(client_addr), pcfg)
    .map_err(|err| Error::Server(format!("witness client ep bind failed: {err}")))?;
  let opposite = listen_addrs
    .iter()
    .chain(peer_li.iter().map(|(_, addr)| addr))
    .find(|addr| addr.is_ipv6() != client_addr.is_ipv6());
  let alt_client_ep = match opposite {
    Some(target) => Some(
      PlainEndpoint::bind(current_net_core(), ephemeral_bind_for(*target), pcfg)
        .map_err(|err| Error::Server(format!("witness alt client ep bind failed: {err}")))?,
    ),
    None => None,
  };
  Ok((client_ep, alt_client_ep))
}

/// Mixed plaintext CRC32C and mTLS/AEAD [`WitnessTransport`] backed by [`PeerRpcSetServer`]
/// and [`PeerClientEndpoint`].
#[cfg(feature = "quic-mtls")]
pub(super) struct PeerWitnessTransport {
  server: PeerRpcSetServer<PlatDriver>,
  local_addrs: Vec<SocketAddr>,
  client_ep: PeerClientEndpoint<PlatDriver>,
}

#[cfg(feature = "quic-mtls")]
impl PeerWitnessTransport {
  /// Splits `listen_addrs` by `NetClass` (`port_offset = 2`, `strict_public = true`), binds
  /// the mixed server, and initializes the per-core outbound client dialer.
  pub(super) fn bind(
    core_idx: usize,
    listen_addrs: &[SocketAddr],
    peer_mtls: Option<&ResolvedPeerMtlsCfg>,
    endpoints: Option<&NodeEndpointSet>,
    net_cfg: &WitnessNetCfg,
  ) -> Result<Self> {
    let mut transport = PeerTransportCfg::from_resolved(core_idx, peer_mtls, DEFAULT_PEER_ALPN)?;
    transport.plain_cfg = transport
      .plain_cfg
      .with_handshake_timeout(net_cfg.connect_timeout);
    let ep_cfg = transport
      .endpoint_cfg
      .clone()
      .with_handshake_timeout(net_cfg.connect_timeout);
    transport = transport.with_endpoint_cfg(ep_cfg);

    let split = transport.split_service_listen_addrs(listen_addrs, endpoints, 2, true)?;
    let net = current_net_core();
    let server = transport.bind_peer_server(net.clone(), &split, net_cfg.server_limits)?;
    let mut local_addrs = server
      .plain_addr_li()
      .map_err(|err| Error::Server(format!("witness plain addrs failed: {err}")))?;
    let mtls_addrs = server
      .mtls_addr_li()
      .map_err(|err| Error::Server(format!("witness mtls addrs failed: {err}")))?;
    local_addrs.extend(mtls_addrs);
    if local_addrs.is_empty() {
      return Err(Error::Invalid(String::from(
        "witness node requires at least one bound listen address",
      )));
    }
    let client_ep = PeerClientEndpoint::new(net, transport);
    Ok(Self {
      server,
      local_addrs,
      client_ep,
    })
  }
}

#[cfg(feature = "quic-mtls")]
impl WitnessTransport<PeerRpcConn<PlatDriver>> for PeerWitnessTransport {
  fn local_addrs(&self) -> &[SocketAddr] {
    &self.local_addrs
  }

  fn begin_drain(&self) {
    self.server.begin_drain();
  }

  fn metrics(&self) -> ServerMetrics {
    self.server.metrics()
  }

  fn serve<H: StreamRpcHandler<PeerRpcStream<PlatDriver>> + Clone + 'static>(
    &self,
    handler: H,
  ) -> Pin<Box<dyn Future<Output = RpcResult<()>> + '_>> {
    Box::pin(self.server.serve(handler))
  }

  fn shutdown(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
    Box::pin(async move {
      self.server.shutdown().await;
    })
  }

  fn dial(
    &self,
    addr: SocketAddr,
    net_class: RpcNetClass,
  ) -> Pin<Box<dyn Future<Output = DriverResult<PeerRpcConn<PlatDriver>>> + '_>> {
    let spi_class = match net_class {
      RpcNetClass::Private => SpiNetClass::Private,
      RpcNetClass::Public => SpiNetClass::Public,
    };
    Box::pin(async move {
      self
        .client_ep
        .connect_addr(addr, spi_class, true)
        .await
        .map_err(|err| DriverErr::Rpc(err.to_string().into()))
    })
  }

  fn close_conn(&self, conn: PeerRpcConn<PlatDriver>) -> Pin<Box<dyn Future<Output = ()> + '_>> {
    Box::pin(async move {
      match conn {
        PeerRpcConn::Plain(c) => c.close().await,
        PeerRpcConn::Mtls(c) => {
          let _ = c.close(0, b"");
        }
      }
    })
  }
}
