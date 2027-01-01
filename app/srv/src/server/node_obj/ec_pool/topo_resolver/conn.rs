//! Disconnected multi-path `ObjPeerConn` builders and public-endpoint policy guards.

use std::{net::SocketAddr, rc::Rc};

use anydb_obj_server::ObjPeerConn;
use anydb_runtime_meta::ResolvedPeerMtlsCfg;
use anydb_spi_type::{
  MAX_NODE_ENDPOINTS, NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet,
  PlaneMask as SpiPlaneMask,
};
use hio::PlatDriver;
#[cfg(feature = "quic-mtls")]
use hio::current_net_core;
use hio_rpc::{NetClass as RpcNetClass, PathMeta};

use super::super::super::rpc::{PeerObjRpcConn, PeerRpcSecurity, bulk_meta};
#[cfg(feature = "quic-mtls")]
use super::super::super::rpc::{peer_handshake_timeout, with_obj_rpc_streams};
#[cfg(not(feature = "quic-mtls"))]
use super::{super::super::rpc::ec_pool_endpoint_for, EC_DRIVE_RPC_TIMEOUT};
use crate::error::{Error, Result};
#[cfg(feature = "quic-mtls")]
use crate::server::{
  node::rpc_to_spi_net_class,
  peer_mtls::{DEFAULT_PEER_ALPN, PeerClientDialer, PeerClientEndpoint, PeerTransportCfg},
};

pub(super) fn check_public_paths_allowed(
  peer_mtls: Option<&ResolvedPeerMtlsCfg>,
  paths: &[PathMeta],
) -> Result<()> {
  let has_public = paths.iter().any(|p| p.net_class == RpcNetClass::Public);
  #[cfg(not(feature = "quic-mtls"))]
  if peer_mtls.is_some() || has_public {
    return Err(Error::Invalid(String::from(if peer_mtls.is_some() {
      "peer_mtls requires the `quic-mtls` feature"
    } else {
      "NetClass::Public peer endpoints require the `quic-mtls` feature"
    })));
  }
  #[cfg(feature = "quic-mtls")]
  if peer_mtls.is_none() && has_public {
    return Err(Error::Invalid(String::from(
      "NetClass::Public peer endpoints require mTLS credentials",
    )));
  }
  Ok(())
}

/// Builds a lazily reconnecting multi-path disconnected peer handle from `endpoints`.
pub fn make_disconnected_peer_conn_from_endpoints(
  endpoints: &NodeEndpointSet,
  core_idx: usize,
  peer_mtls: Option<&ResolvedPeerMtlsCfg>,
) -> Result<Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>> {
  let path_metas = ObjPeerConn::<PlatDriver>::path_metas_from_endpoint_set(endpoints)
    .map_err(|err| Error::Invalid(format!("invalid peer BULK endpoint set: {err}")))?;
  let primary_addr = path_metas[0].addr;
  #[cfg(feature = "quic-mtls")]
  {
    let hs = path_metas
      .iter()
      .map(|m| peer_handshake_timeout(m.addr))
      .max()
      .unwrap_or_else(|| peer_handshake_timeout(primary_addr));
    let mut t = with_obj_rpc_streams(PeerTransportCfg::from_resolved(
      core_idx,
      peer_mtls,
      DEFAULT_PEER_ALPN,
    )?);
    t.plain_cfg = t.plain_cfg.with_handshake_timeout(hs);
    let ep_cfg = t.endpoint_cfg.clone().with_handshake_timeout(hs);
    t = t.with_endpoint_cfg(ep_cfg);
    for meta in &path_metas {
      t.wire_mode_for(rpc_to_spi_net_class(meta.net_class), true)?;
    }
    let ep = Rc::new(PeerClientEndpoint::new(current_net_core(), t));
    ObjPeerConn::with_dialer_paths(Rc::new(PeerClientDialer::new(ep, true)), path_metas)
      .map(Rc::new)
      .map_err(|e| Error::Server(format!("init disconnected peer `{primary_addr}`: {e}")))
  }
  #[cfg(not(feature = "quic-mtls"))]
  {
    check_public_paths_allowed(peer_mtls, &path_metas)?;
    let (mut v4, mut v6) = (None, None);
    for meta in &path_metas {
      ec_pool_endpoint_for(meta.addr, core_idx, EC_DRIVE_RPC_TIMEOUT, &mut v4, &mut v6)?;
    }
    let (primary, alt) = if primary_addr.is_ipv6() {
      (v6, v4)
    } else {
      (v4, v6)
    };
    let ep = primary.ok_or_else(|| {
      Error::Server(format!(
        "init disconnected peer `{primary_addr}` missing client endpoint"
      ))
    })?;
    ObjPeerConn::with_endpoints_dual(ep, alt, endpoints)
      .map(Rc::new)
      .map_err(|e| Error::Server(format!("init disconnected peer `{primary_addr}`: {e}")))
  }
}

/// Builds a lazily reconnecting disconnected peer handle for degraded cold start.
pub(in super::super) fn make_disconnected_peer_conn(
  addrs: &[SocketAddr],
  core_idx: usize,
  sec: PeerRpcSecurity<'_>,
) -> Result<Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>> {
  let mut eps = Vec::with_capacity(addrs.len());
  for &addr in addrs {
    let meta = bulk_meta(addr, sec);
    let spi_nc = if meta.net_class == RpcNetClass::Public {
      SpiNetClass::Public
    } else {
      SpiNetClass::Private
    };
    if !eps.iter().any(|seen: &NodeEndpoint| seen.addr == addr) {
      eps.push(
        NodeEndpoint::new(addr, spi_nc, SpiPlaneMask::BULK, meta.nic_group, 100)
          .map_err(|err| Error::Invalid(format!("invalid peer endpoint `{addr}`: {err}")))?,
      );
    }
    if eps.len() >= MAX_NODE_ENDPOINTS {
      break;
    }
  }
  let set = NodeEndpointSet::new(eps)
    .map_err(|err| Error::Invalid(format!("invalid peer endpoint set `{addrs:?}`: {err}")))?;
  make_disconnected_peer_conn_from_endpoints(&set, core_idx, sec.peer_mtls)
}
