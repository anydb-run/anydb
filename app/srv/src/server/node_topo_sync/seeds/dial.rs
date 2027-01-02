//! Mixed plaintext CRC32C and mTLS/AEAD dial helpers for [`super::SeedConnCache`].

use core::{result::Result as CoreResult, time::Duration};
use std::{net::SocketAddr, rc::Rc};

use anydb_runtime_meta::ResolvedPeerMtlsCfg;
#[cfg(feature = "role-kv")]
use anydb_spi_type::NetClass as SpiNetClass;
use anydb_spi_type::NodeEndpointSet;
use hio::{PlatDriver, current_net_core};
use hio_exec::timeout;
#[cfg(feature = "role-kv")]
use hio_exec::{Deadline, timeout_at};
#[cfg(not(feature = "quic-mtls"))]
use hio_quic_plain::PlainConn;
use hio_quic_plain::PlainEndpoint;
#[cfg(all(feature = "role-kv", feature = "quic-mtls"))]
use hio_rpc::ConnRpcClient;
#[cfg(not(feature = "quic-mtls"))]
use hio_rpc::NetClass as RpcNetClass;
use hio_rpc::PathMeta;
#[cfg(feature = "quic-mtls")]
use hio_rpc::PeerRpcConn;
#[cfg(all(feature = "role-kv", not(feature = "quic-mtls")))]
use hio_rpc::RpcClient;

#[cfg(feature = "quic-mtls")]
use super::CONNECT_TIMEOUT;
use super::SeedConnCache;
#[cfg(feature = "quic-mtls")]
use crate::server::node::resolve_net_class;
#[cfg(feature = "quic-mtls")]
use crate::server::node::rpc_to_spi_net_class;
#[cfg(feature = "quic-mtls")]
use crate::server::peer_mtls::{DEFAULT_PEER_ALPN, PeerClientEndpoint, PeerTransportCfg};
use crate::{
  config::ensure_plain_peer_mtls_disabled,
  error::{Error, Result},
  server::node::{ephemeral_bind_for, plain_cfg},
};

#[cfg(feature = "quic-mtls")]
pub(in super::super) type SeedRpcConn = PeerRpcConn<PlatDriver>;
#[cfg(not(feature = "quic-mtls"))]
pub(in super::super) type SeedRpcConn = PlainConn<PlatDriver>;

#[cfg(all(feature = "role-kv", feature = "quic-mtls"))]
pub(in super::super) type SeedUnaryClient = ConnRpcClient<PeerRpcConn<PlatDriver>>;
#[cfg(all(feature = "role-kv", not(feature = "quic-mtls")))]
pub(in super::super) type SeedUnaryClient = RpcClient<PlatDriver>;

pub(in super::super) enum SeedDialErr {
  Fatal(Error),
  Transient(String),
}

#[derive(Clone)]
pub(in super::super) enum SeedTargetDialer {
  #[cfg(feature = "quic-mtls")]
  Peer(Rc<PeerClientEndpoint<PlatDriver>>),
  #[cfg(not(feature = "quic-mtls"))]
  Plain(Rc<PlainEndpoint<PlatDriver>>),
}

/// Validates that seed/peer addresses and optional `peer_mtls` credentials satisfy
/// transport security invariants (`not(quic-mtls)` fails closed on `peer_mtls` or `Public`).
pub(in crate::server) fn ensure_plain_peer_mtls_addrs(
  addrs: &[SocketAddr],
  port_offset: u16,
  peer_mtls: Option<&ResolvedPeerMtlsCfg>,
  endpoints: Option<&NodeEndpointSet>,
) -> Result<()> {
  #[cfg(not(feature = "quic-mtls"))]
  {
    ensure_plain_peer_mtls_disabled(addrs, port_offset, peer_mtls, endpoints)
  }
  #[cfg(feature = "quic-mtls")]
  {
    let transport = PeerTransportCfg::from_resolved(0, peer_mtls, DEFAULT_PEER_ALPN)?;
    for &addr in addrs {
      let nc = resolve_net_class(addr, endpoints, port_offset);
      let _ = transport.wire_mode_for(nc, true)?;
    }
    Ok(())
  }
}

pub(in super::super) async fn dial_seed_target(
  dialer: SeedTargetDialer,
  meta: PathMeta,
  dur: Duration,
) -> CoreResult<SeedRpcConn, SeedDialErr> {
  #[cfg(feature = "quic-mtls")]
  {
    let SeedTargetDialer::Peer(ep) = dialer;
    let nc = rpc_to_spi_net_class(meta.net_class);
    match timeout(dur, ep.connect_addr(meta.addr, nc, true)).await {
      Ok(Ok(conn)) => Ok(conn),
      Ok(Err(err @ Error::Invalid(_))) => Err(SeedDialErr::Fatal(err)),
      Ok(Err(err)) => Err(SeedDialErr::Transient(format!(
        "connect `{}` failed: {err}",
        meta.addr
      ))),
      Err(_) => Err(SeedDialErr::Transient(format!(
        "connect `{}` timed out",
        meta.addr
      ))),
    }
  }
  #[cfg(not(feature = "quic-mtls"))]
  {
    if meta.net_class == RpcNetClass::Public {
      return Err(SeedDialErr::Fatal(Error::Invalid(String::from(
        "NetClass::Public peer link requires the `quic-mtls` feature and peer mTLS credentials",
      ))));
    }
    let SeedTargetDialer::Plain(ep) = dialer;
    match timeout(dur, ep.connect(meta.addr)).await {
      Ok(Ok(conn)) => Ok(conn),
      Ok(Err(err)) => Err(SeedDialErr::Transient(format!(
        "connect `{}` failed: {err}",
        meta.addr
      ))),
      Err(_) => Err(SeedDialErr::Transient(format!(
        "connect `{}` timed out",
        meta.addr
      ))),
    }
  }
}

#[cfg(feature = "role-kv")]
pub(in super::super) async fn dial_seed_unary_client(
  dialer: SeedTargetDialer,
  addr: SocketAddr,
  net_class: SpiNetClass,
  deadline: Deadline,
  conn_timeout: Duration,
) -> CoreResult<SeedUnaryClient, String> {
  #[cfg(feature = "quic-mtls")]
  {
    let SeedTargetDialer::Peer(ep) = dialer;
    let conn = timeout_at(
      deadline,
      timeout(conn_timeout, ep.connect_addr(addr, net_class, true)),
    )
    .await
    .map_err(|_| format!("connect `{addr}` budget elapsed"))?
    .map_err(|_| format!("connect `{addr}` timed out"))?
    .map_err(|e| format!("connect `{addr}` failed: {e}"))?;
    Ok(ConnRpcClient::new(conn))
  }
  #[cfg(not(feature = "quic-mtls"))]
  {
    if net_class == SpiNetClass::Public {
      return Err(String::from(
        "NetClass::Public peer link requires the `quic-mtls` feature and peer mTLS credentials",
      ));
    }
    let SeedTargetDialer::Plain(ep) = dialer;
    let conn = timeout_at(deadline, timeout(conn_timeout, ep.connect(addr)))
      .await
      .map_err(|_| format!("connect `{addr}` budget elapsed"))?
      .map_err(|_| format!("connect `{addr}` timed out"))?
      .map_err(|e| format!("connect `{addr}` failed: {e}"))?;
    Ok(RpcClient::new(conn))
  }
}

impl SeedConnCache {
  pub(super) fn validate_mtls_cfg(&self) -> Result<()> {
    ensure_plain_peer_mtls_disabled(&[], 2, self.peer_mtls.as_ref(), self.endpoints.as_ref())
  }

  #[cfg(feature = "quic-mtls")]
  fn peer_dialer(&mut self, core_idx: usize) -> Result<Rc<PeerClientEndpoint<PlatDriver>>> {
    if let Some(ep) = &self.peer_ep {
      return Ok(Rc::clone(ep));
    }
    let mut transport =
      PeerTransportCfg::from_resolved(core_idx, self.peer_mtls.as_ref(), DEFAULT_PEER_ALPN)?;
    transport.plain_cfg = transport.plain_cfg.with_handshake_timeout(CONNECT_TIMEOUT);
    let ep_cfg = transport
      .endpoint_cfg
      .clone()
      .with_handshake_timeout(CONNECT_TIMEOUT);
    transport = transport.with_endpoint_cfg(ep_cfg);
    let ep = Rc::new(PeerClientEndpoint::new(current_net_core(), transport));
    self.peer_ep = Some(Rc::clone(&ep));
    Ok(ep)
  }

  pub(in super::super) fn prepare_dialers(
    &mut self,
    core_idx: usize,
    metas: Vec<PathMeta>,
  ) -> Result<Vec<(PathMeta, SeedTargetDialer)>> {
    self.validate_mtls_cfg()?;
    #[cfg(feature = "quic-mtls")]
    {
      let ep = self.peer_dialer(core_idx)?;
      Ok(
        metas
          .into_iter()
          .map(|meta| (meta, SeedTargetDialer::Peer(Rc::clone(&ep))))
          .collect(),
      )
    }
    #[cfg(not(feature = "quic-mtls"))]
    {
      if metas.iter().any(|m| m.net_class == RpcNetClass::Public) {
        return Err(Error::Invalid(String::from(
          "NetClass::Public peer link requires the `quic-mtls` feature and peer mTLS credentials",
        )));
      }
      let mut out = Vec::with_capacity(metas.len());
      for meta in metas {
        let ep = cached_ep_for(core_idx, meta.addr, &mut self.v4_ep, &mut self.v6_ep)?;
        out.push((meta, SeedTargetDialer::Plain(ep)));
      }
      Ok(out)
    }
  }

  #[cfg(feature = "role-kv")]
  pub(in super::super) fn prepare_single_dialer(
    &mut self,
    core_idx: usize,
    addr: SocketAddr,
    net_class: SpiNetClass,
  ) -> Result<SeedTargetDialer> {
    self.validate_mtls_cfg()?;
    #[cfg(feature = "quic-mtls")]
    {
      let _ = (addr, net_class);
      Ok(SeedTargetDialer::Peer(self.peer_dialer(core_idx)?))
    }
    #[cfg(not(feature = "quic-mtls"))]
    {
      if net_class == SpiNetClass::Public {
        return Err(Error::Invalid(String::from(
          "NetClass::Public peer link requires the `quic-mtls` feature and peer mTLS credentials",
        )));
      }
      let ep = cached_ep_for(core_idx, addr, &mut self.v4_ep, &mut self.v6_ep)?;
      Ok(SeedTargetDialer::Plain(ep))
    }
  }
}

pub fn bind_client_ep_for(
  core_idx: usize,
  target: SocketAddr,
) -> Result<Rc<PlainEndpoint<PlatDriver>>> {
  PlainEndpoint::bind(
    current_net_core(),
    ephemeral_bind_for(target),
    plain_cfg(core_idx).with_accept_enabled(false),
  )
  .map(Rc::new)
  .map_err(|err| Error::Server(format!("kv client bind failed: {err}")))
}

#[cfg(not(feature = "quic-mtls"))]
pub(super) fn cached_ep_for(
  core_idx: usize,
  addr: SocketAddr,
  v4_ep: &mut Option<Rc<PlainEndpoint<PlatDriver>>>,
  v6_ep: &mut Option<Rc<PlainEndpoint<PlatDriver>>>,
) -> Result<Rc<PlainEndpoint<PlatDriver>>> {
  let slot = if addr.is_ipv6() { v6_ep } else { v4_ep };
  if let Some(ep) = slot {
    return Ok(Rc::clone(ep));
  }
  let ep = bind_client_ep_for(core_idx, addr)?;
  *slot = Some(Rc::clone(&ep));
  Ok(ep)
}
