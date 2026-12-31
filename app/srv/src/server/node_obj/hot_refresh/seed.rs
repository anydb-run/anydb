//! Seed `SVC_TOPO` RPC cache and long-poll helpers for `node_obj` endpoint hot refresh.

use core::{result::Result as CoreResult, time::Duration};
use std::{net::SocketAddr, rc::Rc};

use anydb_cluster_topo::TopoSnapshot;
use anydb_runtime_meta::ResolvedPeerMtlsCfg;
#[cfg(not(feature = "quic-mtls"))]
use anydb_spi_type::NetClass as SpiNetClass;
use anydb_spi_type::NodeEndpointSet;
use hio::PlatDriver;
#[cfg(feature = "quic-mtls")]
use hio::current_net_core;
use hio_ctrl::KeyedCooldown;
use hio_exec::{timeout, try_now_ns};
#[cfg(not(feature = "quic-mtls"))]
use hio_quic_plain::PlainEndpoint;
#[cfg(not(feature = "quic-mtls"))]
use hio_rpc::RpcClient;
use hio_rpc::{CallOpts, RpcErr};
#[cfg(feature = "quic-mtls")]
use hio_rpc::{ConnRpcClient, PeerRpcConn};
use ihash::{HashMap, HashMapExt};

use super::super::super::{
  node::resolve_net_class,
  node_topo::{SVC_TOPO, TopoSyncPayload, WireSnapReq, WireSyncResp},
  node_topo_sync::{SeedRpcCallErr, TopoSeedPollOutcome, TopoSeedPollSource, poll_topo_seed_once},
};
#[cfg(not(feature = "quic-mtls"))]
use super::super::rpc::ec_pool_endpoint_for;
#[cfg(not(feature = "quic-mtls"))]
use super::ensure_refresh_mtls_allowed;
use crate::error::Result;
#[cfg(feature = "quic-mtls")]
use crate::server::peer_mtls::{DEFAULT_PEER_ALPN, PeerClientEndpoint, PeerTransportCfg};

const SEED_CONNECT_TIMEOUT: Duration = Duration::from_millis(800);
const SEED_FAIL_COOLDOWN: Duration = Duration::from_millis(1_000);

#[cfg(feature = "quic-mtls")]
type SeedRpcClient = ConnRpcClient<PeerRpcConn<PlatDriver>>;
#[cfg(not(feature = "quic-mtls"))]
type SeedRpcClient = RpcClient<PlatDriver>;

pub(super) struct ObjSeedConnCache {
  #[cfg(feature = "quic-mtls")]
  endpoint: PeerClientEndpoint<PlatDriver>,
  #[cfg(not(feature = "quic-mtls"))]
  v4_ep: Option<Rc<PlainEndpoint<PlatDriver>>>,
  #[cfg(not(feature = "quic-mtls"))]
  v6_ep: Option<Rc<PlainEndpoint<PlatDriver>>>,
  conn_map: HashMap<SocketAddr, Rc<SeedRpcClient>>,
  fail_until: KeyedCooldown<SocketAddr>,
}

impl ObjSeedConnCache {
  pub(super) fn new(core_idx: usize, peer_mtls: Option<&ResolvedPeerMtlsCfg>) -> Result<Self> {
    #[cfg(feature = "quic-mtls")]
    {
      let hs = SEED_CONNECT_TIMEOUT;
      let mut transport = PeerTransportCfg::from_resolved(core_idx, peer_mtls, DEFAULT_PEER_ALPN)?;
      transport.plain_cfg = transport.plain_cfg.with_handshake_timeout(hs);
      let ep_cfg = transport.endpoint_cfg.clone().with_handshake_timeout(hs);
      transport = transport.with_endpoint_cfg(ep_cfg);
      Ok(Self {
        endpoint: PeerClientEndpoint::new(current_net_core(), transport),
        conn_map: HashMap::new(),
        fail_until: KeyedCooldown::new(),
      })
    }
    #[cfg(not(feature = "quic-mtls"))]
    {
      let _ = core_idx;
      ensure_refresh_mtls_allowed(peer_mtls)?;
      Ok(Self {
        v4_ep: None,
        v6_ep: None,
        conn_map: HashMap::new(),
        fail_until: KeyedCooldown::new(),
      })
    }
  }

  pub(super) fn clear(&mut self) {
    self.conn_map.clear();
  }

  async fn get_or_connect(
    &mut self,
    core_idx: usize,
    endpoints: Option<&NodeEndpointSet>,
    addr: SocketAddr,
  ) -> CoreResult<Rc<SeedRpcClient>, ()> {
    if let Some(existing) = self.conn_map.get(&addr) {
      if !existing.is_peer_draining() && !existing.is_closed() {
        return Ok(Rc::clone(existing));
      }
      self.conn_map.remove(&addr);
    }
    #[cfg(feature = "quic-mtls")]
    let rpc = {
      let _ = core_idx;
      let nc = resolve_net_class(addr, endpoints, 2);
      let conn = timeout(
        SEED_CONNECT_TIMEOUT,
        self.endpoint.connect_addr(addr, nc, true),
      )
      .await
      .ok()
      .and_then(CoreResult::ok)
      .ok_or(())?;
      Rc::new(ConnRpcClient::new(conn))
    };
    #[cfg(not(feature = "quic-mtls"))]
    let rpc = {
      if resolve_net_class(addr, endpoints, 2) == SpiNetClass::Public {
        return Err(());
      }
      let ep = ec_pool_endpoint_for(
        addr,
        core_idx,
        SEED_CONNECT_TIMEOUT,
        &mut self.v4_ep,
        &mut self.v6_ep,
      )
      .map_err(|_| ())?;
      let conn = timeout(SEED_CONNECT_TIMEOUT, ep.connect(addr))
        .await
        .ok()
        .and_then(CoreResult::ok)
        .ok_or(())?;
      Rc::new(RpcClient::new(conn))
    };
    self.conn_map.insert(addr, Rc::clone(&rpc));
    Ok(rpc)
  }

  fn invalidate(&mut self, addr: SocketAddr) {
    self.conn_map.remove(&addr);
    self.fail_until.arm(
      addr,
      SEED_FAIL_COOLDOWN,
      (),
      try_now_ns().unwrap_or_default(),
    );
  }
}

pub(super) async fn poll_topo_seeds(
  cache: &mut ObjSeedConnCache,
  core_idx: usize,
  endpoints: Option<&NodeEndpointSet>,
  seed_addrs: &[SocketAddr],
  min_ver: u64,
  wait_ms: u64,
  seed_cursor: &mut usize,
) -> Option<TopoSyncPayload> {
  match poll_topo_seed_once(
    cache,
    core_idx,
    endpoints,
    seed_addrs,
    min_ver,
    wait_ms,
    seed_cursor,
  )
  .await
  {
    TopoSeedPollOutcome::Payload(payload) => Some(*payload),
    TopoSeedPollOutcome::Failed => None,
  }
}

impl TopoSeedPollSource for ObjSeedConnCache {
  type Target = SocketAddr;

  fn poll_seed_targets(&mut self, seed_addrs: &[SocketAddr]) -> Vec<SocketAddr> {
    seed_addrs.to_vec()
  }

  fn poll_target_in_cooldown(&self, target: &SocketAddr, now_ns: u64) -> bool {
    self.fail_until.is_active(target, now_ns)
  }

  fn observe_poll_snapshot(&mut self, _snap: &TopoSnapshot) {}

  fn invalidate_payload_target(&mut self, target: &SocketAddr) {
    self.invalidate(*target);
  }

  async fn call_seed_target(
    &mut self,
    core_idx: usize,
    endpoints: Option<&NodeEndpointSet>,
    target: &SocketAddr,
    method_id: u32,
    req: &WireSnapReq,
    wait_dur: Duration,
  ) -> CoreResult<WireSyncResp, SeedRpcCallErr> {
    let Ok(rpc) = self.get_or_connect(core_idx, endpoints, *target).await else {
      self.invalidate(*target);
      return Err(SeedRpcCallErr::Retry(
        String::from("seed connect failed"),
        true,
      ));
    };
    let call = rpc.unary_with_opts::<WireSnapReq, WireSyncResp>(
      SVC_TOPO,
      method_id,
      req,
      CallOpts::default().with_timeout(wait_dur),
    );
    match timeout(wait_dur, call).await {
      Ok(Ok(wire)) => Ok(wire),
      Ok(Err(err)) if !matches!(err, RpcErr::Closed | RpcErr::Transport(_) | RpcErr::Timeout) => {
        Err(SeedRpcCallErr::Retry(err.to_string(), false))
      }
      Ok(Err(err)) => {
        self.invalidate(*target);
        Err(SeedRpcCallErr::Retry(err.to_string(), true))
      }
      Err(_) => {
        self.invalidate(*target);
        Err(SeedRpcCallErr::Retry(
          String::from("seed RPC timed out"),
          true,
        ))
      }
    }
  }
}
