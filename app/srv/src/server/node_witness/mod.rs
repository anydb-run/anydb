//! Embedded consensus witness host, authoritative core-0 lease/topo state machine, and `SVC_LEASE` RPC (`P03` + `IF51` + `IF145`).

#[cfg(feature = "role-consensus")]
mod ctrl;
mod relay;
#[cfg(feature = "role-consensus")]
mod relay_loop;
#[cfg(feature = "role-consensus")]
mod transport;

#[cfg(feature = "role-consensus")]
use core::cell::RefCell;
#[cfg(feature = "role-consensus")]
use std::{net::SocketAddr, rc::Rc};

#[cfg(all(feature = "role-consensus", not(feature = "quic-mtls")))]
use hio::current_net_core;
#[cfg(feature = "role-consensus")]
use hio::fs::create_dir_all;
#[cfg(all(feature = "role-consensus", feature = "role-kv"))]
pub(in crate::server) use relay::WitnessLeaseOp;
#[cfg(feature = "role-consensus")]
pub(in crate::server) use relay::WitnessTopoSync;
#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
pub(in crate::server) use relay::rpc_one_with_stop;
pub use relay::{
  WitnessCtrlCmd, WitnessCtrlRx, WitnessCtrlTx, WitnessRelayMesh, WitnessStatus,
  cluster_spi_node_id, witness_ctrl_channel,
};
#[cfg(feature = "role-consensus")]
pub use relay::{cluster_memento_node_id, witness_peer_endpoint_sets};
#[cfg(feature = "role-consensus")]
use {
  anydb_cluster_consensus::{
    HioFsDurableLog, WalIdentity, WitnessDriver, WitnessNetCfg, WitnessNode,
    WitnessStreamExtHandler,
  },
  anydb_net::Shutdown,
  hio::PlatDriver,
  ihash::hash64,
  quepaxa_io::ConsensusCfg,
};
#[cfg(all(feature = "role-consensus", not(feature = "quic-mtls")))]
use {
  hio_quic_plain::{PlainConn, PlainEndpointSet},
  transport::{bind_client_eps, ensure_plain_witness_allowed},
};
#[cfg(all(feature = "role-consensus", feature = "quic-mtls"))]
use {hio_rpc::PeerRpcConn, transport::PeerWitnessTransport};

#[cfg(feature = "role-consensus")]
use self::ctrl::{resolve_witness_timing, try_set_dir_nocow, try_set_empty_wal_nocow};
#[cfg(feature = "role-consensus")]
use self::relay::{WitnessCoreExtHandler, witness_peer_endpoint_sets_with_endpoints};
#[cfg(feature = "role-consensus")]
use self::relay_loop::spawn_witness_loops;
#[cfg(all(feature = "role-consensus", not(feature = "quic-mtls")))]
use super::node::plain_cfg;
#[cfg(feature = "role-consensus")]
use super::{
  bootstrap::ListenerHandle,
  node::{now_ms, service_peer_addr},
  node_topo::boot_witness_topo,
};
#[cfg(feature = "role-consensus")]
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::ResolvedRoles,
};

#[cfg(all(feature = "role-consensus", feature = "quic-mtls"))]
type WitnessPeerConn = PeerRpcConn<PlatDriver>;
#[cfg(all(feature = "role-consensus", not(feature = "quic-mtls")))]
type WitnessPeerConn = PlainConn<PlatDriver>;
#[cfg(feature = "role-consensus")]
type ActiveWitnessNode = WitnessNode<PlatDriver, HioFsDurableLog<PlatDriver>, WitnessPeerConn>;

/// Returns the effective witness listener addresses with the witness service port offset applied.
#[cfg(feature = "role-consensus")]
pub fn witness_listen_addrs(cfg: &DaemonCfg) -> Vec<SocketAddr> {
  let mut out = Vec::new();
  for base in cfg
    .dir_services
    .effective_peer_listen_li(cfg.node.peer_listen)
  {
    let addr = service_peer_addr(base, 2);
    if !out.contains(&addr) {
      out.push(addr);
    }
  }
  out
}

#[cfg(feature = "role-consensus")]
fn local_witness_cluster_id(cluster_identity: Option<[u8; 16]>) -> Result<u64> {
  let bytes = cluster_identity
    .filter(|id| *id != [0; 16])
    .ok_or_else(|| {
      Error::Server(String::from(
        "local witness requires a non-zero object store cluster identity",
      ))
    })?;
  let id = hash64(&bytes);
  if id == 0 {
    return Err(Error::Server(String::from(
      "local witness derived zero cluster_id from object store identity",
    )));
  }
  Ok(id)
}

#[cfg(feature = "role-consensus")]
struct WitnessNodeSpec<'a> {
  cluster_id: u64,
  node_id: u32,
  core_idx: usize,
  listen_addrs: &'a [SocketAddr],
  learner_mode: bool,
}

#[cfg(feature = "role-consensus")]
async fn start_witness_node(
  cfg: &DaemonCfg,
  spec: WitnessNodeSpec<'_>,
  peer_li: &[(u32, SocketAddr)],
) -> Result<Rc<ActiveWitnessNode>> {
  let Some(&primary_listen) = spec.listen_addrs.first() else {
    return Err(Error::Invalid(String::from(
      "witness node requires at least one listen address",
    )));
  };
  let identity = WalIdentity::new(spec.cluster_id, u64::from(spec.node_id)).ok_or_else(|| {
    Error::Invalid(String::from(
      "witness node requires non-zero cluster_id and node_id",
    ))
  })?;
  let base_dir = cfg
    .engine
    .shared
    .data_dir
    .as_ref()
    .ok_or_else(|| Error::Invalid(String::from("role-consensus requires data_dir")))?;
  let witness_dir = base_dir.join(format!("witness-node-{}", spec.node_id));
  create_dir_all(&witness_dir).await.map_err(|err| {
    Error::Server(format!(
      "failed to create witness dir `{}`: {err}",
      witness_dir.display()
    ))
  })?;
  try_set_dir_nocow(&witness_dir);
  let log = HioFsDurableLog::open_bound(hio::current_driver().clone(), witness_dir, identity)
    .await
    .map_err(|err| Error::Server(format!("witness log open failed: {err}")))?;
  try_set_empty_wal_nocow(&log.wal_path()).await;
  let self_id = cluster_memento_node_id(spec.node_id)?;
  let mut member_li = if spec.learner_mode {
    Vec::new()
  } else {
    vec![self_id]
  };
  for &(peer_id, _) in peer_li {
    let mid = cluster_memento_node_id(peer_id)?;
    if (!spec.learner_mode || mid != self_id) && !member_li.contains(&mid) {
      member_li.push(mid);
    }
  }
  if spec.learner_mode && member_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "consensus_learner requires at least one initial voter in consensus_peer_li",
    )));
  }
  let mut net_cfg = WitnessNetCfg::default();
  let (heartbeat_tick, retransmit_tick) =
    resolve_witness_timing(cfg.dir_services.heartbeat_ms, &mut net_cfg)?;
  let endpoints = cfg.dir_services.advertise_endpoint_li.as_ref();
  let peer_mtls = cfg.dir_services.peer_mtls.as_ref();
  let endpoint_sets = witness_peer_endpoint_sets_with_endpoints(spec.node_id, peer_li, endpoints)?;
  #[cfg(not(feature = "quic-mtls"))]
  ensure_plain_witness_allowed(peer_mtls, spec.listen_addrs, &endpoint_sets, endpoints)?;
  let cons_cfg = ConsensusCfg {
    self_id,
    member_li,
    retransmit_tick,
    heartbeat_tick,
    max_payload_byte: 64 * 1024,
  };
  let driver = if spec.learner_mode {
    WitnessDriver::open_learner_bound(cons_cfg, log, now_ms()).await
  } else {
    WitnessDriver::open_bound(cons_cfg, log, now_ms()).await
  }
  .map_err(|err| Error::Server(format!("witness driver open failed: {err}")))?;
  #[cfg(feature = "quic-mtls")]
  let witness = {
    let _ = primary_listen;
    let transport = PeerWitnessTransport::bind(
      spec.core_idx,
      spec.listen_addrs,
      peer_mtls,
      endpoints,
      &net_cfg,
    )?;
    Rc::new(
      WitnessNode::start_with_transport(driver, transport, net_cfg)
        .map_err(|err| Error::Server(format!("witness node start failed: {err}")))?,
    )
  };
  #[cfg(not(feature = "quic-mtls"))]
  let witness = {
    let net = current_net_core();
    let server_set = PlainEndpointSet::bind_all(net, spec.listen_addrs, plain_cfg(spec.core_idx))
      .map_err(|err| Error::Server(format!("witness bind failed: {err}")))?;
    let (client_ep, alt_client_ep) = bind_client_eps(
      primary_listen,
      spec.listen_addrs,
      spec.node_id,
      spec.core_idx,
      peer_li,
    )?;
    Rc::new(
      WitnessNode::start_multipath(driver, server_set, client_ep, alt_client_ep, net_cfg)
        .map_err(|err| Error::Server(format!("witness node start failed: {err}")))?,
    )
  };
  let comm_peers = witness.comm_peer_li();
  for (peer_id, ep_set) in endpoint_sets {
    let mid = cluster_memento_node_id(peer_id)?;
    if comm_peers.contains(&mid) {
      witness.try_set_peer_endpoints(mid, ep_set).map_err(|err| {
        Error::Server(format!(
          "witness try_set_peer_endpoints `{peer_id}` failed: {err}"
        ))
      })?;
    }
  }
  Ok(witness)
}

/// Returns `true` when this node hosts a local co-located or dedicated witness replica.
#[cfg(feature = "role-consensus")]
pub(super) fn uses_local_witness(cfg: &DaemonCfg, roles: ResolvedRoles) -> bool {
  if roles.consensus {
    return cfg!(feature = "role-consensus");
  }
  roles.kv
    && roles.obj
    && cfg.node.consensus_peer_li.is_empty()
    && cfg.node.kv_peer_li.is_empty()
    && cfg.node.obj_peer_li.is_empty()
    && !cfg.node.consensus_learner
    && cfg!(feature = "role-consensus")
}

/// Options for [`boot_node_witness_with_relay_and_cluster_identity`].
#[cfg(feature = "role-consensus")]
pub struct WitnessBootOpts {
  pub node_id: u32,
  pub core_idx: usize,
  pub relay: Option<WitnessRelayMesh>,
  pub cluster_identity: Option<[u8; 16]>,
}

/// Starts embedded witness consensus wired to `opts.relay` and binds the co-located local witness
/// to the object store's stable 128-bit cluster identity instead of any default value.
#[cfg(feature = "role-consensus")]
pub async fn boot_node_witness_with_relay_and_cluster_identity(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  opts: WitnessBootOpts,
  stop: &Shutdown,
) -> Result<Option<ListenerHandle>> {
  boot_node_witness_inner(cfg, roles, opts, stop).await
}

#[cfg(feature = "role-consensus")]
async fn boot_node_witness_inner(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  opts: WitnessBootOpts,
  stop: &Shutdown,
) -> Result<Option<ListenerHandle>> {
  if opts.core_idx != 0 {
    return Ok(None);
  }
  let peer_li: &[(u32, SocketAddr)] = if roles.consensus {
    &cfg.node.consensus_peer_li
  } else {
    &[]
  };
  let (listen_addrs, cluster_id) = if roles.consensus {
    let cluster_id =
      cfg.node.cluster_id.filter(|&id| id != 0).ok_or_else(|| {
        Error::Invalid(String::from("role-consensus requires non-zero cluster_id"))
      })?;
    let listen_addrs = witness_listen_addrs(cfg);
    if listen_addrs.is_empty() {
      return Err(Error::Invalid(String::from(
        "role-consensus requires peer_listen or peer_listen_li",
      )));
    }
    (listen_addrs, cluster_id)
  } else if roles.kv {
    if !cfg.node.consensus_peer_li.is_empty() {
      return Ok(None);
    }
    if !uses_local_witness(cfg, roles) {
      return Err(Error::Invalid(String::from(
        "role-kv requires non-empty consensus_peer_li or explicit role-consensus",
      )));
    }
    if cfg.node.cluster_id == Some(0) {
      return Err(Error::Invalid(String::from(
        "cluster_id must be greater than zero",
      )));
    }
    let addr: SocketAddr = "127.0.0.1:0"
      .parse()
      .map_err(|_| Error::Invalid(String::from("invalid local witness addr")))?;
    let cluster_id = match cfg.node.cluster_id.filter(|&id| id != 0) {
      Some(id) => id,
      None => local_witness_cluster_id(opts.cluster_identity)?,
    };
    (vec![addr], cluster_id)
  } else {
    return Ok(None);
  };

  let relay_mesh = match opts.relay {
    Some(mesh) => mesh,
    None => WitnessRelayMesh::new(1),
  };
  let learner = roles.consensus && cfg.node.consensus_learner;
  let spec = WitnessNodeSpec {
    cluster_id,
    node_id: opts.node_id,
    core_idx: opts.core_idx,
    listen_addrs: &listen_addrs,
    learner_mode: learner,
  };
  let witness = start_witness_node(cfg, spec, peer_li).await?;
  let ext_handler = Rc::new(WitnessCoreExtHandler {
    lease_req_tx: relay_mesh.lease_req_tx.clone(),
    stopped_rx: relay_mesh.stopped_rx.clone(),
    topo_hooks: RefCell::new(None),
  });
  witness.set_stream_ext_handler(Some(
    Rc::clone(&ext_handler) as Rc<dyn WitnessStreamExtHandler<_>>
  ));

  let (topo_hooks, topo_handle) = boot_witness_topo(
    cfg,
    roles,
    opts.node_id,
    witness.incarnation(),
    &relay_mesh,
    stop,
  )?;
  *ext_handler.topo_hooks.borrow_mut() = Some(topo_hooks.clone());

  Ok(Some(
    spawn_witness_loops(
      witness,
      relay_mesh,
      ext_handler,
      topo_hooks,
      topo_handle,
      stop,
    )
    .await?,
  ))
}
