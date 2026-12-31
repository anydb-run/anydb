//! Topology seed discovery, startup shard planning, and core-0 ready announcement.

use std::{
  collections::BTreeSet,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::Path,
};

use anydb_cluster_topo::TopoSnapshot;
use anydb_net::Shutdown;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{Locality, NetClass, NodeEndpointSet, NodeId, PlaneMask, offset_peer_addr};
use hio_chan::mpmc;
use hio_exec::{Either, select};

use super::{
  super::{
    super::{
      node_kv_dispatch::shard_owner_core,
      node_topo::{MemberUpdate, TopoAnnounceReq, WireShardGrant},
      node_topo_sync::{
        allocate_incarnation_from_seeds_with_mtls, announce_to_seeds_with_mtls,
        publish_startup_grants, split_startup_grants,
      },
      obj_adapter::NodeObjStore,
    },
    CoreBootPlan, CoreLeaseCmd, KvNodeMesh,
  },
  format::resolve_shard_format,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::ResolvedRoles,
};

fn collect_topo_seeds(cfg: &DaemonCfg, roles: ResolvedRoles) -> Vec<SocketAddr> {
  let mut out_li = Vec::new();
  let mut self_li = Vec::new();
  let self_id = cfg.engine.shared.node_id;
  // Data peers can serve snapshots, but must never acknowledge a topology mutation.
  for &(id, addr) in &cfg.node.consensus_peer_li {
    let is_self = self_id == Some(id);
    if is_self && roles.consensus && cfg.node.consensus_learner {
      continue;
    }
    if is_self {
      if !self_li.contains(&addr) {
        self_li.push(addr);
      }
    } else if !out_li.contains(&addr) {
      out_li.push(addr);
    }
  }
  if roles.consensus
    && !cfg.node.consensus_learner
    && let Some(pb) = cfg.node.peer_listen
  {
    let self_w = offset_peer_addr(pb, 2);
    if !self_li.contains(&self_w) {
      self_li.push(self_w);
    }
  }
  // Order already-running remote peers before self so a restarting node avoids local boot stalls.
  for addr in self_li {
    if !out_li.contains(&addr) {
      out_li.push(addr);
    }
  }
  out_li
}

/// Loopback sentinel advertised by purely local single-node deployments.
const SINGLE_NODE_LOCAL_ENDPOINT: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

/// Resolves this node's advertised KV endpoint set.
///
/// Only a purely local deployment (no topology seed and no KV peer) may fall back to
/// the loopback sentinel; distributed deployments must configure a valid endpoint.
fn self_kv_endpoint_set(cfg: &DaemonCfg, topo_seed_li: &[SocketAddr]) -> Result<NodeEndpointSet> {
  if let Some(set) = cfg
    .dir_services
    .effective_advertise_endpoints(cfg.node.peer_listen)?
  {
    return Ok(set);
  }
  if !topo_seed_li.is_empty() || !cfg.node.kv_peer_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "distributed KV node requires advertise_endpoint_li or peer_listen",
    )));
  }
  NodeEndpointSet::from_addr(
    SINGLE_NODE_LOCAL_ENDPOINT,
    NetClass::Private,
    PlaneMask::ALL,
  )
  .map_err(|err| Error::Invalid(format!("invalid self kv endpoint: {err}")))
}

/// Resolves the shards this node claims at startup.
///
/// Committed handoff overrides always win, and static `init_shard_li` only fills
/// unassigned shards. Ownership never derives from voting or witness membership:
/// unassigned shards are served by the DATA ring and on-demand takeover (IF146).
fn resolve_authoritative_startup_shards(
  cfg: &DaemonCfg,
  spi_node: NodeId,
  shard_count: u32,
  snap: &TopoSnapshot,
) -> Vec<u64> {
  let (mut seen, mut out_li) = (BTreeSet::new(), Vec::new());
  for &(shard, ov, _) in &snap.shard_override_li {
    if ov.owner == spi_node && shard.0 < u64::from(shard_count) && seen.insert(shard.0) {
      out_li.push(shard.0);
    }
  }
  let is_single_node_bootstrap = cfg.node.kv_peer_li.is_empty()
    && cfg.node.consensus_peer_li.is_empty()
    && snap
      .member_li
      .iter()
      .all(|m| m.id == spi_node || !m.is_role_routable(NodeRoleMask::DATA))
    && snap
      .shard_override_li
      .iter()
      .all(|&(_, ov, _)| ov.owner == spi_node);
  if let Some(ref init_li) = cfg.node.init_shard_li {
    for &sid in init_li {
      if sid >= u64::from(shard_count) || !seen.insert(sid) {
        continue;
      }
      // Static `init_shard_li` only bootstraps unassigned shards; never overwrite persisted handoffs (IF146).
      let reassigned_elsewhere = snap
        .shard_override_li
        .iter()
        .any(|&(s, ov, _)| s.0 == sid && ov.owner != spi_node);
      if !reassigned_elsewhere {
        out_li.push(sid);
      }
    }
  } else if is_single_node_bootstrap {
    out_li.extend((0..u64::from(shard_count)).filter(|&sid| seen.insert(sid)));
  }
  out_li
}

pub(super) async fn revoke_startup_grants(
  mesh: &KvNodeMesh,
  grant_li: &[WireShardGrant],
  spi_node: NodeId,
) {
  for g in grant_li {
    let c = match mesh.lookup_shard_owner(g.shard_id).await {
      Some(core) => core,
      None => shard_owner_core(g.shard_id, mesh.total_cores),
    };
    if let Some(tx) = mesh.ctrl_tx_li.get(c) {
      let (reply, rx) = mpmc::one_async();
      let _ = tx
        .send(CoreLeaseCmd::Drain {
          shard_id: g.shard_id,
          expected_owner: spi_node.0,
          expected_epoch: g.epoch,
          redirect: None,
          reply,
        })
        .await;
      let _ = rx.recv().await;
    }
  }
}

pub(super) struct CoreBootPlanCtx<'a> {
  pub(super) cfg: &'a DaemonCfg,
  pub(super) roles: ResolvedRoles,
  pub(super) core_idx: usize,
  pub(super) spi_node: NodeId,
  pub(super) mesh: &'a KvNodeMesh,
  pub(super) obj_store: &'a NodeObjStore,
  pub(super) base_dir: &'a Path,
  pub(super) stop: &'a Shutdown,
}

pub(super) async fn build_core_boot_plan(ctx: CoreBootPlanCtx<'_>) -> Result<Option<CoreBootPlan>> {
  let CoreBootPlanCtx {
    cfg,
    roles,
    core_idx,
    spi_node,
    mesh,
    obj_store,
    base_dir,
    stop,
  } = ctx;
  if core_idx != 0 {
    let rx = mesh
      .boot_plan_rx_li
      .get(core_idx - 1)
      .ok_or_else(|| Error::Invalid(format!("missing boot plan slot for core {core_idx}")))?;
    return match select(stop.wait(), rx.recv()).await {
      Either::Right(Ok(p)) => Ok(Some(p)),
      Either::Left(()) => Ok(None),
      Either::Right(Err(_)) => Err(Error::Stopped),
    };
  }
  let topo_seed_li = collect_topo_seeds(cfg, roles);
  if topo_seed_li.is_empty() && !cfg.node.kv_peer_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "distributed KV requires a witness topology endpoint",
    )));
  }
  let self_ep_li = self_kv_endpoint_set(cfg, &topo_seed_li)?;
  let fmt = resolve_shard_format(cfg, core_idx, &topo_seed_li, obj_store, base_dir, stop).await?;
  let (incarnation, snap) = if !topo_seed_li.is_empty() {
    let (inc, sc, remote_snap) = allocate_incarnation_from_seeds_with_mtls(
      &topo_seed_li,
      core_idx,
      &MemberUpdate {
        id: spi_node,
        incarnation: 0,
        locality: Locality::default(),
        endpoint_li: self_ep_li.clone(),
        roles: NodeRoleMask::DATA,
        ready_roles: NodeRoleMask::EMPTY,
        active: false,
      },
      stop,
      cfg.dir_services.peer_mtls.as_ref(),
      cfg.dir_services.advertise_endpoint_li.as_ref(),
    )
    .await?;
    if sc != 0 && sc != fmt.shard_count {
      return Err(Error::Invalid(format!(
        "shard format conflict: seed topology shard_count {sc} differs from resolved shard_count {}",
        fmt.shard_count
      )));
    }
    mesh.topo.merge_snapshot(fmt.shard_count, remote_snap).await;
    let (_, cur_snap) = mesh.topo.snapshot().await?;
    (inc, cur_snap)
  } else {
    // Commit the durable format before any membership mutation makes it immutable.
    mesh
      .topo
      .set_shard_format(fmt.shard_count, fmt.route_alg_ver)
      .await?;
    let inc = mesh
      .topo
      .allocate_incarnation(
        spi_node,
        (Locality::default(), self_ep_li),
        NodeRoleMask::DATA,
        NodeRoleMask::EMPTY,
        false,
      )
      .await?;
    let (_, cur_snap) = mesh.topo.snapshot().await?;
    (inc, cur_snap)
  };
  let startup_shard_li =
    resolve_authoritative_startup_shards(cfg, spi_node, fmt.shard_count, &snap);
  let plan = CoreBootPlan {
    incarnation,
    shard_count: fmt.shard_count,
    route_alg_ver: fmt.route_alg_ver,
    startup_shard_li,
    topo_seed_li,
  };
  for tx in &mesh.boot_plan_tx_li {
    let _ = tx.try_send(plan.clone());
  }
  Ok(Some(plan))
}

pub(super) async fn announce_core0_ready(
  cfg: &DaemonCfg,
  core_spi: (usize, NodeId),
  plan: &CoreBootPlan,
  mesh: &KvNodeMesh,
  all_grant_li: &[WireShardGrant],
  stop: &Shutdown,
) -> Result<()> {
  let (core_idx, spi_node) = core_spi;
  let self_ep_li = self_kv_endpoint_set(cfg, &plan.topo_seed_li)?;
  if !plan.topo_seed_li.is_empty() {
    let (_, _, startup_snap) = mesh.topo.build_snapshot().await?;
    let split = split_startup_grants(&startup_snap, spi_node, plan.incarnation, all_grant_li);
    let req = TopoAnnounceReq {
      node_id: spi_node.0,
      incarnation: plan.incarnation,
      locality: Locality::default(),
      endpoint_li: self_ep_li,
      role_bits: NodeRoleMask::DATA.raw(),
      ready_role_bits: NodeRoleMask::DATA.raw(),
      active: true,
      shard_li: split.carry,
    };
    let (sc, seed_snap) = announce_to_seeds_with_mtls(
      &plan.topo_seed_li,
      core_idx,
      &req,
      stop,
      cfg.dir_services.peer_mtls.as_ref(),
      cfg.dir_services.advertise_endpoint_li.as_ref(),
    )
    .await?;
    if sc != plan.shard_count {
      return Err(Error::Invalid(format!(
        "shard format conflict: announcement shard_count {sc} differs from planned shard_count {}",
        plan.shard_count
      )));
    }
    mesh.topo.merge_snapshot(sc, seed_snap).await;
    publish_startup_grants(&plan.topo_seed_li, core_idx, &split.deferred, mesh, stop).await
  } else {
    let update = MemberUpdate {
      id: spi_node,
      incarnation: plan.incarnation,
      locality: Locality::default(),
      endpoint_li: self_ep_li,
      roles: NodeRoleMask::DATA,
      ready_roles: NodeRoleMask::DATA,
      active: true,
    };
    mesh
      .topo
      .authoritative_announce(update, all_grant_li.to_vec(), plan.shard_count)
      .await
      .map(|_| ())
  }
}
