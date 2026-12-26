//! Per-core KV storage / remote client startup orchestration (`boot_node_kv*`).

use std::rc::Rc;

use anydb_net::Shutdown;
#[cfg(feature = "role-kv")]
use {
  anydb_cache_hybrid::{HybridAdmit, HybridCache, TinyLfuAdmission, open_region_cache},
  anydb_cluster_route::ClusterRouter,
  anydb_cluster_topo::{TopoSnapshot, TopoView},
  anydb_kv_rpc::KvRpcClient,
  anydb_kv_shard::{HotCfg, RemoteLeaseClient, ShardMgr},
  anydb_spi_cluster::{LeaseGrant, NodeRoleMask},
  anydb_spi_type::{Locality, NetClass, NodeEndpointSet, NodeId, PlaneMask, ShardId},
  core::{cell::OnceCell, time::Duration},
  hio::{Either, select, try_spawn_local_in},
  hio_cache::{HybridCfg, RegionCfg},
  hio_chan::mpmc,
  hio_sync::Notify,
  ihash::{HashSet, HashSetExt},
  std::{
    collections::BTreeMap,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Instant,
  },
};

#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
use super::super::node_witness::uses_local_witness;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use super::super::obj_adapter::NodeObjStore;
#[cfg(feature = "role-kv")]
use super::super::{
  kv_adapter::NodeLocalKv,
  node_kv_dispatch::{
    LeaseRenewArgs, NodeLeaseAuthority, RpcWitnessLeaseAuthority, shard_owner_core,
    spawn_core_kv_mailbox_loop, spawn_kv_rpc_server, spawn_lease_renew_loop,
    spawn_shard_ctrl_router,
  },
  node_topo::{
    DEFAULT_VIRTUAL_SHARD_CNT, MemberUpdate, TopoAnnounceReq, TrackedPeers, WireShardGrant,
    allocate_incarnation_from_seeds, announce_to_seeds, bind_client_ep_for, sync_peer_pool,
    target_for_kv_client,
  },
  sched::BACKGROUND_GROUP,
};
use super::{
  super::{
    bootstrap::ListenerHandle,
    kv_adapter::{NodeKvBackend, RemoteKvStore},
    node_topo::{TopoSyncArgs, build_remote_kv_client, spawn_topo_sync_loops},
    node_witness::cluster_spi_node_id,
  },
  *,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::ResolvedRoles,
};

#[cfg(feature = "role-kv")]
const DEFAULT_CACHE_WRITE_BPS: u64 = 128 * 1024 * 1024;
#[cfg(feature = "role-kv")]
const DEFAULT_CACHE_WRITE_BURST_BYTE: u64 = 16 * 1024 * 1024;
#[cfg(feature = "role-kv")]
const TYPICAL_SST_BLOCK_BYTE: u64 = 8 * 1024;
#[cfg(feature = "role-kv")]
const MIN_EXPECTED_BLOCKS: u64 = 256;

#[cfg(feature = "role-kv")]
fn collect_topo_seeds(cfg: &DaemonCfg, roles: ResolvedRoles) -> Vec<SocketAddr> {
  let mut out_li = Vec::new();
  // Prefer witness peers (`9002`, already listening) and self witness before data `9000` ports.
  for &(_, addr) in &cfg.node.consensus_peer_li {
    if !out_li.contains(&addr) {
      out_li.push(addr);
    }
  }
  if roles.consensus
    && let Some(pb) = cfg.node.peer_listen
  {
    let self_w = kv_service_peer_addr(pb, 2);
    if !out_li.contains(&self_w) {
      out_li.push(self_w);
    }
  }
  for &addr in &cfg.node.kv_peer_li {
    if !out_li.contains(&addr) {
      out_li.push(addr);
    }
  }
  out_li
}

#[cfg(feature = "role-kv")]
fn resolve_authoritative_startup_shards(
  cfg: &DaemonCfg,
  spi_node: NodeId,
  shard_count: u32,
  snap: &TopoSnapshot,
) -> Vec<u64> {
  if cfg.node.consensus_learner {
    return Vec::new();
  }
  let (mut seen, mut out_li) = (HashSet::new(), Vec::new());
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
  } else if cfg.node.kv_peer_li.is_empty() && snap.shard_override_li.is_empty() {
    let mut peers: Vec<u32> = cfg
      .node
      .consensus_peer_li
      .iter()
      .map(|&(id, _)| id)
      .collect();
    peers.sort_unstable();
    peers.dedup();
    if u32::try_from(spi_node.0)
      .ok()
      .is_some_and(|id| peers.contains(&id))
    {
      let n = u64::try_from(peers.len()).unwrap_or(1);
      out_li.extend((0..u64::from(shard_count)).filter(|&sid| {
        u64::from(peers[usize::try_from(sid % n).unwrap_or(0)]) == spi_node.0 && seen.insert(sid)
      }));
    }
  }
  out_li
}

fn requires_kv_backend(cfg: &DaemonCfg, roles: ResolvedRoles) -> bool {
  roles.sql
    || roles.s3
    || roles.compact
    || roles.worker
    || roles.cron
    || (roles.dns && cfg.conf_dir.join("dns.nt").exists())
    || (roles.mail && cfg.conf_dir.join("mail.nt").exists())
}

#[cfg(feature = "role-kv")]
async fn revoke_startup_grants(mesh: &KvNodeMesh, grant_li: &[WireShardGrant], spi_node: NodeId) {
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
          expected_owner: Some(spi_node.0),
          expected_epoch: Some(g.epoch),
          reply,
        })
        .await;
      let _ = rx.recv().await;
    }
  }
}

#[cfg(feature = "role-kv")]
async fn build_core_boot_plan(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  spi_node: NodeId,
  mesh: &KvNodeMesh,
  stop: &Shutdown,
) -> Result<Option<CoreBootPlan>> {
  if core_idx != 0 {
    let rx = mesh
      .boot_plan_rx_li
      .get(core_idx - 1)
      .ok_or_else(|| Error::Invalid(format!("missing boot plan slot for core {core_idx}")))?;
    return match select(stop.wait(), rx.recv()).await {
      Either::Right(Ok(p)) => Ok(Some(p)),
      Either::Left(()) => Ok(None),
      Either::Right(Err(_)) => Err(Error::Server(String::from("core 0 boot plan aborted"))),
    };
  }
  let topo_seed_li = collect_topo_seeds(cfg, roles);
  let self_kv_sock = cfg.node.peer_listen.map_or_else(
    || SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    |pb| kv_service_peer_addr(pb, 0),
  );
  let self_ep_li = NodeEndpointSet::from_addr(self_kv_sock, NetClass::Private, PlaneMask::ALL)
    .map_err(|err| Error::Invalid(format!("invalid self kv endpoint: {err}")))?;
  let mut shard_count = cfg
    .node
    .shard_count
    .unwrap_or_else(|| {
      if topo_seed_li.is_empty() {
        u32::try_from(mesh.total_cores).unwrap_or(1).max(1)
      } else {
        DEFAULT_VIRTUAL_SHARD_CNT
      }
    })
    .max(1);
  let (incarnation, snap) = if !topo_seed_li.is_empty() {
    let (inc, sc, remote_snap) = allocate_incarnation_from_seeds(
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
    )
    .await?;
    if sc > 0 {
      shard_count = sc;
    }
    mesh.topo.merge_snapshot(shard_count, remote_snap).await;
    let (_, cur_snap) = mesh.topo.snapshot().await?;
    (inc, cur_snap)
  } else {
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
    mesh.topo.set_shard_count(shard_count).await;
    let (_, cur_snap) = mesh.topo.snapshot().await?;
    (inc, cur_snap)
  };
  let startup_shard_li = resolve_authoritative_startup_shards(cfg, spi_node, shard_count, &snap);
  let plan = CoreBootPlan {
    incarnation,
    shard_count,
    startup_shard_li,
    topo_seed_li,
  };
  for tx in &mesh.boot_plan_tx_li {
    let _ = tx.try_send(plan.clone());
  }
  Ok(Some(plan))
}

#[cfg(feature = "role-kv")]
async fn announce_core0_ready(
  cfg: &DaemonCfg,
  core_spi: (usize, NodeId),
  plan: &CoreBootPlan,
  mesh: &KvNodeMesh,
  all_grant_li: &[WireShardGrant],
  stop: &Shutdown,
) -> Result<()> {
  let (core_idx, spi_node) = core_spi;
  let self_sock = cfg.node.peer_listen.map_or_else(
    || SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    |pb| kv_service_peer_addr(pb, 0),
  );
  let self_ep_li = NodeEndpointSet::from_addr(self_sock, NetClass::Private, PlaneMask::ALL)
    .map_err(|err| Error::Invalid(format!("invalid self kv endpoint: {err}")))?;
  if !plan.topo_seed_li.is_empty() {
    let req = TopoAnnounceReq {
      node_id: spi_node.0,
      incarnation: plan.incarnation,
      locality: Locality::default(),
      endpoint_li: self_ep_li,
      role_bits: NodeRoleMask::DATA.raw(),
      ready_role_bits: NodeRoleMask::DATA.raw(),
      active: true,
      shard_li: all_grant_li.to_vec(),
    };
    let (sc, seed_snap) = announce_to_seeds(&plan.topo_seed_li, core_idx, &req, stop).await?;
    mesh.topo.merge_snapshot(sc, seed_snap).await;
    Ok(())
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

/// Boots per-core `ShardMgr`, real witness leases, `KvRpcServer`, and remote routing (`P02` + `IF87` + `IF89`).
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
pub async fn boot_node_kv(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  node_id: u32,
  core_idx: usize,
  obj: Option<NodeObjStore>,
  stop: &Shutdown,
) -> Result<(Option<NodeKvBackend>, Vec<ListenerHandle>)> {
  let opts = NodeKvBootOpts {
    node_id,
    core_idx,
    obj,
    mesh: None,
  };
  boot_node_kv_with_mesh(cfg, roles, opts, stop).await
}

/// Boots per-core `ShardMgr`, real witness leases, `KvRpcServer`, and remote routing (`P02` + `IF87` + `IF89`).
#[cfg(not(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
)))]
pub async fn boot_node_kv(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  node_id: u32,
  core_idx: usize,
  stop: &Shutdown,
) -> Result<(Option<NodeKvBackend>, Vec<ListenerHandle>)> {
  let opts = NodeKvBootOpts {
    node_id,
    core_idx,
    mesh: None,
  };
  boot_node_kv_with_mesh(cfg, roles, opts, stop).await
}

/// Boots per-core KV storage or remote client wired to a shared [`KvNodeMesh`] (`IF87` + `IF89` + `IF145` + `IF157`).
pub async fn boot_node_kv_with_mesh(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  opts: NodeKvBootOpts,
  stop: &Shutdown,
) -> Result<(Option<NodeKvBackend>, Vec<ListenerHandle>)> {
  let NodeKvBootOpts {
    node_id,
    core_idx,
    #[cfg(any(
      feature = "role-obj",
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-compact",
      feature = "mail_send"
    ))]
    obj,
    mesh: mesh_opt,
  } = opts;
  let mut handles = Vec::new();
  let spi_node = cluster_spi_node_id(node_id)?;

  if roles.kv {
    #[cfg(not(feature = "role-kv"))]
    {
      #[cfg(any(
        feature = "role-obj",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-compact",
        feature = "mail_send"
      ))]
      let _ = obj;
      let _ = (cfg, core_idx, mesh_opt, stop, spi_node, &mut handles);
      return Err(Error::Invalid(String::from(
        "role-kv requested without role-kv compiled",
      )));
    }
    #[cfg(feature = "role-kv")]
    {
      let boot_start = Instant::now();
      if core_idx <= 1 {
        log::info!("kv boot start: node_id={node_id} core_idx={core_idx}");
      }
      #[cfg(feature = "role-consensus")]
      let has_local_witness = uses_local_witness(cfg, roles);
      #[cfg(not(feature = "role-consensus"))]
      let has_local_witness = false;

      if !has_local_witness && cfg.node.consensus_peer_li.is_empty() {
        return Err(Error::Invalid(String::from(
          "role-kv requires consensus_peer_li or co-located role-consensus witness",
        )));
      }

      let mesh = match mesh_opt {
        Some(mesh) => mesh,
        None => {
          if hio::try_current_driver().is_some() {
            return Err(Error::Invalid(String::from(
              "role-kv inside worker event loop requires startup-planned KvNodeMesh",
            )));
          }
          KvNodeMesh::new(1, 1)
        }
      };
      let CacheBudgetPlan {
        dram_cap,
        zone_bytes,
      } = mesh.cache_budget()?;
      if core_idx == 0 {
        handles.push(mesh.topo.spawn_actor(stop)?);
        handles.push(mesh.spawn_mesh_actor(stop)?);
      }
      if stop.hit() {
        return Ok((None, handles));
      }

      let obj_store = obj.ok_or_else(|| {
        Error::Invalid(String::from(
          "role-kv requires a configured local or remote ObjStore",
        ))
      })?;
      let base_dir = cfg.engine.data_dir.as_ref().ok_or_else(|| {
        Error::Invalid(String::from("role-kv requires data_dir for region cache"))
      })?;
      let mut region_cfg = RegionCfg::new(
        base_dir.join(format!("cache-core-{core_idx}")),
        4,
        zone_bytes,
      );
      region_cfg.direct = true;
      region_cfg.fixed_buf_slots = 64;
      let region = open_region_cache(hio::current_driver(), region_cfg)
        .await
        .map_err(|err| Error::Server(format!("region cache open failed: {err}")))?;
      let expected_blocks =
        usize::try_from((zone_bytes / TYPICAL_SST_BLOCK_BYTE).max(MIN_EXPECTED_BLOCKS))
          .unwrap_or(usize::MAX);
      let cache = HybridCache::with_cfg(
        HybridCfg::new(dram_cap)
          .with_write_throttle(DEFAULT_CACHE_WRITE_BPS, DEFAULT_CACHE_WRITE_BURST_BYTE),
        region,
        obj_store.clone(),
        HybridAdmit::from(TinyLfuAdmission::new(expected_blocks)),
      );
      let close_cache = cache.clone();
      let close_stop = stop.clone();
      handles.push(
        try_spawn_local_in(BACKGROUND_GROUP, async move {
          close_stop.wait().await;
          if let Err(err) = close_cache.close().await {
            log::warn!("hybrid cache shutdown close failed: {err}");
          }
          Ok(())
        })
        .map_err(|err| Error::Server(format!("failed to spawn cache shutdown drain: {err}")))?,
      );
      let mgr = Rc::new(
        ShardMgr::new(
          spi_node,
          DEFAULT_LEASE_TTL_MS,
          obj_store,
          cache,
          HotCfg::default(),
        )
        .map_err(|err| Error::Server(format!("ShardMgr init failed: {err}")))?,
      );

      let lease_auth = {
        #[cfg(feature = "role-consensus")]
        if has_local_witness {
          let rpc_peers: Vec<SocketAddr> = cfg
            .node
            .consensus_peer_li
            .iter()
            .filter(|&&(id, _)| id != node_id)
            .map(|&(_, a)| a)
            .collect();
          let rpc_fallback =
            (!rpc_peers.is_empty()).then(|| RpcWitnessLeaseAuthority::new(core_idx, rpc_peers));
          NodeLeaseAuthority::local(mesh.witness.clone(), rpc_fallback)
        } else {
          NodeLeaseAuthority::Rpc(RpcWitnessLeaseAuthority::new(
            core_idx,
            cfg.node.consensus_peer_li.iter().map(|&(_, a)| a).collect(),
          ))
        }
        #[cfg(not(feature = "role-consensus"))]
        NodeLeaseAuthority::Rpc(RpcWitnessLeaseAuthority::new(
          core_idx,
          cfg.node.consensus_peer_li.iter().map(|&(_, a)| a).collect(),
        ))
      };
      let mut lease_client = RemoteLeaseClient::new(Rc::clone(&mgr), lease_auth);

      let Some(plan) =
        (match build_core_boot_plan(cfg, roles, core_idx, spi_node, &mesh, stop).await {
          Ok(plan) => plan,
          Err(_) if stop.hit() || mesh.topo.is_stopped() => return Ok((None, handles)),
          Err(err) => return Err(err),
        })
      else {
        return Ok((None, handles));
      };
      let startup_shards = plan.startup_shard_li.len();
      if stop.hit() {
        return Ok((None, handles));
      }

      let my_shard_li: Vec<u64> = plan
        .startup_shard_li
        .iter()
        .copied()
        .filter(|&sid| shard_owner_core(sid, mesh.total_cores) == core_idx)
        .collect();
      let mut grant_li: BTreeMap<u64, LeaseGrant> = BTreeMap::new();
      let topo = &mesh.topo;
      for sid in my_shard_li {
        let grant = match acquire_lease_bounded(
          &mut lease_client,
          AcquireLeaseOpts {
            shard: ShardId::new(sid),
            self_node: spi_node,
            budget: Duration::from_millis(DEFAULT_LEASE_TTL_MS + 5_000),
            retry_quorum: true,
          },
          stop,
          |s| async move { Ok(Some(topo.shard_owner(s).await?.unwrap_or((spi_node, None)))) },
        )
        .await
        {
          Ok(g) => g,
          Err(AcquireErr::HeldByPeer { owner, .. }) => {
            log::info!(
              "kv boot skipping startup shard {sid} on node {}: already held by peer node {owner}",
              spi_node.0
            );
            continue;
          }
          Err(_) if stop.hit() => return Ok((None, handles)),
          Err(err) => return Err(Error::Server(err.to_string())),
        };
        mesh.register_shard_owner(sid, core_idx).await;
        grant_li.insert(sid, grant);
      }
      if core_idx > 0 {
        let my_wire = grant_li
          .iter()
          .map(|(&sid, g)| WireShardGrant {
            shard_id: sid,
            owner: g.owner.0,
            epoch: g.epoch.0,
          })
          .collect();
        let _ = mesh.startup_grant_tx.send(my_wire).await;
      }

      let dispatch = mesh.dispatch_for_core(core_idx, spi_node, Rc::clone(&mgr))?;

      if mesh.total_cores > 1 {
        handles.push(spawn_core_kv_mailbox_loop(
          Rc::clone(&dispatch.local_store),
          mesh.kv_rx_li[core_idx].clone(),
          mesh.kv_lock_rx_li[core_idx].clone(),
          mesh.kv_rel_rx_li[core_idx].clone(),
          stop,
        )?);
      }

      let kv_store_cell = Rc::new(OnceCell::new());
      let kv_store_ready = Rc::new(Notify::new());
      handles.push(spawn_lease_renew_loop(
        LeaseRenewArgs {
          core_idx,
          spi_node,
          mesh: mesh.clone(),
          mgr: Rc::clone(&mgr),
          grant_li: grant_li.clone(),
          lease_client,
          renew_seed_li: plan.topo_seed_li.clone(),
          kv_store_cell: Rc::clone(&kv_store_cell),
          kv_store_ready: Rc::clone(&kv_store_ready),
        },
        stop,
      )?);

      mesh.mark_core_ready().await;

      if core_idx == 0 {
        if mesh.total_cores > 1 {
          mesh.wait_all_cores_ready(stop).await;
        }
        if stop.hit() {
          return Ok((None, handles));
        }
        let mut all_grant_li: Vec<WireShardGrant> = grant_li
          .iter()
          .map(|(&sid, g)| WireShardGrant {
            shard_id: sid,
            owner: g.owner.0,
            epoch: g.epoch.0,
          })
          .collect();
        for _ in 1..mesh.total_cores {
          if let Either::Right(Ok(sib_li)) = select(stop.wait(), mesh.startup_grant_rx.recv()).await
          {
            all_grant_li.extend(sib_li);
          }
        }
        handles.push(spawn_shard_ctrl_router(&mesh, stop)?);
        if let Some(peer_base) = cfg.node.peer_listen {
          handles.push(spawn_kv_rpc_server(
            core_idx,
            peer_base,
            dispatch.clone(),
            &mesh,
            stop,
          )?);
        }
        if let Err(err) =
          announce_core0_ready(cfg, (core_idx, spi_node), &plan, &mesh, &all_grant_li, stop).await
        {
          revoke_startup_grants(&mesh, &all_grant_li, spi_node).await;
          stop.trigger();
          for tx in &mesh.announced_tx_li {
            let _ = tx.try_send(false);
          }
          for h in handles {
            let _ = h.await;
          }
          return Err(err);
        }
        for tx in &mesh.announced_tx_li {
          let _ = tx.try_send(true);
        }
      } else if let Some(rx) = mesh.announced_rx_li.get(core_idx - 1) {
        let ann = select(stop.wait(), rx.recv()).await;
        if core_idx == 1 {
          log::info!(
            "kv boot announced_rx: node_id={node_id} core_idx=1 elapsed_ms={} ok={}",
            boot_start.elapsed().as_millis(),
            matches!(ann, Either::Right(Ok(true)))
          );
        }
        match ann {
          Either::Right(Ok(true)) => {}
          _ => return Ok((None, handles)),
        }
      }

      if stop.hit() {
        return Ok((None, handles));
      }

      let (_, sc, snap) = match mesh.topo.build_snapshot().await {
        Ok(res) => res,
        Err(_) if stop.hit() || mesh.topo.is_stopped() => return Ok((None, handles)),
        Err(err) => return Err(err),
      };
      let mut router = ClusterRouter::new(spi_node, sc, TopoView::default())
        .map_err(|err| Error::Server(format!("ClusterRouter init failed: {err}")))?;
      let _ = router
        .install_snapshot(&snap)
        .map_err(|err| Error::Server(format!("ClusterRouter install_snapshot failed: {err}")))?;
      let client = Rc::new(
        KvRpcClient::new(
          router,
          NodeLocalKv::Sharded(dispatch),
          Duration::from_secs(5),
          8,
        )
        .with_topo_refresh_queue()
        .with_warn_hook(|args| log::warn!("{args}")),
      );
      let cli_target = target_for_kv_client(&snap, &plan.topo_seed_li, cfg.node.peer_listen);
      let cli_ep = bind_client_ep_for(core_idx, cli_target)?;
      let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
      sync_peer_pool(&client, &cli_ep, spi_node, &tracked, &snap).await;
      handles.extend(spawn_topo_sync_loops(
        TopoSyncArgs {
          client: Rc::clone(&client),
          ep: cli_ep,
          self_node: spi_node,
          seed_addrs: if core_idx == 0 {
            plan.topo_seed_li
          } else {
            Vec::new()
          },
          tracked,
          local_topo: Some(mesh.topo.clone()),
        },
        stop,
      )?);
      if core_idx <= 1 {
        log::info!(
          "kv boot done: node_id={node_id} core_idx={core_idx} elapsed_ms={} shard_count={sc} startup_shards={startup_shards} topo_ver={} routable_members={}",
          boot_start.elapsed().as_millis(),
          client.topo_ver(),
          client.routable_members().len(),
        );
      }
      let store = RemoteKvStore::new(client)?.with_shard_ctrl_tx(mesh.shard_ctrl_tx());
      let _ = kv_store_cell.set(store.clone());
      kv_store_ready.notify_one();
      return Ok((Some(NodeKvBackend::remote(store)), handles));
    }
  }

  #[cfg(any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ))]
  let _ = obj;
  let _ = mesh_opt;
  if !cfg.node.kv_peer_li.is_empty() {
    let (client, ep, tracked) =
      build_remote_kv_client(node_id, &cfg.node.kv_peer_li, core_idx).await?;
    handles.extend(spawn_topo_sync_loops(
      TopoSyncArgs {
        client: Rc::clone(&client),
        ep,
        self_node: spi_node,
        seed_addrs: cfg.node.kv_peer_li.clone(),
        tracked,
        local_topo: None,
      },
      stop,
    )?);
    return Ok((
      Some(NodeKvBackend::remote(RemoteKvStore::new(client)?)),
      handles,
    ));
  }
  if requires_kv_backend(cfg, roles) {
    return Err(Error::Invalid(String::from(
      "role requires local role-kv or remote kv_peer_li endpoints",
    )));
  }
  Ok((None, handles))
}
