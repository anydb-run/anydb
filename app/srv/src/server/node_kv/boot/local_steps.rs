//! Off-stack cold boot phases for per-core local KV shard initialization.

use core::{cell::OnceCell, future::Future, mem, time::Duration};
use std::{cell::RefCell, collections::BTreeMap, net::SocketAddr, rc::Rc};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::TopoView;
use anydb_kv_format::DEFAULT_BLOCK_SIZE;
use anydb_kv_lsm::DEFAULT_MEMTABLE_MAX_BYTE;
use anydb_kv_rpc::{KvCoverageMember, KvRpcClient};
use anydb_kv_shard::{HotCfg, RemoteLeaseClient};
use anydb_kv_txn::CommitUsageMeter;
#[cfg(all(
  feature = "role-compact",
  any(feature = "role-sql", feature = "role-s3")
))]
use anydb_spi_type::EngineId;
#[cfg(not(feature = "quic-mtls"))]
use anydb_spi_type::NetClass;
use anydb_spi_type::{
  Epoch, MAX_NODE_ENDPOINTS, NodeEndpoint, NodeEndpointSet, NodeId, PlaneMask, ShardId,
};
#[cfg(all(
  feature = "role-compact",
  any(feature = "role-sql", feature = "role-s3")
))]
use anydb_usage::KvUsageStore;
use hio::PlatDriver;
#[cfg(feature = "quic-mtls")]
use hio::current_net_core;
use hio_exec::{Either, cold_pin, select};
use hio_net::NetCore as DriverNetCore;
#[cfg(feature = "quic-mtls")]
use hio_rpc::PeerRpcConn;
use hio_sync::Notify;
use hio_trait::UdpDriver;
use ihash::{HashMap, HashMapExt};

#[cfg(not(feature = "quic-mtls"))]
use super::super::super::node_topo::{
  TopoSyncArgs, TrackedPeers, bind_client_ep_for, sync_peer_pool, target_for_kv_client,
};
#[cfg(not(feature = "quic-mtls"))]
use super::super::super::node_topo_sync::spawn_topo_sync_loops_with_wake;
#[cfg(feature = "quic-mtls")]
use super::super::super::node_topo_sync::{
  PeerTopoSyncArgs, TrackedPeers, spawn_topo_sync_loops_with_mtls_and_wake,
  sync_peer_pool_with_mtls,
};
#[cfg(feature = "quic-mtls")]
use super::super::super::peer_mtls::{DEFAULT_PEER_ALPN, PeerClientEndpoint, PeerTransportCfg};
#[cfg(not(all(
  feature = "role-compact",
  any(feature = "role-sql", feature = "role-s3")
)))]
use super::super::compact_sched::spawn_shard_compact_loop;
#[cfg(all(
  feature = "role-compact",
  any(feature = "role-sql", feature = "role-s3")
))]
use super::super::compact_sched::spawn_shard_compact_loop_with_usage;
use super::{
  super::{
    super::{
      bootstrap::ListenerHandle,
      kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore},
      local_stack::new_shard_mgr,
      node::resolve_net_class,
      node_kv_dispatch::{
        KvRpcMultipathSpec, LeaseRenewArgs, NodeCoreKvDispatch, NodeLeaseAuthority, NodeShardMgr,
        RpcWitnessLeaseAuthority, StartupLease, acquire_startup, build_roster_members,
        install_shard_coverage_roster, revoke_grants_on_shutdown, spawn_core_kv_mailbox_loop,
        spawn_kv_rpc_server_multipath, spawn_lease_renew_loop, spawn_shard_ctrl_router,
      },
      node_topo::{ROUTE_ALG_MEMENTO_V1, WireShardGrant},
      obj_adapter::NodeObjStore,
    },
    KvNodeMesh,
    safepoint::{SafepointFloorMode, SafepointRemoteSpec, spawn_safepoint_loop_with_remote},
  },
  cache::{CacheDrainHandles, DeferredHandle, spawn_cache_shutdown_drain},
  local::{LocalKvCtx, LocalKvTasks},
  plan::{announce_core0_ready, revoke_startup_grants},
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  server::stat::spawn_kv_commit_reporter,
};

/// Groups consensus peer addresses by node id into control-plane endpoint sets, preserving
/// first-seen peer order and skipping `skip_node_id`.
fn consensus_peer_endpoint_sets(
  skip_node_id: Option<u32>,
  peer_li: &[(u32, SocketAddr)],
  endpoints: Option<&NodeEndpointSet>,
) -> Result<Vec<(NodeId, NodeEndpointSet)>> {
  let mut by_peer: HashMap<u32, Vec<SocketAddr>> = HashMap::with_capacity(peer_li.len());
  let mut order = Vec::new();
  for &(peer_id, addr) in peer_li {
    if Some(peer_id) == skip_node_id {
      continue;
    }
    let addrs = by_peer.entry(peer_id).or_insert_with(|| {
      order.push(peer_id);
      Vec::new()
    });
    if !addrs.contains(&addr) {
      if addrs.len() >= MAX_NODE_ENDPOINTS {
        return Err(Error::Invalid(format!(
          "consensus peer `{peer_id}` exceeds MAX_NODE_ENDPOINTS ({MAX_NODE_ENDPOINTS})"
        )));
      }
      addrs.push(addr);
    }
  }
  let mut out = Vec::with_capacity(order.len());
  for peer_id in order {
    let Some(addrs) = by_peer.remove(&peer_id) else {
      continue;
    };
    let eps = addrs
      .into_iter()
      .enumerate()
      .map(|(idx, addr)| {
        let weight = 1000_u16.saturating_sub(idx as u16).max(1);
        let net_class = resolve_net_class(addr, endpoints, 2);
        #[cfg(not(feature = "quic-mtls"))]
        if net_class == NetClass::Public {
          return Err(Error::Invalid(format!(
            "NetClass::Public consensus peer endpoint `{addr}` requires the `quic-mtls` feature"
          )));
        }
        NodeEndpoint::new(addr, net_class, PlaneMask::CONTROL, idx as u8, weight)
          .map_err(|err| Error::Invalid(format!("invalid consensus peer endpoint `{addr}`: {err}")))
      })
      .collect::<Result<Vec<_>>>()?;
    let set = NodeEndpointSet::new(eps)
      .map_err(|err| Error::Invalid(format!("invalid consensus peer endpoint set: {err}")))?;
    out.push((NodeId(u64::from(peer_id)), set));
  }
  Ok(out)
}

pub(super) struct LaunchedLocalKv {
  pub(super) mgr: NodeShardMgr,
  pub(super) dispatch: NodeCoreKvDispatch,
  pub(super) commit_wake: Option<Rc<Notify>>,
  pub(super) compact_obj: NodeObjStore,
  pub(super) grant_li: Vec<WireShardGrant>,
  pub(super) kv_store_cell: Rc<OnceCell<RemoteKvStore>>,
  pub(super) kv_store_ready: Rc<Notify>,
}

fn build_lease_authority(
  cfg: &DaemonCfg,
  node_id: u32,
  core_idx: usize,
  has_local_witness: bool,
  mesh: &KvNodeMesh,
) -> Result<NodeLeaseAuthority> {
  let endpoints = cfg.dir_services.advertise_endpoint_li.as_ref();
  let peer_mtls = cfg.dir_services.peer_mtls.clone();
  #[cfg(feature = "role-consensus")]
  {
    let skip_node_id = has_local_witness.then_some(node_id);
    let peer_sets =
      consensus_peer_endpoint_sets(skip_node_id, &cfg.node.consensus_peer_li, endpoints)?;
    if has_local_witness && !cfg.node.consensus_learner {
      let fallback = if peer_sets.is_empty() {
        None
      } else {
        Some(
          RpcWitnessLeaseAuthority::from_peer_endpoint_sets(
            core_idx,
            peer_sets,
            Some(mesh.topo.clone()),
          )
          .with_peer_mtls(peer_mtls),
        )
      };
      Ok(NodeLeaseAuthority::local(mesh.witness.clone(), fallback))
    } else {
      Ok(NodeLeaseAuthority::Rpc(
        RpcWitnessLeaseAuthority::from_peer_endpoint_sets(
          core_idx,
          peer_sets,
          Some(mesh.topo.clone()),
        )
        .with_peer_mtls(peer_mtls),
      ))
    }
  }
  #[cfg(not(feature = "role-consensus"))]
  {
    let _ = (has_local_witness, node_id);
    let peer_sets = consensus_peer_endpoint_sets(None, &cfg.node.consensus_peer_li, endpoints)?;
    Ok(NodeLeaseAuthority::Rpc(
      RpcWitnessLeaseAuthority::from_peer_endpoint_sets(
        core_idx,
        peer_sets,
        Some(mesh.topo.clone()),
      )
      .with_peer_mtls(peer_mtls),
    ))
  }
}

#[inline(never)]
pub(super) fn launch_local_kv_shards<'a>(
  ctx: &'a LocalKvCtx<'a>,
  tasks: &'a mut LocalKvTasks,
  handles: &'a mut Vec<ListenerHandle>,
) -> impl Future<Output = Result<Option<LaunchedLocalKv>>> + 'a {
  cold_pin(move || async move {
    let LocalKvCtx {
      cfg,
      node_id,
      core_idx,
      spi_node,
      has_local_witness,
      lease_ttl_ms,
      sub_budget,
      mesh,
      obj_store,
      plan,
      stop,
      ..
    } = ctx;
    let compact_obj = obj_store.clone();
    let mgr = Rc::new(
      new_shard_mgr(
        *spi_node,
        *lease_ttl_ms,
        obj_store.clone(),
        tasks.cache.clone(),
        HotCfg::default(),
      )
      .map(|m| {
        m.with_lsm_limits(DEFAULT_MEMTABLE_MAX_BYTE, DEFAULT_BLOCK_SIZE)
          .with_wal_cache_max_bytes(sub_budget.wal_cache_byte)
      })
      .map_err(|err| Error::Server(format!("ShardMgr init failed: {err}")))?,
    );
    let lease_auth = build_lease_authority(cfg, *node_id, *core_idx, *has_local_witness, mesh)?;
    let mut lease_client = RemoteLeaseClient::new(Rc::clone(&mgr), lease_auth);
    if stop.hit() {
      return Ok(None);
    }
    let (kv_store_cell, kv_store_ready) = (Rc::new(OnceCell::new()), Rc::new(Notify::new()));
    let mut grant_li = BTreeMap::new();
    let launch = async {
      acquire_startup(
        StartupLease {
          mgr: &mgr,
          mesh,
          core_idx: *core_idx,
          spi_node: *spi_node,
          ttl: *lease_ttl_ms,
        },
        &mut lease_client,
        &mut grant_li,
        &plan.startup_shard_li,
        stop,
      )
      .await?;
      let startup_snap = match mesh.topo.snapshot().await {
        Ok((_, snap)) => snap,
        Err(err) => {
          if !stop.hit() {
            let grants = mem::take(&mut grant_li);
            revoke_grants_on_shutdown(&mgr, mesh, &lease_client, grants).await;
          }
          return Err(err);
        }
      };
      let member_li = build_roster_members(*spi_node, &startup_snap);
      let grant_entries: Vec<(u64, Epoch)> = grant_li
        .iter()
        .map(|(&shard_id, grant)| (shard_id, grant.epoch))
        .collect();
      for (shard_id, epoch) in grant_entries {
        if let Err(err) =
          install_shard_coverage_roster(&mgr, ShardId::new(shard_id), epoch, member_li.clone())
            .await
        {
          log::warn!(
            "shard {shard_id} core {} startup coverage roster install failed: {err}",
            *core_idx
          );
          if !stop.hit() {
            let grants = mem::take(&mut grant_li);
            revoke_grants_on_shutdown(&mgr, mesh, &lease_client, grants).await;
          }
          return Err(Error::Server(format!(
            "shard {shard_id} core {} startup coverage roster install failed: {err}",
            *core_idx
          )));
        }
      }
      let commit_wake = mesh.commit_wake_for_core(*core_idx);
      let dispatch = mesh.dispatch_for_core(*core_idx, *spi_node, Rc::clone(&mgr))?;
      let commit_meter = Rc::new(CommitUsageMeter::new());
      dispatch
        .local_store
        .set_commit_meter(Rc::clone(&commit_meter));
      handles.push(spawn_kv_commit_reporter(
        *node_id,
        *core_idx,
        Rc::clone(&commit_meter),
        stop,
      )?);
      if mesh.total_cores > 1 {
        tasks.mailbox_h = Some(spawn_core_kv_mailbox_loop(
          Rc::clone(&dispatch.local_store),
          mesh.kv_rx_li[*core_idx].clone(),
          mesh.kv_lock_rx_li[*core_idx].clone(),
          mesh.kv_rel_rx_li[*core_idx].clone(),
          commit_wake.clone(),
          stop,
        )?);
      }
      tasks.lease_h = Some(spawn_lease_renew_loop(
        LeaseRenewArgs {
          core_idx: *core_idx,
          spi_node: *spi_node,
          lease_ttl_ms: *lease_ttl_ms,
          mesh: (*mesh).clone(),
          mgr: Rc::clone(&mgr),
          grant_li: grant_li.clone(),
          lease_client: lease_client.clone(),
          renew_seed_li: plan.topo_seed_li.clone(),
          kv_store_cell: Rc::clone(&kv_store_cell),
          kv_store_ready: Rc::clone(&kv_store_ready),
        },
        stop,
      )?);
      Ok::<_, Error>((dispatch, commit_wake))
    }
    .await;
    let (dispatch, commit_wake) = match launch {
      Ok(started) => started,
      Err(err) => {
        revoke_grants_on_shutdown(&mgr, mesh, &lease_client, grant_li).await;
        return if stop.hit() { Ok(None) } else { Err(err) };
      }
    };
    let wire_grants: Vec<WireShardGrant> = grant_li
      .into_iter()
      .map(|(shard_id, grant)| WireShardGrant {
        shard_id,
        owner: grant.owner.0,
        epoch: grant.epoch.0,
      })
      .collect();
    Ok(Some(LaunchedLocalKv {
      mgr,
      dispatch,
      commit_wake,
      compact_obj,
      grant_li: wire_grants,
      kv_store_cell,
      kv_store_ready,
    }))
  })
}

pub(super) struct ReadyCoordState {
  pub(super) safepoint_slot: Rc<DeferredHandle>,
  #[cfg(all(
    feature = "role-compact",
    any(feature = "role-sql", feature = "role-s3")
  ))]
  pub(super) usage_store_cell: Rc<OnceCell<KvUsageStore<NodeKvBackend>>>,
}

#[inline(never)]
pub(super) fn coordinate_local_kv_ready<'a, D: UdpDriver + 'static>(
  ctx: &'a LocalKvCtx<'a>,
  net: DriverNetCore<D>,
  launched: &'a mut LaunchedLocalKv,
  tasks: &'a mut LocalKvTasks,
  handles: &'a mut Vec<ListenerHandle>,
) -> impl Future<Output = Result<Option<ReadyCoordState>>> + 'a {
  cold_pin(move || async move {
    let LocalKvCtx {
      cfg,
      node_id,
      core_idx,
      spi_node,
      mesh,
      plan,
      boot_start,
      stop,
      ..
    } = ctx;
    if *core_idx > 0 {
      let _ = mesh
        .startup_grant_tx
        .send(mem::take(&mut launched.grant_li))
        .await;
    }
    #[cfg(all(
      feature = "role-compact",
      any(feature = "role-sql", feature = "role-s3")
    ))]
    let usage_store_cell: Rc<OnceCell<KvUsageStore<NodeKvBackend>>> = Rc::new(OnceCell::new());
    #[cfg(all(
      feature = "role-compact",
      any(feature = "role-sql", feature = "role-s3")
    ))]
    let compact_h = spawn_shard_compact_loop_with_usage(
      cfg,
      launched.compact_obj.clone(),
      Rc::clone(&launched.mgr),
      Some(Rc::clone(&usage_store_cell)),
      stop,
    )?;
    #[cfg(not(all(
      feature = "role-compact",
      any(feature = "role-sql", feature = "role-s3")
    )))]
    let compact_h = spawn_shard_compact_loop(
      cfg,
      launched.compact_obj.clone(),
      Rc::clone(&launched.mgr),
      stop,
    )?;
    tasks.compact_h = Some(compact_h);
    mesh.mark_core_ready().await;
    let mut rpc_h = None;
    if *core_idx == 0 {
      if mesh.total_cores > 1 {
        mesh.wait_all_cores_ready(stop).await;
      }
      if stop.hit() {
        let (Some(ctrl_h), Some(lease_h)) = (tasks.ctrl_h.take(), tasks.lease_h.take()) else {
          return Err(Error::Server(String::from("missing cache control handles")));
        };
        let drain = CacheDrainHandles {
          cache: tasks.cache.clone(),
          stop: (*stop).clone(),
          ctrl_h,
          mailbox_h: tasks.mailbox_h.take(),
          lease_h,
          compact_h: tasks.compact_h.take(),
          safepoint_h: DeferredHandle::ready(),
          rpc_h: None,
        };
        handles.push(spawn_cache_shutdown_drain(drain)?);
        tasks.drain_spawned = true;
        stop.trigger();
        return Ok(None);
      }
      for _ in 1..mesh.total_cores {
        if let Either::Right(Ok(sib_li)) = select(stop.wait(), mesh.startup_grant_rx.recv()).await {
          launched.grant_li.extend(sib_li);
        }
      }
      handles.push(spawn_shard_ctrl_router(mesh, stop)?);
      let peer_base_li = cfg
        .dir_services
        .effective_peer_listen_li(cfg.node.peer_listen);
      if !peer_base_li.is_empty() {
        rpc_h = Some(spawn_kv_rpc_server_multipath(
          KvRpcMultipathSpec {
            core_idx: *core_idx,
            peer_base_li: &peer_base_li,
            witness_backed: !plan.topo_seed_li.is_empty(),
          }
          .with_peer_mtls(
            cfg.dir_services.peer_mtls.as_ref(),
            cfg.dir_services.advertise_endpoint_li.as_ref(),
          ),
          net,
          launched.dispatch.clone(),
          mesh,
          stop,
        )?);
      }
    }
    let (Some(ctrl_h), Some(lease_h)) = (tasks.ctrl_h.take(), tasks.lease_h.take()) else {
      return Err(Error::Server(String::from("missing cache control handles")));
    };
    let safepoint_slot = DeferredHandle::new();
    let drain = CacheDrainHandles {
      cache: tasks.cache.clone(),
      stop: (*stop).clone(),
      ctrl_h,
      mailbox_h: tasks.mailbox_h.take(),
      lease_h,
      compact_h: tasks.compact_h.take(),
      safepoint_h: Rc::clone(&safepoint_slot),
      rpc_h,
    };
    handles.push(spawn_cache_shutdown_drain(drain)?);
    tasks.drain_spawned = true;
    if *core_idx == 0 {
      if let Err(err) = announce_core0_ready(
        cfg,
        (*core_idx, *spi_node),
        plan,
        mesh,
        &launched.grant_li,
        stop,
      )
      .await
      {
        revoke_startup_grants(mesh, &launched.grant_li, *spi_node).await;
        for tx in &mesh.announced_tx_li {
          let _ = tx.try_send(false);
        }
        return Err(err);
      }
      for tx in &mesh.announced_tx_li {
        let _ = tx.try_send(true);
      }
    } else if let Some(rx) = mesh.announced_rx_li.get(*core_idx - 1) {
      let ann = select(stop.wait(), rx.recv()).await;
      if *core_idx == 1 {
        log::info!(
          "kv boot announced_rx: node_id={} core_idx=1 elapsed_ms={} ok={}",
          *node_id,
          boot_start.elapsed().as_millis(),
          matches!(ann, Either::Right(Ok(true)))
        );
      }
      if !matches!(ann, Either::Right(Ok(true))) {
        stop.trigger();
        return Ok(None);
      }
    }
    Ok(Some(ReadyCoordState {
      safepoint_slot,
      #[cfg(all(
        feature = "role-compact",
        any(feature = "role-sql", feature = "role-s3")
      ))]
      usage_store_cell,
    }))
  })
}

#[inline(never)]
pub(super) fn attach_remote_kv_and_safepoint<'a>(
  ctx: &'a LocalKvCtx<'a>,
  launched: LaunchedLocalKv,
  coord: ReadyCoordState,
  handles: &'a mut Vec<ListenerHandle>,
) -> impl Future<Output = Result<Option<NodeKvBackend>>> + 'a {
  cold_pin(move || async move {
    let LocalKvCtx {
      cfg,
      roles,
      node_id,
      core_idx,
      spi_node,
      mesh,
      plan,
      boot_start,
      stop,
      ..
    } = ctx;
    if stop.hit() {
      stop.trigger();
      return Ok(None);
    }
    let (_, sc, snap) = match mesh.topo.build_snapshot().await {
      Ok(res) => res,
      Err(_) if stop.hit() || mesh.topo.is_stopped() => {
        stop.trigger();
        return Ok(None);
      }
      Err(err) => return Err(err),
    };
    if sc != plan.shard_count {
      return Err(Error::Invalid(format!(
        "shard format conflict: topology shard_count {sc} differs from boot plan {}",
        plan.shard_count
      )));
    }
    if plan.route_alg_ver != ROUTE_ALG_MEMENTO_V1 {
      return Err(Error::Invalid(format!(
        "shard format conflict: boot plan route_alg_ver {} is unsupported",
        plan.route_alg_ver
      )));
    }
    let mut router = ClusterRouter::new(*spi_node, sc, TopoView::default())
      .map_err(|err| Error::Server(format!("ClusterRouter init failed: {err}")))?;
    let _ = router
      .install_snapshot(&snap)
      .map_err(|err| Error::Server(format!("ClusterRouter install_snapshot failed: {err}")))?;
    #[cfg(feature = "quic-mtls")]
    let store = {
      let transport = PeerTransportCfg::from_resolved(
        *core_idx,
        cfg.dir_services.peer_mtls.as_ref(),
        DEFAULT_PEER_ALPN,
      )?;
      let client = Rc::new(
        KvRpcClient::<PlatDriver, NodeLocalKv, PeerRpcConn<PlatDriver>>::new(
          router,
          NodeLocalKv::Sharded(Box::new(launched.dispatch)),
          Duration::from_secs(12),
          8,
        )
        .with_topo_refresh_queue()
        .with_warn_hook(|args| log::warn!("{args}")),
      );
      let cli_ep = Rc::new(PeerClientEndpoint::new(current_net_core(), transport));
      let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
      sync_peer_pool_with_mtls(&client, &cli_ep, *spi_node, &tracked, &snap).await;
      handles.extend(spawn_topo_sync_loops_with_mtls_and_wake(
        PeerTopoSyncArgs {
          client: Rc::clone(&client),
          ep: cli_ep,
          self_node: *spi_node,
          seed_addrs: if *core_idx == 0 {
            plan.topo_seed_li.clone()
          } else {
            Vec::new()
          },
          tracked,
          local_topo: Some(mesh.topo.clone()),
          peer_mtls: cfg.dir_services.peer_mtls.clone(),
          endpoints: cfg.dir_services.advertise_endpoint_li.clone(),
        },
        launched.commit_wake.clone(),
        stop,
      )?);
      if *core_idx <= 1 {
        log::info!(
          "kv boot done: node_id={} core_idx={} elapsed_ms={} shard_count={sc} startup_shards={} topo_ver={} routable_members={}",
          *node_id,
          *core_idx,
          boot_start.elapsed().as_millis(),
          plan.startup_shard_li.len(),
          client.topo_ver(),
          client.routable_members().len(),
        );
      }
      RemoteKvStore::new_peer(client)?
        .with_coverage_member(KvCoverageMember {
          node_id: spi_node.0,
          core_id: 0,
          keyspace_id: 0,
        })
        .with_shard_ctrl_tx(mesh.shard_ctrl_tx())
    };
    #[cfg(not(feature = "quic-mtls"))]
    let store = {
      if cfg.dir_services.peer_mtls.is_some() {
        return Err(Error::Invalid(String::from(
          "peer_mtls requires the `quic-mtls` feature",
        )));
      }
      let has_public_member = snap
        .member_li
        .iter()
        .flat_map(|m| m.endpoint_li.iter())
        .any(|ep| ep.net_class == NetClass::Public);
      if has_public_member {
        return Err(Error::Invalid(String::from(
          "NetClass::Public peer endpoints require the `quic-mtls` feature",
        )));
      }
      let client = Rc::new(
        KvRpcClient::new(
          router,
          NodeLocalKv::Sharded(Box::new(launched.dispatch)),
          Duration::from_secs(12),
          8,
        )
        .with_topo_refresh_queue()
        .with_warn_hook(|args| log::warn!("{args}")),
      );
      let cli_fallback = cfg
        .dir_services
        .effective_peer_listen_li(cfg.node.peer_listen)
        .into_iter()
        .next();
      let cli_target = target_for_kv_client(&snap, &plan.topo_seed_li, cli_fallback);
      let cli_ep = bind_client_ep_for(*core_idx, cli_target)?;
      let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
      sync_peer_pool(&client, &cli_ep, *spi_node, &tracked, &snap).await;
      handles.extend(spawn_topo_sync_loops_with_wake(
        TopoSyncArgs {
          client: Rc::clone(&client),
          ep: cli_ep,
          self_node: *spi_node,
          seed_addrs: if *core_idx == 0 {
            plan.topo_seed_li.clone()
          } else {
            Vec::new()
          },
          tracked,
          local_topo: Some(mesh.topo.clone()),
        },
        launched.commit_wake.clone(),
        stop,
      )?);
      if *core_idx <= 1 {
        log::info!(
          "kv boot done: node_id={} core_idx={} elapsed_ms={} shard_count={sc} startup_shards={} topo_ver={} routable_members={}",
          *node_id,
          *core_idx,
          boot_start.elapsed().as_millis(),
          plan.startup_shard_li.len(),
          client.topo_ver(),
          client.routable_members().len(),
        );
      }
      RemoteKvStore::new(client)?
        .with_coverage_member(KvCoverageMember {
          node_id: spi_node.0,
          core_id: 0,
          keyspace_id: 0,
        })
        .with_shard_ctrl_tx(mesh.shard_ctrl_tx())
    };
    let _ = launched.kv_store_cell.set(store.clone());
    launched.kv_store_ready.notify_one();
    let safepoint_backend = NodeKvBackend::remote(store.clone());
    let role = mesh.safepoint_role(*core_idx)?;
    let mode = SafepointFloorMode::from_sql_enabled(roles.sql);
    coord
      .safepoint_slot
      .install(spawn_safepoint_loop_with_remote(
        cfg,
        Rc::clone(&launched.mgr),
        SafepointRemoteSpec {
          backend: safepoint_backend,
          remote: store.clone(),
          role,
          mode,
        },
        stop,
      )?);
    #[cfg(all(
      feature = "role-compact",
      any(feature = "role-sql", feature = "role-s3")
    ))]
    {
      let backend = NodeKvBackend::remote(store.clone());
      let _ = coord.usage_store_cell.set(
        KvUsageStore::new(backend.clone())
          .with_engine(EngineId::PG, backend.clone())
          .with_shared_engine(EngineId::VALKEY, EngineId::PG)
          .with_engine(EngineId::S3, backend),
      );
    }
    let backend = NodeKvBackend::remote(store);
    #[cfg(any(feature = "role-sql", feature = "worker_workerd"))]
    let backend = match launched.commit_wake {
      Some(wake) => backend.with_commit_wake(wake),
      None => backend,
    };
    #[cfg(not(any(feature = "role-sql", feature = "worker_workerd")))]
    let _ = launched.commit_wake;
    Ok(Some(backend))
  })
}
