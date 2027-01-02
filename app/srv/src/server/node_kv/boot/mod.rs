//! Per-core KV storage / remote client startup orchestration (`boot_node_kv*`).

use core::{future::Future, pin::Pin};
use std::rc::Rc;
#[cfg(feature = "role-kv")]
use std::time::Instant;

use anydb_kv_rpc::KvCoverageMember;
use anydb_net::Shutdown;
#[cfg(not(feature = "quic-mtls"))]
use anydb_runtime_meta::infer_net_class;
#[cfg(not(feature = "quic-mtls"))]
use anydb_spi_type::{NetClass, NodeEndpointSet};
use hio::current_net_core;
#[cfg(feature = "role-kv")]
use hio::try_current_driver;
use hio_exec::cold_pin;
use hio_net::NetCore as DriverNetCore;
use hio_trait::UdpDriver;

#[cfg(feature = "role-kv")]
mod cache;
#[cfg(feature = "role-kv")]
mod format;
mod gateway;
#[cfg(feature = "role-kv")]
mod local;
#[cfg(feature = "role-kv")]
mod local_steps;
#[cfg(feature = "role-kv")]
mod plan;

#[cfg(feature = "role-kv")]
use cache::{HybridCacheOpenCfg, open_core_hybrid_cache};
use gateway::{
  announce_query_gateway, await_query_gateway_coverage, spawn_query_gateway_safepoint,
};
#[cfg(feature = "role-kv")]
use local::{LocalKvCtx, LocalKvTasks, boot_local_kv_inner, close_aborted_cache};
#[cfg(feature = "role-kv")]
use plan::{CoreBootPlanCtx, build_core_boot_plan};

#[cfg(feature = "role-kv")]
use super::super::node_topo::DEFAULT_VIRTUAL_SHARD_CNT;
#[cfg(not(feature = "quic-mtls"))]
use super::super::node_topo::{TopoSyncArgs, build_remote_kv_client, spawn_topo_sync_loops};
#[cfg(feature = "quic-mtls")]
use super::super::node_topo_sync::{
  PeerTopoSyncArgs, build_remote_kv_client_with_mtls, spawn_topo_sync_loops_with_mtls,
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
use super::{
  super::{
    bootstrap::ListenerHandle,
    kv_adapter::{NodeKvBackend, RemoteKvStore},
    node_witness::cluster_spi_node_id,
  },
  NodeKvBootOpts,
};
#[cfg(feature = "role-kv")]
use super::{DEFAULT_LEASE_TTL_MS, KvNodeMesh};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::ResolvedRoles,
};

#[cfg(feature = "role-kv")]
const MIN_LEASE_TTL_MS: u64 = 200;

#[cfg(feature = "role-kv")]
fn resolve_lease_ttl_ms(cfg: &DaemonCfg) -> Result<u64> {
  match cfg.dir_services.lease_ttl_ms {
    Some(0) => Err(Error::Invalid(String::from(
      "consensus.lease_ttl_ms must be greater than zero",
    ))),
    Some(ms) if ms < MIN_LEASE_TTL_MS => Err(Error::Invalid(format!(
      "consensus.lease_ttl_ms ({ms}) must be at least {MIN_LEASE_TTL_MS}ms"
    ))),
    Some(ms) => Ok(ms),
    None => Ok(DEFAULT_LEASE_TTL_MS),
  }
}

#[cfg(not(feature = "quic-mtls"))]
fn ensure_plain_kv_gateway_allowed(cfg: &DaemonCfg) -> Result<()> {
  if cfg.dir_services.peer_mtls.is_some() {
    return Err(Error::Invalid(String::from(
      "peer_mtls requires the `quic-mtls` feature",
    )));
  }
  let endpoints: Option<&NodeEndpointSet> = cfg.dir_services.advertise_endpoint_li.as_ref();
  let has_public = cfg.node.kv_peer_li.iter().any(|&addr| {
    let nc = endpoints
      .and_then(|set| set.iter().find(|ep| ep.addr == addr))
      .map_or_else(|| infer_net_class(addr.ip()), |ep| ep.net_class);
    nc == NetClass::Public
  });
  if has_public {
    return Err(Error::Invalid(String::from(
      "NetClass::Public peer endpoints require the `quic-mtls` feature",
    )));
  }
  Ok(())
}

fn requires_kv_backend(cfg: &DaemonCfg, roles: ResolvedRoles) -> bool {
  roles.sql
    || roles.s3
    || roles.compact
    || roles.worker
    || roles.cron
    || (roles.dns && cfg.has_dns_nt())
    || (roles.mail && cfg.has_mail_nt())
}

/// Boxed future returned by [`boot_node_kv`] and [`boot_node_kv_with_mesh`].
pub type BoxBootKvFut<'a> =
  Pin<Box<dyn Future<Output = Result<(Option<NodeKvBackend>, Vec<ListenerHandle>)>> + 'a>>;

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
pub fn boot_node_kv<'a>(
  cfg: &'a DaemonCfg,
  roles: ResolvedRoles,
  node_id: u32,
  core_idx: usize,
  obj: Option<NodeObjStore>,
  stop: &'a Shutdown,
) -> BoxBootKvFut<'a> {
  let opts = NodeKvBootOpts {
    node_id,
    core_idx,
    obj,
    mesh: None,
  };
  boot_node_kv_with_mesh(cfg, roles, opts, stop)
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
pub fn boot_node_kv<'a>(
  cfg: &'a DaemonCfg,
  roles: ResolvedRoles,
  node_id: u32,
  core_idx: usize,
  stop: &'a Shutdown,
) -> BoxBootKvFut<'a> {
  let opts = NodeKvBootOpts {
    node_id,
    core_idx,
    mesh: None,
  };
  boot_node_kv_with_mesh(cfg, roles, opts, stop)
}

/// Boots per-core KV storage or remote client wired to a shared [`super::KvNodeMesh`] (`IF87` + `IF89` + `IF145` + `IF157`).
pub fn boot_node_kv_with_mesh<'a>(
  cfg: &'a DaemonCfg,
  roles: ResolvedRoles,
  opts: NodeKvBootOpts,
  stop: &'a Shutdown,
) -> BoxBootKvFut<'a> {
  cold_pin(move || async move {
    boot_node_kv_with_net(cfg, roles, opts, current_net_core(), stop).await
  })
}

#[cfg(feature = "role-kv")]
#[inline(never)]
fn boot_local_role_kv<'a, D: UdpDriver + 'static>(
  cfg: &'a DaemonCfg,
  roles: ResolvedRoles,
  opts: NodeKvBootOpts,
  net: DriverNetCore<D>,
  stop: &'a Shutdown,
) -> impl Future<Output = Result<(Option<NodeKvBackend>, Vec<ListenerHandle>)>> + 'a {
  cold_pin(move || async move {
    let NodeKvBootOpts {
      node_id,
      core_idx,
      obj,
      mesh: mesh_opt,
    } = opts;
    let mut handles = Vec::new();
    let spi_node = cluster_spi_node_id(node_id)?;
    let boot_start = Instant::now();
    if core_idx <= 1 {
      log::info!("kv boot start: node_id={node_id} core_idx={core_idx}");
    }
    #[cfg(feature = "role-consensus")]
    let has_local_witness = uses_local_witness(cfg, roles);
    #[cfg(not(feature = "role-consensus"))]
    let has_local_witness = false;

    if (!has_local_witness || cfg.node.consensus_learner)
      && cfg
        .node
        .consensus_peer_li
        .iter()
        .all(|&(id, _)| has_local_witness && id == node_id)
    {
      return Err(Error::Invalid(String::from(
        "role-kv requires consensus_peer_li or voting co-located role-consensus witness",
      )));
    }

    let base_dir =
      cfg.engine.shared.data_dir.as_ref().ok_or_else(|| {
        Error::Invalid(String::from("role-kv requires data_dir for region cache"))
      })?;
    let mesh = match mesh_opt {
      Some(mesh) => mesh,
      None => {
        if try_current_driver().is_some() {
          return Err(Error::Invalid(String::from(
            "role-kv inside worker event loop requires startup-planned KvNodeMesh",
          )));
        }
        KvNodeMesh::new_for_dir(
          1,
          cfg.node.shard_count.unwrap_or(DEFAULT_VIRTUAL_SHARD_CNT),
          base_dir,
        )
      }
    };
    mesh.cache_budget()?;
    let _ = mesh.peer_mtls.get_or_init(|| {
      (
        cfg.dir_services.peer_mtls.clone(),
        cfg.dir_services.advertise_endpoint_li.clone(),
      )
    });
    let clamped_plan = mesh.resolve_cache_budget_for_dir(base_dir)?;
    let sub_budget = clamped_plan.sub_budget_for_cores(mesh.total_cores);
    if core_idx == 0 {
      handles.push(mesh.topo.spawn_actor(stop)?);
      handles.push(mesh.spawn_mesh_actor(stop)?);
    }
    if stop.hit() {
      return Ok((None, handles));
    }

    let lease_ttl_ms = resolve_lease_ttl_ms(cfg)?;
    let obj_store = obj.ok_or_else(|| {
      Error::Invalid(String::from(
        "role-kv requires a configured local or remote ObjStore",
      ))
    })?;
    let plan_ctx = CoreBootPlanCtx {
      cfg,
      roles,
      core_idx,
      spi_node,
      mesh: &mesh,
      obj_store: &obj_store,
      base_dir,
      stop,
    };
    let plan = match cold_pin(|| build_core_boot_plan(plan_ctx)).await {
      Ok(Some(plan)) => plan,
      Ok(None) => return Ok((None, handles)),
      Err(_) if stop.hit() || mesh.topo.is_stopped() => return Ok((None, handles)),
      Err(err) => {
        if core_idx == 0 {
          stop.trigger();
        }
        for h in handles {
          let _ = h.await;
        }
        return Err(err);
      }
    };
    if stop.hit() {
      return Ok((None, handles));
    }
    let (cache, cache_ctrl_h) = cold_pin(|| {
      open_core_hybrid_cache(
        HybridCacheOpenCfg {
          base_dir,
          core_idx,
          plan: clamped_plan,
          sub: sub_budget,
        },
        obj_store.clone(),
        mesh.cache_ctrl_rx_li[core_idx].clone(),
        stop,
      )
    })
    .await?;
    let mut tasks = LocalKvTasks {
      cache,
      ctrl_h: Some(cache_ctrl_h),
      mailbox_h: None,
      lease_h: None,
      compact_h: None,
      drain_spawned: false,
    };
    let ctx = LocalKvCtx {
      cfg,
      roles,
      node_id,
      core_idx,
      spi_node,
      has_local_witness,
      lease_ttl_ms,
      sub_budget,
      mesh: &mesh,
      obj_store,
      plan,
      boot_start,
      stop,
    };
    match boot_local_kv_inner(ctx, net, &mut tasks, &mut handles).await {
      Ok(Some(backend)) => Ok((Some(backend), handles)),
      Ok(None) => {
        if !tasks.drain_spawned {
          close_aborted_cache(&mut tasks, stop).await;
        }
        Ok((None, handles))
      }
      Err(err) => {
        if !tasks.drain_spawned {
          close_aborted_cache(&mut tasks, stop).await;
        } else {
          stop.trigger();
        }
        for h in handles {
          let _ = h.await;
        }
        Err(err)
      }
    }
  })
}

#[inline(never)]
fn boot_remote_role_kv<'a>(
  cfg: &'a DaemonCfg,
  roles: ResolvedRoles,
  node_id: u32,
  core_idx: usize,
  mesh_opt: Option<super::KvNodeMesh>,
  stop: &'a Shutdown,
) -> impl Future<Output = Result<(Option<NodeKvBackend>, Vec<ListenerHandle>)>> + 'a {
  cold_pin(move || async move {
    let mut handles = Vec::new();
    let spi_node = cluster_spi_node_id(node_id)?;
    if let Some(mesh) = mesh_opt.as_ref() {
      let _ = mesh.peer_mtls.get_or_init(|| {
        (
          cfg.dir_services.peer_mtls.clone(),
          cfg.dir_services.advertise_endpoint_li.clone(),
        )
      });
    }
    #[cfg(feature = "quic-mtls")]
    let remote = {
      let (client, ep, tracked) = build_remote_kv_client_with_mtls(
        node_id,
        &cfg.node.kv_peer_li,
        core_idx,
        cfg.dir_services.peer_mtls.as_ref(),
        cfg.dir_services.advertise_endpoint_li.as_ref(),
      )
      .await?;
      handles.extend(spawn_topo_sync_loops_with_mtls(
        PeerTopoSyncArgs {
          client: Rc::clone(&client),
          ep,
          self_node: spi_node,
          seed_addrs: cfg.node.kv_peer_li.clone(),
          tracked,
          local_topo: None,
          peer_mtls: cfg.dir_services.peer_mtls.clone(),
          endpoints: cfg.dir_services.advertise_endpoint_li.clone(),
        },
        stop,
      )?);
      if core_idx == 0 {
        announce_query_gateway(cfg, spi_node, core_idx, &client, stop, &mut handles).await?;
      }
      let has_routable = !client.routable_members().is_empty();
      let remote = RemoteKvStore::new_peer(client)?.with_coverage_member(KvCoverageMember {
        node_id: spi_node.0,
        core_id: 0,
        keyspace_id: 0,
      });
      if has_routable {
        await_query_gateway_coverage(&remote, stop).await?;
      }
      remote
    };
    #[cfg(not(feature = "quic-mtls"))]
    let remote = {
      ensure_plain_kv_gateway_allowed(cfg)?;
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
      if core_idx == 0 {
        announce_query_gateway(cfg, spi_node, core_idx, &client, stop, &mut handles).await?;
      }
      let has_routable = !client.routable_members().is_empty();
      let remote = RemoteKvStore::new(client)?.with_coverage_member(KvCoverageMember {
        node_id: spi_node.0,
        core_id: 0,
        keyspace_id: 0,
      });
      if has_routable {
        await_query_gateway_coverage(&remote, stop).await?;
      }
      remote
    };
    if stop.hit() {
      return Ok((None, handles));
    }
    if core_idx == 0 {
      handles.push(spawn_query_gateway_safepoint(cfg, roles, &remote, stop)?);
    }
    let backend = NodeKvBackend::remote(remote);
    #[cfg(any(feature = "role-sql", feature = "worker_workerd"))]
    let backend = match mesh_opt.and_then(|mesh| mesh.commit_wake_for_core(core_idx)) {
      Some(wake) => backend.with_commit_wake(wake),
      None => backend,
    };
    #[cfg(not(any(feature = "role-sql", feature = "worker_workerd")))]
    let _ = mesh_opt;
    Ok((Some(backend), handles))
  })
}

/// Boots per-core KV storage or remote client wired to a shared [`super::KvNodeMesh`] and UDP driver (`IF87` + `IF89` + `IF145` + `IF157`).
pub fn boot_node_kv_with_net<'a, D: UdpDriver + 'static>(
  cfg: &'a DaemonCfg,
  roles: ResolvedRoles,
  opts: NodeKvBootOpts,
  net: DriverNetCore<D>,
  stop: &'a Shutdown,
) -> BoxBootKvFut<'a> {
  cold_pin(move || async move {
    if roles.kv {
      #[cfg(not(feature = "role-kv"))]
      {
        let _ = (cfg, opts, net, stop);
        return Err(Error::Invalid(String::from(
          "role-kv requested without role-kv compiled",
        )));
      }
      #[cfg(feature = "role-kv")]
      {
        return boot_local_role_kv(cfg, roles, opts, net, stop).await;
      }
    }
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
    let _ = net;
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
    if !cfg.node.kv_peer_li.is_empty() {
      return boot_remote_role_kv(cfg, roles, node_id, core_idx, mesh_opt, stop).await;
    }
    let _ = (core_idx, mesh_opt, stop);
    if requires_kv_backend(cfg, roles) {
      return Err(Error::Invalid(String::from(
        "role requires local role-kv or remote kv_peer_li endpoints",
      )));
    }
    Ok((None, Vec::new()))
  })
}
