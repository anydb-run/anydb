//! Per-core local object-store and EC pool startup stages split into off-stack cold frames.

use core::{future::Future, mem, slice::from_ref};
use std::{collections::BTreeMap, net::SocketAddr, path::PathBuf, time::Instant};

use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, PreparedRawVolumes};
use anydb_obj_heal::SharedIoBudget;
use anydb_obj_server::PoolSlotHandle;
use anydb_spi_type::{NetClass as SpiNetClass, offset_peer_addr};
use hio_exec::cold_pin;
use hio_rpc::{PathMeta, PlaneMask};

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
use super::hot_refresh;
use super::{
  EcInitHook, connect_local_service_addr, ec_pool, heal,
  raw_dev::{RawDriveSpec, is_raw_layout, local_obj_io_budget_cost, resolve_raw_drive_specs},
  rebalance, rpc, vol_owner,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::{RawDevCache, ResolvedRoles},
  server::{
    bootstrap::ListenerHandle,
    local_stack::open_disk_obj,
    node::{resolve_listen_net_classes, spi_to_rpc_net_class},
    obj_adapter::{LocalDiskObj, LocalObjTarget, NodeObjStore},
    stat::spawn_obj_pool_stats_reporter,
  },
};

fn multi_dir_roots(cfg: &DaemonCfg) -> Vec<PathBuf> {
  let mut seen_dir: BTreeMap<PathBuf, usize> = BTreeMap::new();
  cfg
    .node
    .nvme_li
    .iter()
    .map(|nvme| {
      let entry = seen_dir.entry(nvme.path.clone()).or_insert(0);
      let dup = *entry;
      *entry += 1;
      let name = if dup == 0 {
        String::from("obj-core-0")
      } else {
        format!("obj-core-0-d{dup}")
      };
      nvme.path.join(name)
    })
    .collect()
}

async fn open_dir_drive(root: PathBuf) -> Result<LocalDiskObj> {
  open_disk_obj(root)
    .await
    .map_err(|err| Error::Server(format!("DiskObjStore open failed: {err}")))
}

/// Returns the configured storage roots whose existing directories may back an expanded pool.
fn obj_pool_allowed_root_li(cfg: &DaemonCfg) -> Vec<PathBuf> {
  let mut root_li: Vec<PathBuf> = Vec::new();
  for nvme in &cfg.node.nvme_li {
    if !root_li.contains(&nvme.path) {
      root_li.push(nvme.path.clone());
    }
  }
  if let Some(data_dir) = &cfg.engine.shared.data_dir
    && !root_li.contains(data_dir)
  {
    root_li.push(data_dir.clone());
  }
  root_li
}

#[inline(never)]
fn open_core0_drive_li<'a>(
  cfg: &'a DaemonCfg,
  raw_specs: Option<Vec<RawDriveSpec>>,
  stop: &'a Shutdown,
) -> impl Future<Output = Result<Vec<LocalDiskObj>>> + 'a {
  cold_pin(move || async move {
    let ec_cfg = cfg
      .node
      .nvme_li
      .first()
      .filter(|d| d.ec_m > 0)
      .map(|d| (d.ec_k, d.ec_m));
    let single_host = cfg.node.obj_peer_li.is_empty();
    if let Some(specs) = raw_specs {
      if stop.hit() {
        return Err(Error::Stopped);
      }
      let targets = specs
        .into_iter()
        .map(|spec| (DiskCfg::new(spec.meta_dir), spec.dev_path));
      let prepared = if let Some(init) = &cfg.node.raw_init {
        if targets.len() != init.device_li.len() {
          return Err(Error::Invalid(String::from(
            "raw initialization target count changed before preparation",
          )));
        }
        let approved = targets
          .zip(&init.device_li)
          .map(|((disk, path), &(_, dev, byte))| (disk, path, dev, byte));
        PreparedRawVolumes::prepare_new(init.cluster_uuid, approved).await
      } else {
        PreparedRawVolumes::prepare(targets).await
      }
      .map_err(|err| Error::Server(format!("raw drive group preparation failed: {err}")))?;
      vol_owner::precheck_raw_before_open(&prepared, ec_cfg, single_host).await?;
      let drives = prepared
        .open_if_running(|| stop.hit())
        .await
        .map_err(|err| Error::Server(format!("raw drive group mount failed: {err}")))?;
      return Ok(drives.into_iter().map(LocalDiskObj::new).collect());
    }
    if cfg.node.nvme_li.len() > 1 {
      let roots = multi_dir_roots(cfg);
      let inspected = vol_owner::inspect_dir_roots(&roots).await?;
      let exists: Vec<bool> = inspected.iter().map(|item| item.is_some()).collect();
      match ec_cfg {
        None => vol_owner::precheck_non_ec(&inspected)?,
        Some(ec) => {
          let any_existing = exists.iter().any(|&e| e);
          let any_fresh = exists.iter().any(|&e| !e);
          if any_existing && any_fresh {
            return Err(Error::Invalid(String::from(
              "cannot mix existing and unformatted EC storage directories",
            )));
          }
          if any_existing {
            vol_owner::precheck_ec(&inspected, ec, single_host)?;
          }
        }
      }
      let existing_cnt = exists.iter().filter(|&&e| e).count();
      if existing_cnt > 0 && existing_cnt < roots.len() {
        let mut slots: Vec<Option<LocalDiskObj>> = roots.iter().map(|_| None).collect();
        let mut opened_li = Vec::with_capacity(existing_cnt);
        for (idx, root) in roots.iter().enumerate() {
          if exists[idx] {
            let drive = open_dir_drive(root.clone()).await?;
            opened_li.push(drive.clone());
            slots[idx] = Some(drive);
          }
        }
        vol_owner::ensure_no_persisted_ec_pool(&opened_li).await?;
        for (idx, root) in roots.into_iter().enumerate() {
          if !exists[idx] {
            slots[idx] = Some(open_dir_drive(root).await?);
          }
        }
        return slots
          .into_iter()
          .collect::<Option<Vec<_>>>()
          .ok_or_else(|| Error::Server(String::from("missing initialized drive")));
      }
      let mut drive_li = Vec::with_capacity(roots.len());
      for root in roots {
        drive_li.push(open_dir_drive(root).await?);
      }
      return Ok(drive_li);
    }
    let base_dir = cfg
      .node
      .nvme_li
      .first()
      .map(|nvme| nvme.path.clone())
      .or_else(|| cfg.engine.shared.data_dir.clone())
      .ok_or_else(|| Error::Invalid(String::from("role-obj requires data_dir or nvme_li")))?;
    let root = base_dir.join("obj-core-0");
    let inspected = vol_owner::inspect_dir_roots(from_ref(&root)).await?;
    match ec_cfg {
      None => vol_owner::precheck_non_ec(&inspected)?,
      Some(ec) => {
        if inspected.first().is_some_and(|item| item.is_some()) {
          vol_owner::precheck_ec(&inspected, ec, single_host)?;
        }
      }
    }
    Ok(vec![open_dir_drive(root).await?])
  })
}

struct Core0EcBootArgs<'a> {
  cfg: &'a DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  ec: (u8, u8),
  drive_li: &'a [LocalDiskObj],
  peer_listen_li: &'a [SocketAddr],
  io_budget: SharedIoBudget,
  stop: &'a Shutdown,
  hook: Option<EcInitHook>,
}

#[inline(never)]
fn boot_core0_ec_pool<'a>(
  args: Core0EcBootArgs<'a>,
  handles: &'a mut Vec<ListenerHandle>,
) -> impl Future<Output = Result<NodeObjStore>> + 'a {
  cold_pin(move || async move {
    let Core0EcBootArgs {
      cfg,
      roles,
      core_idx,
      ec: (ec_k, ec_m),
      drive_li,
      peer_listen_li,
      io_budget,
      stop,
      hook,
    } = args;
    // Start internal drive RPC server BEFORE connecting peers to eliminate cold-start mutual waiting (IF184).
    let pool_handle = PoolSlotHandle::new();
    let srv_stop = stop.child();
    if !peer_listen_li.is_empty() {
      handles.push(rpc::spawn_obj_rpc_server_li(
        rpc::ObjRpcBindSpec {
          drive_li,
          group: Some(ec_pool::fresh_group(cfg, ec_k, ec_m)),
          pool_handle: pool_handle.clone(),
          peer_base_li: peer_listen_li,
          sec: rpc::peer_security(cfg),
          core_idx,
        },
        &srv_stop,
      )?);
    }
    let teardown =
      |handles: Vec<ListenerHandle>| cold_pin(|| rpc::teardown_listeners(&srv_stop, handles));
    let opened = cold_pin(|| {
      ec_pool::open_persisted_ec_pool(
        cfg,
        ec_pool::EcPoolOpenSpec::new(core_idx, drive_li, ec_k, ec_m),
        stop,
        hook.as_ref(),
      )
    })
    .await;
    let (pool, meta_store, layout, intent, peer_conns, peer_sets, remote_cfg) = match opened {
      Ok(opened) if !stop.hit() => (
        opened.pool,
        opened.meta_store,
        opened.layout,
        opened.intent,
        opened.peer_conns,
        opened.peer_sets,
        opened.remote_cfg,
      ),
      Ok(_) => {
        teardown(mem::take(handles)).await;
        return Err(Error::Stopped);
      }
      Err(err) => {
        teardown(mem::take(handles)).await;
        return Err(err);
      }
    };
    if let Err(err) = cold_pin(|| {
      vol_owner::ensure_vol_owner_li(vol_owner::EnsureVolOwnerCtx {
        cfg,
        core_idx,
        drive_li,
        ec: (ec_k, ec_m),
        meta_store: &meta_store,
        layout: Some(&layout),
        intent: intent.as_ref(),
        stop,
        hook: hook.as_ref(),
      })
    })
    .await
    {
      teardown(mem::take(handles)).await;
      return Err(err);
    }
    if stop.hit() {
      teardown(mem::take(handles)).await;
      return Err(Error::Stopped);
    }
    let heal_cfg = heal::ObjHealLoopCfg::production().with_io_budget(io_budget.clone());
    handles.push(heal::spawn_ec_heal_loop_with_cfg(
      pool.clone(),
      stop,
      heal_cfg,
    )?);
    // Bind the shared budget only after pool open, owner stamping, and healer startup succeed.
    pool_handle.set_pool(LocalObjTarget::Pool(pool.clone(), Some(io_budget.clone())));
    match ec_pool::spawn_ec_gc_loop(cfg, meta_store.clone(), pool.clone(), stop) {
      Ok(gc_handle) => handles.push(gc_handle),
      Err(err) => {
        teardown(mem::take(handles)).await;
        return Err(err);
      }
    }
    match rebalance::spawn_ec_rebalance_loop(cfg, meta_store, pool.clone(), io_budget.clone(), stop)
    {
      Ok(rebal_handle) => handles.push(rebal_handle),
      Err(err) => {
        teardown(mem::take(handles)).await;
        return Err(err);
      }
    }
    let stats_node_id = cfg.engine.shared.node_id.unwrap_or(0);
    match spawn_obj_pool_stats_reporter(
      stats_node_id,
      pool.clone(),
      obj_pool_allowed_root_li(cfg),
      Some(remote_cfg),
      stop,
    ) {
      Ok(stats_handle) => handles.push(stats_handle),
      Err(err) => {
        teardown(mem::take(handles)).await;
        return Err(err);
      }
    }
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
    if !peer_conns.is_empty() {
      let tracked = ec_pool::group_tracked_peer_conns(peer_conns, &peer_sets);
      if let Err(err) =
        hot_refresh::maybe_spawn_obj_hot_refresh(cfg, roles, core_idx, tracked, stop, handles)
      {
        teardown(mem::take(handles)).await;
        return Err(err);
      }
    }
    #[cfg(not(any(
      feature = "role-consensus",
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-compact",
      feature = "role-cron",
      feature = "role-worker",
      feature = "dns",
      feature = "mail_send"
    )))]
    let _ = (roles, peer_conns, peer_sets);
    Ok(NodeObjStore::Pool(pool, Some(io_budget)))
  })
}

#[inline(never)]
fn boot_core0_obj<'a>(
  cfg: &'a DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  stop: &'a Shutdown,
  cache: &'a RawDevCache,
  hook: Option<EcInitHook>,
) -> impl Future<Output = Result<(Option<NodeObjStore>, Vec<ListenerHandle>)>> + 'a {
  cold_pin(move || async move {
    let mut handles = Vec::new();
    let peer_listen_li = cfg
      .dir_services
      .effective_peer_listen_li(cfg.node.peer_listen);
    let ec_cfg = cfg
      .node
      .nvme_li
      .first()
      .filter(|d| d.ec_m > 0)
      .map(|d| (d.ec_k, d.ec_m));
    if ec_cfg.is_some() && !cfg.node.obj_peer_li.is_empty() && peer_listen_li.is_empty() {
      return Err(Error::Invalid(String::from(
        "multi-host EC pool mode requires peer_listen on core 0",
      )));
    }
    let raw_specs = cold_pin(|| resolve_raw_drive_specs(cfg, cache)).await?;
    let drive_li = open_core0_drive_li(cfg, raw_specs, stop).await?;
    let primary = drive_li
      .first()
      .cloned()
      .ok_or_else(|| Error::Invalid(String::from("role-obj requires at least one drive")))?;
    // Foreground local object I/O charges this per-core budget; the EC healer throttles on it.
    let io_budget = SharedIoBudget::new(local_obj_io_budget_cost(cfg, cache));
    if let Some(ec) = ec_cfg {
      let store = boot_core0_ec_pool(
        Core0EcBootArgs {
          cfg,
          roles,
          core_idx,
          ec,
          drive_li: &drive_li,
          peer_listen_li: &peer_listen_li,
          io_budget,
          stop,
          hook,
        },
        &mut handles,
      )
      .await?;
      return Ok((Some(store), handles));
    }
    cold_pin(|| vol_owner::ensure_no_persisted_ec_pool(&drive_li)).await?;
    if !peer_listen_li.is_empty() {
      let pool_handle = PoolSlotHandle::new();
      pool_handle.set_pool(LocalObjTarget::Local(
        primary.clone(),
        Some(io_budget.clone()),
      ));
      handles.push(rpc::spawn_obj_rpc_server_li(
        rpc::ObjRpcBindSpec {
          drive_li: &drive_li,
          group: None,
          pool_handle,
          peer_base_li: &peer_listen_li,
          sec: rpc::peer_security(cfg),
          core_idx,
        },
        stop,
      )?);
    }
    Ok((Some(NodeObjStore::Local(primary, Some(io_budget))), handles))
  })
}

#[inline(never)]
fn boot_sibling_obj<'a>(
  cfg: &'a DaemonCfg,
  core_idx: usize,
  stop: &'a Shutdown,
  cache: &'a RawDevCache,
) -> impl Future<Output = Result<(Option<NodeObjStore>, Vec<ListenerHandle>)>> + 'a {
  cold_pin(move || async move {
    let peer_listen_li = cfg
      .dir_services
      .effective_peer_listen_li(cfg.node.peer_listen);
    let ec_cfg = cfg
      .node
      .nvme_li
      .first()
      .filter(|d| d.ec_m > 0)
      .map(|d| (d.ec_k, d.ec_m));
    if peer_listen_li.is_empty() {
      let mode = if ec_cfg.is_some() || is_raw_layout(cfg, cache).is_some() {
        "EC/raw block"
      } else {
        "directory"
      };
      return Err(Error::Invalid(format!(
        "multi-core {mode} mode requires peer_listen on core 0"
      )));
    }
    if peer_listen_li.iter().any(|addr| addr.port() == 0) {
      return Err(Error::Invalid(String::from(
        "multi-core role-obj mode requires a non-zero peer_listen port on core 0",
      )));
    }
    // Share core 0's authoritative ObjRpcServer namespace across all sibling cores.
    let sec = rpc::peer_security(cfg);
    let svc_addrs: Vec<SocketAddr> = peer_listen_li
      .iter()
      .map(|&base| offset_peer_addr(base, 1))
      .collect();
    let classes = resolve_listen_net_classes(&svc_addrs, sec.endpoints, 1);
    let mut peer_paths: Vec<PathMeta> = Vec::with_capacity(peer_listen_li.len());
    for (base, nc) in peer_listen_li.iter().copied().zip(classes) {
      let target = connect_local_service_addr(base, 1);
      if peer_paths.iter().any(|p| p.addr == target) {
        continue;
      }
      let matched_ep = sec.endpoints.and_then(|eps| {
        eps.as_slice().iter().find(|ep| {
          ep.addr == target
            || ep.addr == base
            || offset_peer_addr(ep.addr, 1) == target
            || offset_peer_addr(ep.addr, 1) == offset_peer_addr(base, 1)
        })
      });
      let (nic_group, weight) = matched_ep.map_or_else(
        || (u8::from(nc == SpiNetClass::Public), 100),
        |ep| (ep.nic_group, ep.weight),
      );
      peer_paths.push(
        PathMeta::new(target)
          .with_net_class(spi_to_rpc_net_class(nc))
          .with_planes(PlaneMask::BULK)
          .with_nic_group(nic_group)
          .with_weight(weight),
      );
    }
    let store = cold_pin(|| {
      rpc::connect_local_ec_pool_client_li(
        &peer_paths,
        core_idx,
        sec.peer_mtls,
        stop,
        ec_cfg.is_some(),
        rpc::wait::mount_deadline(Instant::now(), cfg.node.raw_init.is_some()),
      )
    })
    .await?;
    Ok((Some(store), Vec::new()))
  })
}

/// Boots the local `role-obj` node backend (core 0 storage/EC or sibling proxy).
#[inline(never)]
pub(super) fn boot_local_obj_role<'a>(
  cfg: &'a DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  stop: &'a Shutdown,
  raw_cache: Option<&'a RawDevCache>,
  hook: Option<EcInitHook>,
) -> impl Future<Output = Result<(Option<NodeObjStore>, Vec<ListenerHandle>)>> + 'a {
  cold_pin(move || async move {
    vol_owner::validate_nvme_ec_profile(cfg)?;
    let fallback_cache;
    let cache = match raw_cache {
      Some(cache) => cache,
      None => {
        fallback_cache = RawDevCache::default();
        &fallback_cache
      }
    };
    if core_idx == 0 {
      boot_core0_obj(cfg, roles, core_idx, stop, cache, hook).await
    } else {
      boot_sibling_obj(cfg, core_idx, stop, cache).await
    }
  })
}
