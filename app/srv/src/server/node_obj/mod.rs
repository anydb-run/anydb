//! Per-core local `DiskObjStore`, Option A multi-drive mounting, persisted `PoolCluster`, and `ObjRpcServer` (`P02` + `IF131` + `IF184` + `IF187`).

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use {
  super::{bootstrap::ListenerHandle, obj_adapter::NodeObjStore},
  crate::error::{Error, Result},
  anydb_net::Shutdown,
};
#[cfg(feature = "role-obj")]
use {
  super::{
    local_stack::open_disk_obj,
    node::{resolve_listen_net_classes, spi_to_rpc_net_class},
    obj_adapter::{LocalDiskObj, LocalObjTarget},
    stat::spawn_obj_pool_stats_reporter,
  },
  anydb_obj_disk::{DiskCfg, PreparedRawVolumes},
  anydb_obj_heal::SharedIoBudget,
  anydb_obj_server::PoolSlotHandle,
  anydb_spi_type::offset_peer_addr,
  core::slice::from_ref,
  hio_rpc::{PathMeta, PlaneMask},
  std::{collections::BTreeMap, path::PathBuf, rc::Rc, time::Instant},
};

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use crate::{
  config::DaemonCfg,
  role::{RawDevCache, ResolvedRoles},
};

#[cfg(feature = "role-obj")]
mod ec_pool;
#[cfg(feature = "role-obj")]
mod heal;
#[cfg(feature = "role-obj")]
mod init_intent;
mod io_cfg;
#[cfg(feature = "role-obj")]
mod raw_dev;
#[cfg(feature = "role-obj")]
mod rebalance;
#[cfg(feature = "role-obj")]
mod vol_owner;
#[cfg(feature = "role-obj")]
pub use ec_pool::{
  ClusterDriveSpec, ClusterPoolSpec, ClusterSetSpec, EcGcObs, EcGcSchedStats, EcPoolLayout,
  GcClusterCoord, LocalDriveSpec, LocalPoolSpec, LocalSetSpec, ObjGcLoopCfg, PoolControlPlane,
  PreparedClusterExpand, RemoteExpandCfg, decode_ec_pool_layout, sort_peer_addr_li,
  spawn_ec_gc_loop_with_cfg, spawn_ec_gc_loop_with_coord,
};
#[cfg(feature = "role-obj")]
pub(crate) use heal::io_budget::{enter_foreground_io, read_io_cost, write_io_cost};
#[cfg(feature = "role-obj")]
pub use heal::{ObjHealLoopCfg, spawn_ec_heal_loop_with_cfg};
pub use io_cfg::{core_io_ctx_cfg_for_core, core_io_ctx_cfg_for_core_with_cache};
#[cfg(feature = "role-obj")]
use raw_dev::{RawDriveSpec, is_raw_layout, local_obj_io_budget_cost, resolve_raw_drive_specs};
#[cfg(feature = "role-obj")]
pub use rebalance::{
  EcRebalanceObs, EcRebalanceSnapshot, ObjRebalanceLoopCfg, REBALANCE_LEASE_KEY,
  spawn_ec_rebalance_loop_with_cfg, spawn_ec_rebalance_loop_with_coord,
};
#[cfg(all(
  any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ),
  any(
    feature = "role-consensus",
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-compact",
    feature = "role-cron",
    feature = "role-worker",
    feature = "dns",
    feature = "mail_send"
  )
))]
mod hot_refresh;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
mod rpc;

#[cfg(all(
  any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ),
  any(
    feature = "role-consensus",
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-compact",
    feature = "role-cron",
    feature = "role-worker",
    feature = "dns",
    feature = "mail_send"
  )
))]
pub use hot_refresh::{
  ObjPeerHotRefresher, spawn_obj_topo_coord_refresh_loop, spawn_obj_topo_refresh_loop,
};
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
pub use rpc::PeerObjRpcConn;
#[cfg(feature = "role-obj")]
pub use rpc::local_ec_pool_mp_cfg;

#[cfg(feature = "role-obj")]
const POOL_LAYOUT_KEY: &str = "sys/node/pool_layout";

/// Deterministic stages of first-time EC pool initialization exposed to test hooks (`FD1_10`).
#[cfg(feature = "role-obj")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EcInitStage {
  /// Durable and verified `sys/node/pool_layout` before any topology write.
  AfterPecl,
  /// `PoolCluster` topology opened or created.
  AfterTopo,
  /// First missing `sys/node/vol_owner` stamp persisted.
  AfterFirstVolOwner,
}

/// Deterministic barrier callback invoked at each EC pool init stage (`FD1_10`).
#[cfg(feature = "role-obj")]
pub type EcInitHook = Rc<dyn Fn(EcInitStage)>;

#[cfg(any(
  feature = "role-obj",
  all(
    any(
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-compact",
      feature = "mail_send"
    ),
    any(
      feature = "role-consensus",
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-compact",
      feature = "role-cron",
      feature = "role-worker",
      feature = "dns",
      feature = "mail_send"
    )
  )
))]
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

#[cfg(any(
  feature = "role-obj",
  all(
    any(
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-compact",
      feature = "mail_send"
    ),
    any(
      feature = "role-consensus",
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-compact",
      feature = "role-cron",
      feature = "role-worker",
      feature = "dns",
      feature = "mail_send"
    )
  )
))]
fn connect_local_service_addr(base: SocketAddr, port_offset: u16) -> SocketAddr {
  let target = anydb_spi_type::offset_peer_addr(base, port_offset);
  if !target.ip().is_unspecified() {
    return target;
  }
  let loopback = if target.is_ipv4() {
    IpAddr::V4(Ipv4Addr::LOCALHOST)
  } else {
    IpAddr::V6(Ipv6Addr::LOCALHOST)
  };
  SocketAddr::new(loopback, target.port())
}

#[cfg(feature = "role-obj")]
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

#[cfg(feature = "role-obj")]
async fn open_dir_drive(root: PathBuf) -> Result<LocalDiskObj> {
  open_disk_obj(root)
    .await
    .map_err(|err| Error::Server(format!("DiskObjStore open failed: {err}")))
}

/// Returns the configured storage roots whose existing directories may back an expanded pool.
#[cfg(feature = "role-obj")]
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

#[cfg(feature = "role-obj")]
async fn open_core0_drive_li(
  cfg: &DaemonCfg,
  raw_specs: Option<Vec<RawDriveSpec>>,
  stop: &Shutdown,
) -> Result<Vec<LocalDiskObj>> {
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
fn requires_obj_backend(cfg: &DaemonCfg, roles: ResolvedRoles) -> bool {
  roles.kv || roles.s3 || roles.compact || (roles.mail && cfg.has_mail_nt())
}

/// Opens per-core local `DiskObjStore` / `PoolCluster` using explicit [`RawDevCache`]
/// (`P02` + `IF126` + `IF131` + `IF184` + `IF187`).
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
pub async fn boot_node_obj_with_cache(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  stop: &Shutdown,
  raw_cache: Option<&RawDevCache>,
) -> Result<(Option<NodeObjStore>, Vec<ListenerHandle>)> {
  #[cfg(feature = "role-obj")]
  {
    boot_node_obj_inner(cfg, roles, core_idx, stop, raw_cache, None).await
  }
  #[cfg(not(feature = "role-obj"))]
  {
    boot_node_obj_inner(cfg, roles, core_idx, stop, raw_cache).await
  }
}

/// Boots per-core object storage with a deterministic EC initialization barrier hook (`FD1_10`).
#[cfg(feature = "role-obj")]
pub async fn boot_node_obj_with_init_hook(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  stop: &Shutdown,
  hook: Option<EcInitHook>,
) -> Result<(Option<NodeObjStore>, Vec<ListenerHandle>)> {
  boot_node_obj_inner(cfg, roles, core_idx, stop, None, hook).await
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
async fn boot_node_obj_inner(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  stop: &Shutdown,
  raw_cache: Option<&RawDevCache>,
  #[cfg(feature = "role-obj")] hook: Option<EcInitHook>,
) -> Result<(Option<NodeObjStore>, Vec<ListenerHandle>)> {
  if let Some(init) = &cfg.node.raw_init {
    init.validate_boot(cfg, roles)?;
  }
  let mut handles = Vec::new();
  if roles.obj {
    #[cfg(feature = "role-obj")]
    {
      vol_owner::validate_nvme_ec_profile(cfg)?;
      let peer_listen_li = cfg
        .dir_services
        .effective_peer_listen_li(cfg.node.peer_listen);
      let fallback_cache;
      let cache = match raw_cache {
        Some(cache) => cache,
        None => {
          fallback_cache = RawDevCache::default();
          &fallback_cache
        }
      };
      let ec_cfg = cfg
        .node
        .nvme_li
        .first()
        .filter(|d| d.ec_m > 0)
        .map(|d| (d.ec_k, d.ec_m));
      if core_idx == 0 {
        if ec_cfg.is_some() && !cfg.node.obj_peer_li.is_empty() && peer_listen_li.is_empty() {
          return Err(Error::Invalid(String::from(
            "multi-host EC pool mode requires peer_listen on core 0",
          )));
        }
        let raw_specs = resolve_raw_drive_specs(cfg, cache).await?;
        let drive_li = open_core0_drive_li(cfg, raw_specs, stop).await?;
        let primary = drive_li
          .first()
          .cloned()
          .ok_or_else(|| Error::Invalid(String::from("role-obj requires at least one drive")))?;
        // Foreground local object I/O charges this per-core budget; the EC healer throttles on it.
        let io_budget = SharedIoBudget::new(local_obj_io_budget_cost(cfg, cache));

        if let Some((ec_k, ec_m)) = ec_cfg {
          // Start internal drive RPC server BEFORE connecting peers to eliminate cold-start mutual waiting (IF184).
          let pool_handle = PoolSlotHandle::new();
          let srv_stop = stop.child();
          if !peer_listen_li.is_empty() {
            handles.push(rpc::spawn_obj_rpc_server_li(
              rpc::ObjRpcBindSpec {
                drive_li: &drive_li,
                group: Some(ec_pool::fresh_group(cfg, ec_k, ec_m)),
                pool_handle: pool_handle.clone(),
                peer_base_li: &peer_listen_li,
                sec: rpc::peer_security(cfg),
                core_idx,
              },
              &srv_stop,
            )?);
          }
          let (pool, meta_store, layout, intent, peer_conns, remote_cfg) =
            match ec_pool::open_persisted_ec_pool(
              cfg,
              ec_pool::EcPoolOpenSpec {
                core_idx,
                local_drives: &drive_li,
                ec_k,
                ec_m,
              },
              stop,
              hook.as_ref(),
            )
            .await
            {
              Ok(opened) if !stop.hit() => (
                opened.pool,
                opened.meta_store,
                opened.layout,
                opened.intent,
                opened.peer_conns,
                opened.remote_cfg,
              ),
              Ok(_) => {
                rpc::teardown_listeners(&srv_stop, handles).await;
                return Err(Error::Stopped);
              }
              Err(err) => {
                rpc::teardown_listeners(&srv_stop, handles).await;
                return Err(err);
              }
            };
          if let Err(err) = vol_owner::ensure_vol_owner_li(vol_owner::EnsureVolOwnerCtx {
            cfg,
            core_idx,
            drive_li: &drive_li,
            ec: (ec_k, ec_m),
            meta_store: &meta_store,
            layout: Some(&layout),
            intent: intent.as_ref(),
            stop,
            hook: hook.as_ref(),
          })
          .await
          {
            rpc::teardown_listeners(&srv_stop, handles).await;
            return Err(err);
          }
          if stop.hit() {
            rpc::teardown_listeners(&srv_stop, handles).await;
            return Err(Error::Stopped);
          }
          let heal_cfg = ObjHealLoopCfg::production().with_io_budget(io_budget.clone());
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
              rpc::teardown_listeners(&srv_stop, handles).await;
              return Err(err);
            }
          }
          match rebalance::spawn_ec_rebalance_loop(
            cfg,
            meta_store,
            pool.clone(),
            io_budget.clone(),
            stop,
          ) {
            Ok(rebal_handle) => handles.push(rebal_handle),
            Err(err) => {
              rpc::teardown_listeners(&srv_stop, handles).await;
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
              rpc::teardown_listeners(&srv_stop, handles).await;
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
            let tracked = peer_conns
              .into_iter()
              .map(|(addr, conn)| (vec![addr], conn))
              .collect();
            if let Err(err) = hot_refresh::maybe_spawn_obj_hot_refresh(
              cfg,
              roles,
              core_idx,
              tracked,
              stop,
              &mut handles,
            ) {
              rpc::teardown_listeners(&srv_stop, handles).await;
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
          let _ = peer_conns;
          return Ok((Some(NodeObjStore::Pool(pool, Some(io_budget))), handles));
        }

        vol_owner::ensure_no_persisted_ec_pool(&drive_li).await?;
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
        return Ok((Some(NodeObjStore::Local(primary, Some(io_budget))), handles));
      }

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
      let peer_paths: Vec<PathMeta> = peer_listen_li
        .iter()
        .copied()
        .zip(classes)
        .map(|(base, nc)| {
          PathMeta::new(connect_local_service_addr(base, 1))
            .with_net_class(spi_to_rpc_net_class(nc))
            .with_planes(PlaneMask::BULK)
        })
        .collect();
      let store = rpc::connect_local_ec_pool_client_li(
        &peer_paths,
        core_idx,
        sec.peer_mtls,
        stop,
        ec_cfg.is_some(),
        rpc::wait::mount_deadline(Instant::now(), cfg.node.raw_init.is_some()),
      )
      .await?;
      return Ok((Some(store), handles));
    }
    #[cfg(not(feature = "role-obj"))]
    {
      let _ = (cfg, core_idx, stop, &mut handles);
      return Err(Error::Invalid(String::from(
        "role-obj enabled without role-obj compiled",
      )));
    }
  }

  if !cfg.node.obj_peer_li.is_empty() {
    let (store, peer_conn) = rpc::connect_remote_obj_pool(
      &cfg.node.obj_peer_li,
      core_idx,
      rpc::peer_security(cfg),
      stop,
    )
    .await?;
    let _ = &peer_conn;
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
    hot_refresh::maybe_spawn_obj_hot_refresh(
      cfg,
      roles,
      core_idx,
      vec![(cfg.node.obj_peer_li.clone(), peer_conn)],
      stop,
      &mut handles,
    )?;
    return Ok((Some(store), handles));
  }

  if requires_obj_backend(cfg, roles) {
    return Err(Error::Invalid(String::from(
      "role requires local role-obj or remote obj_peer_li endpoints",
    )));
  }

  let _ = (cfg, core_idx, stop, raw_cache);
  Ok((None, handles))
}

/// Opens per-core local `DiskObjStore` / `PoolCluster` (or connects remote `PeerObjClient`) (`P02` + `IF126` + `IF131` + `IF184` + `IF187`).
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
pub async fn boot_node_obj(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  stop: &Shutdown,
) -> Result<(Option<NodeObjStore>, Vec<ListenerHandle>)> {
  boot_node_obj_with_cache(cfg, roles, core_idx, stop, None).await
}
