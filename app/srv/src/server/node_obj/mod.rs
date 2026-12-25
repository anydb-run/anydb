//! Per-core local `DiskObjStore`, Option A multi-drive mounting, persisted `PoolCluster`, and `ObjRpcServer` (`P02` + `IF131` + `IF184` + `IF187`).

use hio::rt::CoreIoCtxCfg;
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
  anydb_obj_server::PeerObjClient,
  core::time::Duration,
  std::rc::Rc,
};
#[cfg(feature = "role-obj")]
use {
  super::{
    node::service_peer_addr,
    obj_adapter::{LocalDiskObj, LocalObjTarget},
  },
  crate::role::{RawDevCache, is_raw_dev_path},
  anydb_obj_disk::{DiskCfg, DiskObjStore, probe_raw_drive_li},
  anydb_obj_server::PoolSlotHandle,
  anydb_spi_obj::{ObjErr, ObjKey, ObjStore},
  ihash::{HashMap, HashMapExt},
  std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::PathBuf,
  },
};

use crate::{
  config::DaemonCfg,
  role::{DEFAULT_NVME_IO_BUDGET_COST, ResolvedRoles},
};

#[cfg(feature = "role-obj")]
mod ec_pool;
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

#[cfg(feature = "role-obj")]
const POOL_LAYOUT_KEY: &str = "sys/node/pool_layout";

#[cfg(feature = "role-obj")]
fn connect_local_service_addr(base: SocketAddr, port_offset: u16) -> SocketAddr {
  let target = service_peer_addr(base, port_offset);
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
struct RawDriveSpec {
  meta_dir: PathBuf,
  dev_path: PathBuf,
}

#[cfg(feature = "role-obj")]
fn resolve_raw_drive_specs(
  cfg: &DaemonCfg,
  raw_cache: &RawDevCache,
) -> Result<Option<Vec<RawDriveSpec>>> {
  let raw_li = if cfg.node.nvme_li.is_empty() {
    let probed = probe_raw_drive_li();
    if probed.is_empty() {
      return Ok(None);
    }
    probed
  } else if cfg
    .node
    .nvme_li
    .iter()
    .any(|nvme| raw_cache.is_raw_dev_path(&nvme.path))
  {
    cfg
      .node
      .nvme_li
      .iter()
      .map(|nvme| nvme.path.clone())
      .collect()
  } else {
    return Ok(None);
  };
  let data_dir = cfg.engine.data_dir.as_ref().ok_or_else(|| {
    Error::Invalid(String::from(
      "role-obj raw block drives require data_dir for catalog metadata",
    ))
  })?;
  Ok(Some(
    raw_li
      .into_iter()
      .enumerate()
      .map(|(id, dev_path)| {
        let name = if id == 0 {
          String::from("obj-core-0")
        } else {
          format!("obj-core-0-d{id}")
        };
        RawDriveSpec {
          meta_dir: data_dir.join(name),
          dev_path,
        }
      })
      .collect(),
  ))
}

#[cfg(feature = "role-obj")]
fn is_raw_layout(cfg: &DaemonCfg, raw_cache: &RawDevCache) -> Option<usize> {
  if cfg.node.nvme_li.is_empty() {
    let cnt = probe_raw_drive_li().len();
    (cnt > 0).then_some(cnt)
  } else if cfg
    .node
    .nvme_li
    .iter()
    .any(|d| raw_cache.is_raw_dev_path(&d.path))
  {
    Some(cfg.node.nvme_li.len())
  } else {
    None
  }
}

/// Computes per-core [`CoreIoCtxCfg`] using explicit [`RawDevCache`] (`IF135`).
#[must_use]
pub fn core_io_ctx_cfg_for_core_with_cache(
  cfg: &DaemonCfg,
  core_idx: usize,
  total_cores: usize,
  roles: ResolvedRoles,
  raw_cache: Option<&RawDevCache>,
) -> CoreIoCtxCfg {
  #[cfg(not(feature = "role-obj"))]
  let _ = raw_cache;
  let mut out = CoreIoCtxCfg::new();
  let cores = total_cores.max(1);
  if !roles.uses_local_disk() {
    out.sched_max_cost = DEFAULT_NVME_IO_BUDGET_COST
      .saturating_div(cores as u64)
      .max(1);
    out.fixed_buf_slots = 0;
    return out;
  }
  if !roles.obj {
    // Consensus-only storage touches disk on core 0 only (`HioFsDurableLog`).
    out.sched_max_cost = DEFAULT_NVME_IO_BUDGET_COST
      .saturating_div(cores as u64)
      .max(1);
    out.fixed_buf_slots = if core_idx == 0 { 32 } else { 0 };
    return out;
  }
  #[cfg(feature = "role-obj")]
  if let Some(raw_cnt) = raw_cache.map_or_else(
    || is_raw_layout(cfg, &RawDevCache::default()),
    |c| is_raw_layout(cfg, c),
  ) {
    if core_idx == 0 {
      let sum = cfg
        .node
        .nvme_li
        .iter()
        .map(|d| d.io_budget_cost.max(1))
        .sum::<u64>();
      out.sched_max_cost = if cfg.node.nvme_li.is_empty() {
        DEFAULT_NVME_IO_BUDGET_COST.saturating_mul(raw_cnt as u64)
      } else {
        sum
      }
      .max(1);
      out.fixed_buf_slots = 32 * raw_cnt.min(4);
    } else {
      let base = cfg
        .node
        .nvme_li
        .first()
        .map_or(DEFAULT_NVME_IO_BUDGET_COST, |d| d.io_budget_cost);
      out.sched_max_cost = base.saturating_div(cores as u64).max(1);
      out.fixed_buf_slots = 0;
    }
    return out;
  }
  let dev_cnt = cfg.node.nvme_li.len();
  if dev_cnt == 0 {
    out.sched_max_cost = DEFAULT_NVME_IO_BUDGET_COST
      .saturating_div(cores as u64)
      .max(1);
    out.fixed_buf_slots = 32;
    return out;
  }
  if cfg.node.nvme_li.first().is_some_and(|d| d.ec_m > 0) {
    out.sched_max_cost = if core_idx == 0 {
      cfg
        .node
        .nvme_li
        .iter()
        .map(|d| d.io_budget_cost.max(1))
        .sum::<u64>()
        .max(1)
    } else {
      cfg.node.nvme_li[0]
        .io_budget_cost
        .saturating_div(cores as u64)
        .max(1)
    };
    out.fixed_buf_slots = if core_idx == 0 {
      32 * dev_cnt.min(4)
    } else {
      0
    };
    return out;
  }
  let drive_idx = core_idx % dev_cnt;
  let sharing = (0..cores)
    .filter(|i| i % dev_cnt == drive_idx)
    .count()
    .max(1);
  out.sched_max_cost = cfg.node.nvme_li[drive_idx]
    .io_budget_cost
    .saturating_div(sharing as u64)
    .max(1);
  out.fixed_buf_slots = 32;
  out
}

/// Computes per-core [`CoreIoCtxCfg`] from the actual mounted NVMe subset on `core_idx` (`IF135`).
#[must_use]
pub fn core_io_ctx_cfg_for_core(
  cfg: &DaemonCfg,
  core_idx: usize,
  total_cores: usize,
  roles: ResolvedRoles,
) -> CoreIoCtxCfg {
  core_io_ctx_cfg_for_core_with_cache(cfg, core_idx, total_cores, roles, None)
}

#[cfg(feature = "role-obj")]
async fn ensure_no_persisted_ec_pool(primary: &LocalDiskObj) -> Result<()> {
  for raw in [POOL_LAYOUT_KEY, "m/sys/node/pool_layout"] {
    let layout_key =
      ObjKey::parse(raw).map_err(|err| Error::Server(format!("invalid pool_layout key: {err}")))?;
    match primary.get(&layout_key).await {
      Ok(_) => {
        return Err(Error::Invalid(String::from(
          "persisted EC pool_layout exists on drive, refusing non-EC startup",
        )));
      }
      Err(ObjErr::NotFound) => {}
      Err(err) => return Err(Error::Server(format!("read pool_layout failed: {err}"))),
    }
  }
  Ok(())
}

#[cfg(feature = "role-obj")]
async fn open_core0_drive_li(
  cfg: &DaemonCfg,
  raw_specs: Option<Vec<RawDriveSpec>>,
  raw_cache: &RawDevCache,
) -> Result<Vec<LocalDiskObj>> {
  if let Some(specs) = raw_specs {
    let mut drive_li = Vec::with_capacity(specs.len());
    for RawDriveSpec { meta_dir, dev_path } in specs {
      let disk = if raw_cache.is_raw_dev_path(&dev_path) {
        DiskObjStore::open_raw(DiskCfg::new(meta_dir), &dev_path).await
      } else {
        DiskObjStore::open(DiskCfg::new(meta_dir)).await
      }
      .map_err(|err| {
        Error::Server(format!(
          "DiskObjStore raw open `{}` failed: {err}",
          dev_path.display()
        ))
      })?;
      drive_li.push(LocalDiskObj::new(disk));
    }
    return Ok(drive_li);
  }
  if cfg.node.nvme_li.len() > 1 {
    let mut drive_li = Vec::with_capacity(cfg.node.nvme_li.len());
    let mut seen_dir: HashMap<PathBuf, usize> = HashMap::with_capacity(cfg.node.nvme_li.len());
    for nvme in &cfg.node.nvme_li {
      let dup_idx = seen_dir.get(&nvme.path).copied().unwrap_or(0);
      seen_dir.insert(nvme.path.clone(), dup_idx + 1);
      let name = if dup_idx == 0 {
        String::from("obj-core-0")
      } else {
        format!("obj-core-0-d{dup_idx}")
      };
      let disk = DiskObjStore::open(DiskCfg::new(nvme.path.join(name)))
        .await
        .map_err(|err| Error::Server(format!("DiskObjStore open failed: {err}")))?;
      drive_li.push(LocalDiskObj::new(disk));
    }
    return Ok(drive_li);
  }
  let base_dir = cfg
    .node
    .nvme_li
    .first()
    .map(|nvme| nvme.path.clone())
    .or_else(|| cfg.engine.data_dir.clone())
    .ok_or_else(|| Error::Invalid(String::from("role-obj requires data_dir or nvme_li")))?;
  let disk = DiskObjStore::open(DiskCfg::new(base_dir.join("obj-core-0")))
    .await
    .map_err(|err| Error::Server(format!("DiskObjStore open failed: {err}")))?;
  Ok(vec![LocalDiskObj::new(disk)])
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
  roles.kv || roles.s3 || roles.compact || (roles.mail && cfg.conf_dir.join("mail.nt").exists())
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
  let mut handles = Vec::new();
  if roles.obj {
    #[cfg(feature = "role-obj")]
    {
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
      let raw_specs = resolve_raw_drive_specs(cfg, cache)?;
      let is_raw = raw_specs.is_some();

      if core_idx == 0 {
        let drive_li = open_core0_drive_li(cfg, raw_specs, cache).await?;
        let primary = drive_li
          .first()
          .cloned()
          .ok_or_else(|| Error::Invalid(String::from("role-obj requires at least one drive")))?;

        if let Some((ec_k, ec_m)) = ec_cfg {
          if !cfg.node.obj_peer_li.is_empty() && cfg.node.peer_listen.is_none() {
            return Err(Error::Invalid(String::from(
              "multi-host EC pool mode requires peer_listen on core 0",
            )));
          }
          // Start internal drive RPC server BEFORE connecting peers to eliminate cold-start mutual waiting (IF184).
          let pool_handle = PoolSlotHandle::new();
          let srv_stop = stop.child();
          if let Some(peer_base) = cfg.node.peer_listen {
            handles.push(rpc::spawn_obj_rpc_server(
              &drive_li,
              pool_handle.clone(),
              peer_base,
              core_idx,
              &srv_stop,
            )?);
          }
          let pool =
            match ec_pool::open_persisted_ec_pool(cfg, core_idx, &drive_li, ec_k, ec_m, stop).await
            {
              Ok(pool) if !stop.hit() => pool,
              Ok(_) => {
                rpc::teardown_listeners(&srv_stop, handles).await;
                return Err(Error::Server(String::from(
                  "obj pool startup aborted on stop",
                )));
              }
              Err(err) => {
                rpc::teardown_listeners(&srv_stop, handles).await;
                return Err(err);
              }
            };
          pool_handle.set_pool(LocalObjTarget::Pool(pool.clone()));
          return Ok((Some(NodeObjStore::Pool(pool)), handles));
        }

        ensure_no_persisted_ec_pool(&primary).await?;
        if let Some(peer_base) = cfg.node.peer_listen {
          let pool_handle = PoolSlotHandle::new();
          pool_handle.set_pool(LocalObjTarget::Local(primary.clone()));
          handles.push(rpc::spawn_obj_rpc_server(
            &drive_li,
            pool_handle,
            peer_base,
            core_idx,
            stop,
          )?);
        }
        return Ok((Some(NodeObjStore::Local(primary)), handles));
      }

      if ec_cfg.is_some() || is_raw {
        let peer_base = cfg.node.peer_listen.ok_or_else(|| {
          Error::Invalid(String::from(
            "multi-core EC/raw block mode requires peer_listen on core 0",
          ))
        })?;
        let client = rpc::connect_local_ec_pool_client(
          connect_local_service_addr(peer_base, 1),
          core_idx,
          stop,
          ec_cfg.is_some(),
        )
        .await?;
        return Ok((Some(NodeObjStore::Remote(Rc::new(client))), handles));
      }

      let base_dir = cfg
        .node
        .nvme_li
        .get(core_idx % cfg.node.nvme_li.len().max(1))
        .map(|nvme| nvme.path.clone())
        .or_else(|| cfg.engine.data_dir.clone())
        .ok_or_else(|| Error::Invalid(String::from("role-obj requires data_dir or nvme_li")))?;
      let disk = DiskObjStore::open(DiskCfg::new(base_dir.join(format!("obj-core-{core_idx}"))))
        .await
        .map_err(|err| Error::Server(format!("DiskObjStore open failed: {err}")))?;
      let local = LocalDiskObj::new(disk);
      ensure_no_persisted_ec_pool(&local).await?;
      return Ok((Some(NodeObjStore::Local(local)), handles));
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
    let mut last_err = None;
    for &addr in &cfg.node.obj_peer_li {
      match rpc::connect_peer_obj_rpc(addr, core_idx, Some(stop), None).await {
        Ok(peer_conn) => {
          let client = PeerObjClient::remote_pool_reconnect(peer_conn, Duration::from_secs(5));
          return Ok((Some(NodeObjStore::Remote(Rc::new(client))), handles));
        }
        Err(err) => last_err = Some(err),
      }
    }
    return Err(
      last_err.unwrap_or_else(|| Error::Server(String::from("no reachable obj_peer_li endpoints"))),
    );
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
