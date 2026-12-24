//! Per-core local `DiskObjStore`, Option A multi-drive mounting, persisted `PoolCluster`, and `ObjRpcServer` (`P02` + `IF131` + `IF135`).

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use core::time::Duration;
#[cfg(feature = "role-obj")]
use core::slice;
#[cfg(feature = "role-obj")]
use std::{
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  path::PathBuf,
};
#[cfg(all(
  not(feature = "role-obj"),
  any(
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  )
))]
use std::net::SocketAddr;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use std::rc::Rc;

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use anydb_net::Shutdown;
#[cfg(feature = "role-obj")]
use anydb_obj_disk::{DiskCfg, DiskObjStore, probe_raw_drive_li};
#[cfg(feature = "role-obj")]
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, host_interleaved_set,
  single_drive_profile,
};
#[cfg(feature = "role-obj")]
use anydb_obj_server::ObjRpcServer;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use anydb_obj_server::PeerObjClient;
#[cfg(feature = "role-obj")]
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
#[cfg(feature = "role-obj")]
use anydb_spi_type::{PoolId, SetId};
#[cfg(feature = "role-obj")]
use hio::{Either, PlatDriver, current_net_core, select, spawn_local};
#[cfg(all(
  not(feature = "role-obj"),
  any(
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  )
))]
use hio::{Either, PlatDriver, current_net_core, select};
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
use hio_quic_plain::PlainEndpoint;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use hio_rpc::RpcClient;
#[cfg(feature = "role-obj")]
use serde::{Deserialize, Serialize};

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use super::bootstrap::ListenerHandle;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use super::node::{ephemeral_bind_for, plain_cfg};
#[cfg(feature = "role-obj")]
use super::node::service_peer_addr;
#[cfg(feature = "role-obj")]
use super::obj_adapter::{LocalDiskObj, NodeObjDrive};
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use super::obj_adapter::NodeObjStore;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use crate::error::{Error, Result};
#[cfg(feature = "role-obj")]
use crate::role::is_raw_dev_path;
use crate::{
  config::DaemonCfg,
  role::{DEFAULT_NVME_IO_BUDGET_COST, ResolvedRoles},
};

#[cfg(feature = "role-obj")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct PersistedEcLayout {
  ec_k: u8,
  ec_m: u8,
  slots: Vec<String>,
}

#[cfg(feature = "role-obj")]
fn connect_local_service_addr(base: SocketAddr, port_offset: u16) -> SocketAddr {
  let target = service_peer_addr(base, port_offset);
  if target.ip().is_unspecified() {
    let loopback = match target.ip() {
      IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::LOCALHOST),
      IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::LOCALHOST),
    };
    SocketAddr::new(loopback, target.port())
  } else {
    target
  }
}

#[cfg(feature = "role-obj")]
struct RawDriveSpec {
  meta_dir: PathBuf,
  dev_path: PathBuf,
}

#[cfg(feature = "role-obj")]
fn resolve_raw_drive_specs(cfg: &DaemonCfg) -> Result<Option<Vec<RawDriveSpec>>> {
  let raw_li = if cfg.node.nvme_li.is_empty() {
    let probed = probe_raw_drive_li();
    if probed.is_empty() {
      return Ok(None);
    }
    probed
  } else if cfg.node.nvme_li.iter().any(|nvme| is_raw_dev_path(&nvme.path)) {
    cfg.node.nvme_li.iter().map(|nvme| nvme.path.clone()).collect()
  } else {
    return Ok(None);
  };

  let data_dir = cfg.engine.data_dir.as_ref().ok_or_else(|| {
    Error::Invalid(String::from("role-obj raw block drives require data_dir for catalog metadata"))
  })?;
  let mut out = Vec::with_capacity(raw_li.len());
  for (drive_id, dev_path) in raw_li.into_iter().enumerate() {
    let meta_dir = if drive_id == 0 {
      data_dir.join("obj-core-0")
    } else {
      data_dir.join(format!("obj-core-0-d{drive_id}"))
    };
    out.push(RawDriveSpec { meta_dir, dev_path });
  }
  Ok(Some(out))
}

#[cfg(feature = "role-obj")]
fn is_raw_layout(cfg: &DaemonCfg) -> Option<usize> {
  if cfg.node.nvme_li.is_empty() {
    let cnt = probe_raw_drive_li().len();
    (cnt > 0).then_some(cnt)
  } else if cfg.node.nvme_li.iter().any(|d| is_raw_dev_path(&d.path)) {
    Some(cfg.node.nvme_li.len())
  } else {
    None
  }
}

/// Computes per-core [`CoreIoCtxCfg`] from the actual mounted NVMe subset on `core_idx` (`IF135`).
#[must_use]
pub fn core_io_ctx_cfg_for_core(
  cfg: &DaemonCfg,
  core_idx: usize,
  total_cores: usize,
  roles: ResolvedRoles,
) -> CoreIoCtxCfg {
  let mut out = CoreIoCtxCfg::new();
  let cores = total_cores.max(1);
  if !roles.uses_local_disk() {
    out.sched_max_cost = DEFAULT_NVME_IO_BUDGET_COST.saturating_div(cores as u64).max(1);
    out.fixed_buf_slots = 0;
    return out;
  }
  if !roles.obj {
    // Consensus-only storage touches disk on core 0 only (`HioFsDurableLog`).
    out.sched_max_cost = DEFAULT_NVME_IO_BUDGET_COST.saturating_div(cores as u64).max(1);
    out.fixed_buf_slots = if core_idx == 0 { 32 } else { 0 };
    return out;
  }

  #[cfg(feature = "role-obj")]
  if let Some(raw_cnt) = is_raw_layout(cfg) {
    if core_idx == 0 {
      let total_cost: u64 = if cfg.node.nvme_li.is_empty() {
        DEFAULT_NVME_IO_BUDGET_COST.saturating_mul(raw_cnt as u64)
      } else {
        cfg.node.nvme_li.iter().map(|d| d.io_budget_cost.max(1)).sum()
      };
      out.sched_max_cost = total_cost.max(1);
      out.fixed_buf_slots = 32 * raw_cnt.min(4);
    } else {
      let base = cfg.node.nvme_li.first().map_or(DEFAULT_NVME_IO_BUDGET_COST, |d| d.io_budget_cost);
      out.sched_max_cost = base.saturating_div(cores as u64).max(1);
      out.fixed_buf_slots = 0;
    }
    return out;
  }

  let dev_cnt = cfg.node.nvme_li.len();
  if dev_cnt == 0 {
    out.sched_max_cost = DEFAULT_NVME_IO_BUDGET_COST.saturating_div(cores as u64).max(1);
    out.fixed_buf_slots = 32;
    return out;
  }

  let ec_enabled = cfg.node.nvme_li.first().is_some_and(|d| d.ec_m > 0);
  if ec_enabled {
    if core_idx == 0 {
      out.sched_max_cost = cfg.node.nvme_li.iter().map(|d| d.io_budget_cost.max(1)).sum::<u64>().max(1);
      out.fixed_buf_slots = 32 * dev_cnt.min(4);
    } else {
      out.sched_max_cost = cfg.node.nvme_li[0].io_budget_cost.saturating_div(cores as u64).max(1);
      out.fixed_buf_slots = 0;
    }
    return out;
  }

  let drive_idx = core_idx % dev_cnt;
  let sharing_cores = (0..cores).filter(|i| i % dev_cnt == drive_idx).count().max(1);
  out.sched_max_cost = cfg.node.nvme_li[drive_idx]
    .io_budget_cost
    .saturating_div(sharing_cores as u64)
    .max(1);
  out.fixed_buf_slots = 32;
  out
}

#[cfg(feature = "role-obj")]
fn spawn_obj_rpc_server(
  drive_li: Vec<LocalDiskObj>,
  peer_base: SocketAddr,
  core_idx: usize,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let addr = service_peer_addr(peer_base, 1);
  let ep = PlainEndpoint::bind(current_net_core(), addr, plain_cfg(core_idx))
    .map_err(|err| Error::Server(format!("obj rpc bind `{addr}` failed: {err}")))?;
  let srv = ObjRpcServer::new_multi(ep, drive_li)
    .map_err(|err| Error::Server(format!("obj rpc server init failed: {err}")))?;
  let task_stop = stop.clone();
  Ok(spawn_local(async move {
    let mut serve = core::pin::pin!(srv.serve());
    match select(task_stop.wait(), &mut serve).await {
      Either::Left(()) => {
        srv.begin_drain();
        serve.await.map_err(|err| Error::Server(format!("obj rpc serve failed: {err}")))?;
        let metrics = srv.metrics();
        if metrics.inflight_streams > 0 || metrics.queued_streams > 0 {
          let _ = hio_exec::timeout(Duration::from_secs(5), async {
            loop {
              let cur = srv.metrics();
              if cur.inflight_streams == 0 && cur.queued_streams == 0 {
                break;
              }
              hio_exec::sleep(Duration::from_millis(2)).await;
            }
          })
          .await;
          hio::yield_now().await;
        }
        Ok(())
      }
      Either::Right(Ok(())) => Ok(()),
      Either::Right(Err(err)) => Err(Error::Server(format!("obj rpc serve failed: {err}"))),
    }
  }))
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
async fn connect_peer_obj_drive(
  addr: SocketAddr,
  drive_id: u16,
  core_idx: usize,
  stop: Option<&Shutdown>,
  retry: bool,
) -> Result<PeerObjClient<PlatDriver, super::obj_adapter::NoLocalObj>> {
  let ep = PlainEndpoint::bind(current_net_core(), ephemeral_bind_for(addr), plain_cfg(core_idx))
    .map_err(|err| Error::Server(format!("obj client bind failed: {err}")))?;
  let attempts = if retry { 40 } else { 1 };
  let mut last_err = None;
  for idx in 0..attempts {
    let conn_res = if let Some(s) = stop {
      match select(s.wait(), ep.connect(addr)).await {
        Either::Left(()) => return Err(Error::Server(String::from("obj client connect aborted on stop"))),
        Either::Right(res) => res,
      }
    } else {
      ep.connect(addr).await
    };
    match conn_res {
      Ok(conn) => return Ok(PeerObjClient::remote_drive(RpcClient::new(conn), drive_id, Duration::from_secs(5))),
      Err(err) => {
        last_err = Some(err);
        if idx + 1 >= attempts {
          break;
        }
        if let Some(s) = stop {
          if matches!(select(s.wait(), hio_exec::sleep(Duration::from_millis(25))).await, Either::Left(())) {
            return Err(Error::Server(String::from("obj client connect aborted on stop")));
          }
        } else {
          hio_exec::sleep(Duration::from_millis(25)).await;
        }
      }
    }
  }
  Err(Error::Server(format!(
    "obj peer connect `{addr}` (drive {drive_id}) failed: {}",
    last_err.map_or_else(|| String::from("timeout"), |e| e.to_string())
  )))
}

#[cfg(feature = "role-obj")]
async fn open_persisted_ec_pool(
  cfg: &DaemonCfg,
  core_idx: usize,
  local_drives: &[LocalDiskObj],
  ec_k: u8,
  ec_m: u8,
) -> Result<PoolCluster<NodeObjDrive, LocalDiskObj>> {
  let primary = local_drives
    .first()
    .cloned()
    .ok_or_else(|| Error::Invalid(String::from("EC pool requires at least one primary drive")))?;
  let node_tag = cfg.engine.node_id.unwrap_or(1);
  let self_obj_addr = cfg.node.peer_listen.map(|b| service_peer_addr(b, 1));
  let drives_per_host = local_drives.len().max(1);

  // Build canonical sorted host order across `obj_peer_li` without self-duplication.
  let mut host_addr_li: Vec<SocketAddr> = cfg.node.obj_peer_li.clone();
  let single_local = host_addr_li.is_empty();
  if let Some(self_addr) = self_obj_addr
    && !single_local
    && !self_addr.ip().is_unspecified()
    && !host_addr_li.contains(&self_addr)
  {
    host_addr_li.push(self_addr);
  }
  host_addr_li.sort_by_key(|a| (a.ip().to_string(), a.port()));
  host_addr_li.dedup();

  let mut host_drive_li: Vec<Vec<DriveSpec<NodeObjDrive>>> = Vec::new();
  if single_local {
    let self_specs: Vec<DriveSpec<NodeObjDrive>> = local_drives
      .iter()
      .enumerate()
      .map(|(idx, d)| {
        DriveSpec::new(format!("local#n{node_tag}-d{idx}"), NodeObjDrive::Local(d.clone()))
      })
      .collect();
    host_drive_li.push(self_specs);
  } else {
    for &peer_addr in &host_addr_li {
      if self_obj_addr == Some(peer_addr) {
        let self_specs: Vec<DriveSpec<NodeObjDrive>> = local_drives
          .iter()
          .enumerate()
          .map(|(idx, d)| {
            DriveSpec::new(format!("host#{peer_addr}-d{idx}"), NodeObjDrive::Local(d.clone()))
          })
          .collect();
        host_drive_li.push(self_specs);
      } else {
        let mut remote_specs = Vec::with_capacity(drives_per_host);
        for didx in 0..drives_per_host {
          let did = u16::try_from(didx).unwrap_or(0);
          let cli = connect_peer_obj_drive(peer_addr, did, core_idx, None, false).await?;
          remote_specs.push(DriveSpec::new(
            format!("host#{peer_addr}-d{didx}"),
            NodeObjDrive::Remote(Rc::new(cli)),
          ));
        }
        host_drive_li.push(remote_specs);
      }
    }
  }

  let set_width = usize::from(ec_k) + usize::from(ec_m);
  let total_drives: usize = host_drive_li.iter().map(Vec::len).sum();
  if total_drives < set_width || !total_drives.is_multiple_of(set_width) {
    return Err(Error::Invalid(format!(
      "EC profile ({ec_k}+{ec_m}={set_width} drives/set) mismatches mounted cluster drive count {total_drives}"
    )));
  }

  // Deterministic multi-Erasure-Set partitioning for large clusters (3-node EC, 1000-node scale).
  let sets: Vec<ErasureSetCfg<NodeObjDrive>> = if host_drive_li.len() == 1 {
    vec![
      host_interleaved_set(SetId(1), host_drive_li)
        .map_err(|err| Error::Invalid(format!("EC host_interleaved_set failed: {err}")))?,
    ]
  } else if set_width.is_multiple_of(drives_per_host) {
    let hosts_per_set = (set_width / drives_per_host).max(1);
    if !host_drive_li.len().is_multiple_of(hosts_per_set) {
      return Err(Error::Invalid(format!(
        "cluster host count {} is not divisible by {hosts_per_set} hosts/set",
        host_drive_li.len()
      )));
    }
    host_drive_li
      .chunks_exact(hosts_per_set)
      .enumerate()
      .map(|(sidx, chunk)| {
        let sid = SetId(u32::try_from(sidx + 1).unwrap_or(u32::MAX));
        host_interleaved_set(sid, chunk.to_vec())
          .map_err(|err| Error::Invalid(format!("EC host_interleaved_set `{}` failed: {err}", sid.0)))
      })
      .collect::<Result<Vec<_>>>()?
  } else {
    let interleaved = host_interleaved_set(SetId(1), host_drive_li)
      .map_err(|err| Error::Invalid(format!("EC host_interleaved_set failed: {err}")))?;
    interleaved
      .drive_li
      .chunks_exact(set_width)
      .enumerate()
      .map(|(sidx, chunk)| ErasureSetCfg {
        set_id: SetId(u32::try_from(sidx + 1).unwrap_or(u32::MAX)),
        drive_li: chunk.to_vec(),
      })
      .collect()
  };

  let layout = PersistedEcLayout {
    ec_k,
    ec_m,
    slots: sets
      .iter()
      .flat_map(|s| s.drive_li.iter().map(|d| d.endpoint.as_ref().to_owned()))
      .collect(),
  };
  let layout_key = ObjKey::parse("sys/node/pool_layout")
    .map_err(|err| Error::Server(format!("invalid pool_layout key: {err}")))?;
  match primary.get(&layout_key).await {
    Ok(obj) => {
      let stored: PersistedEcLayout = sonic_rs::from_slice(&obj.data)
        .map_err(|err| Error::Server(format!("corrupt sys/node/pool_layout: {err}")))?;
      if stored != layout {
        return Err(Error::Invalid(format!(
          "persisted EC pool layout mismatch: stored ({}+{}, slots={:?}) != configured ({}+{}, slots={:?})",
          stored.ec_k, stored.ec_m, stored.slots, layout.ec_k, layout.ec_m, layout.slots
        )));
      }
    }
    Err(ObjErr::NotFound) => {
      let encoded = sonic_rs::to_vec(&layout)
        .map_err(|err| Error::Server(format!("encode pool_layout failed: {err}")))?;
      primary
        .put(&layout_key, &encoded, PutCond::if_absent())
        .await
        .map_err(|err| Error::Server(format!("persist pool_layout failed: {err}")))?;
    }
    Err(err) => return Err(Error::Server(format!("read pool_layout failed: {err}"))),
  }

  let mut profile = single_drive_profile(u32::from(ec_k.max(1)) * 4096);
  profile.data_cnt = ec_k;
  profile.parity_cnt = ec_m;
  let pool_cfg = PoolCfg::new(PoolId(1), profile, 100, sets);
  PoolCluster::open(primary, ClusterCfg::default(), vec![pool_cfg])
    .await
    .map_err(|err| Error::Invalid(format!("PoolCluster open failed: {err}")))
}

#[cfg(feature = "role-obj")]
async fn ensure_no_persisted_ec_pool(primary: &LocalDiskObj) -> Result<()> {
  let layout_key = ObjKey::parse("sys/node/pool_layout")
    .map_err(|err| Error::Server(format!("invalid pool_layout key: {err}")))?;
  match primary.get(&layout_key).await {
    Ok(_) => Err(Error::Invalid(String::from(
      "persisted EC pool_layout exists on drive, refusing non-EC startup",
    ))),
    Err(ObjErr::NotFound) => Ok(()),
    Err(err) => Err(Error::Server(format!("read pool_layout failed: {err}"))),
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
fn requires_obj_backend(cfg: &DaemonCfg, roles: ResolvedRoles) -> bool {
  roles.kv || roles.s3 || roles.compact || (roles.mail && cfg.conf_dir.join("mail.nt").exists())
}

/// Opens per-core local `DiskObjStore` / `PoolCluster` (or connects remote `PeerObjClient`) (`P02` + `IF126` + `IF131`).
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
  let mut handles = Vec::new();
  if roles.obj {
    #[cfg(feature = "role-obj")]
    {
      let ec_cfg = cfg.node.nvme_li.first().filter(|d| d.ec_m > 0).map(|d| (d.ec_k, d.ec_m));
      if let Some(raw_specs) = resolve_raw_drive_specs(cfg)? {
        let drive_cnt = raw_specs.len();
        if core_idx == 0 {
          let mut drive_li = Vec::with_capacity(drive_cnt);
          for RawDriveSpec { meta_dir, dev_path } in raw_specs {
            let disk = if is_raw_dev_path(&dev_path) {
              DiskObjStore::open_raw(DiskCfg::new(meta_dir), &dev_path).await
            } else {
              DiskObjStore::open(DiskCfg::new(meta_dir)).await
            }
            .map_err(|err| Error::Server(format!("DiskObjStore raw open `{}` failed: {err}", dev_path.display())))?;
            drive_li.push(LocalDiskObj(Rc::new(disk)));
          }
          let primary = drive_li.first().cloned().ok_or_else(|| Error::Invalid(String::from("role-obj requires at least one drive")))?;
          let store = if let Some((ec_k, ec_m)) = ec_cfg {
            NodeObjStore::Pool(open_persisted_ec_pool(cfg, core_idx, &drive_li, ec_k, ec_m).await?)
          } else {
            ensure_no_persisted_ec_pool(&primary).await?;
            NodeObjStore::Local(primary)
          };
          if let Some(peer_base) = cfg.node.peer_listen {
            handles.push(spawn_obj_rpc_server(drive_li, peer_base, core_idx, stop)?);
          }
          return Ok((Some(store), handles));
        }

        let peer_base = cfg.node.peer_listen.ok_or_else(|| {
          Error::Invalid(String::from("multi-core raw block mode requires peer_listen on core 0"))
        })?;
        let local_obj_addr = connect_local_service_addr(peer_base, 1);
        let drive_id = u16::try_from(core_idx % drive_cnt.max(1)).unwrap_or(0);
        let client = connect_peer_obj_drive(local_obj_addr, drive_id, core_idx, Some(stop), true).await?;
        return Ok((Some(NodeObjStore::Remote(Rc::new(client))), handles));
      }

      // Directory mode: mount multi-drive Option A server on core 0 (`nvme_li.len() > 1` or EC),
      // and per-core `obj-core-{core_idx}` drives cleanly without lock conflicts (`IF131` + `IF135`).
      if core_idx == 0 && cfg.node.nvme_li.len() > 1 {
        let mut drive_li = Vec::with_capacity(cfg.node.nvme_li.len());
        for (idx, nvme) in cfg.node.nvme_li.iter().enumerate() {
          let dir = if idx == 0 {
            nvme.path.join("obj-core-0")
          } else {
            nvme.path.join(format!("obj-core-0-d{idx}"))
          };
          let disk = DiskObjStore::open(DiskCfg::new(dir))
            .await
            .map_err(|err| Error::Server(format!("DiskObjStore open failed: {err}")))?;
          drive_li.push(LocalDiskObj(Rc::new(disk)));
        }
        let primary = drive_li[0].clone();
        let store = if let Some((ec_k, ec_m)) = ec_cfg {
          NodeObjStore::Pool(open_persisted_ec_pool(cfg, core_idx, &drive_li, ec_k, ec_m).await?)
        } else {
          ensure_no_persisted_ec_pool(&primary).await?;
          NodeObjStore::Local(primary)
        };
        if let Some(peer_base) = cfg.node.peer_listen {
          handles.push(spawn_obj_rpc_server(drive_li, peer_base, core_idx, stop)?);
        }
        return Ok((Some(store), handles));
      }

      if core_idx > 0 && ec_cfg.is_some() {
        let peer_base = cfg.node.peer_listen.ok_or_else(|| {
          Error::Invalid(String::from("multi-core EC pool mode requires peer_listen on core 0"))
        })?;
        let local_obj_addr = connect_local_service_addr(peer_base, 1);
        let drive_id = u16::try_from(core_idx % cfg.node.nvme_li.len().max(1)).unwrap_or(0);
        let client = connect_peer_obj_drive(local_obj_addr, drive_id, core_idx, Some(stop), true).await?;
        return Ok((Some(NodeObjStore::Remote(Rc::new(client))), handles));
      }

      let base_dir = cfg
        .node
        .nvme_li
        .get(core_idx % cfg.node.nvme_li.len().max(1))
        .map(|nvme| nvme.path.clone())
        .or_else(|| cfg.engine.data_dir.clone())
        .ok_or_else(|| Error::Invalid(String::from("role-obj requires data_dir or nvme_li")))?;
      let core_dir = base_dir.join(format!("obj-core-{core_idx}"));
      let disk = DiskObjStore::open(DiskCfg::new(core_dir))
        .await
        .map_err(|err| Error::Server(format!("DiskObjStore open failed: {err}")))?;
      let local = LocalDiskObj(Rc::new(disk));
      let store = if let Some((ec_k, ec_m)) = ec_cfg {
        NodeObjStore::Pool(open_persisted_ec_pool(cfg, core_idx, slice::from_ref(&local), ec_k, ec_m).await?)
      } else {
        ensure_no_persisted_ec_pool(&local).await?;
        NodeObjStore::Local(local.clone())
      };
      if core_idx == 0
        && let Some(peer_base) = cfg.node.peer_listen
      {
        handles.push(spawn_obj_rpc_server(vec![local], peer_base, core_idx, stop)?);
      }
      return Ok((Some(store), handles));
    }
    #[cfg(not(feature = "role-obj"))]
    {
      let _ = (cfg, core_idx, stop, &mut handles);
      return Err(Error::Invalid(String::from("role-obj enabled without role-obj compiled")));
    }
  }

  if !cfg.node.obj_peer_li.is_empty() {
    let mut last_err = None;
    for &addr in &cfg.node.obj_peer_li {
      match connect_peer_obj_drive(addr, 0, core_idx, Some(stop), false).await {
        Ok(client) => return Ok((Some(NodeObjStore::Remote(Rc::new(client))), handles)),
        Err(err) => last_err = Some(err),
      }
    }
    return Err(last_err.unwrap_or_else(|| Error::Server(String::from("no reachable obj_peer_li endpoints"))));
  }

  if requires_obj_backend(cfg, roles) {
    return Err(Error::Invalid(String::from(
      "role requires local role-obj or remote obj_peer_li endpoints",
    )));
  }

  let _ = (cfg, core_idx, stop);
  Ok((None, handles))
}
