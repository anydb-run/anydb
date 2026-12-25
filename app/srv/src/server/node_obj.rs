//! Per-core local `DiskObjStore`, Option A multi-drive mounting, persisted `PoolCluster`, and `ObjRpcServer` (`P02` + `IF131` + `IF184` + `IF187`).

#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send"))]
use {
  core::time::Duration,
  std::{net::SocketAddr, rc::Rc, time::Instant},
  anydb_net::Shutdown,
  anydb_obj_server::{ObjPeerConn, PeerObjClient},
  hio::{Either, PlatDriver, current_net_core, select},
  hio_quic_plain::PlainEndpoint,
  hio_rpc::RpcClient,
  super::{bootstrap::ListenerHandle, node::{ephemeral_bind_for, plain_cfg}, obj_adapter::NodeObjStore},
  crate::error::{Error, Result},
};
#[cfg(feature = "role-obj")]
use {
  core::fmt::Write as _,
  std::{net::{IpAddr, Ipv4Addr, Ipv6Addr}, path::PathBuf},
  anydb_obj_disk::{DiskCfg, DiskObjStore, probe_raw_drive_li},
  anydb_obj_pool::{
    ClusterCfg, DriveSpec, ErasureSetCfg, HealthCfg, PoolCfg, PoolCluster, PoolErr,
    host_interleaved_set, single_drive_profile,
  },
  anydb_obj_server::{DescribeDrivesResp, ObjRpcServer, PoolSlotHandle},
  anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond},
  anydb_spi_type::{PoolId, SetId},
  hio::spawn_local,
  hio_rpc::ServerLimits,
  ihash::{HashMap, HashMapExt, HashSet, HashSetExt, hash64},
  serde::{Deserialize, Serialize},
  super::{node::service_peer_addr, obj_adapter::{LocalDiskObj, LocalObjTarget, NodeObjDrive, NodePoolMetaStore}},
  crate::role::is_raw_dev_path,
};
use hio::rt::CoreIoCtxCfg;

use crate::{config::DaemonCfg, role::{DEFAULT_NVME_IO_BUDGET_COST, ResolvedRoles}};

#[cfg(feature = "role-obj")]
const EC_PEER_CONNECT_TIMEOUT: Duration = Duration::from_secs(12);
#[cfg(feature = "role-obj")]
const EC_LOCAL_POOL_WAIT_TIMEOUT: Duration = Duration::from_secs(30);
#[cfg(feature = "role-obj")]
const POOL_LAYOUT_KEY: &str = "sys/node/pool_layout";

#[cfg(feature = "role-obj")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct PersistedEcLayout { ec_k: u8, ec_m: u8, slots: Vec<String> }

#[cfg(feature = "role-obj")]
fn connect_local_service_addr(base: SocketAddr, port_offset: u16) -> SocketAddr {
  let target = service_peer_addr(base, port_offset);
  if !target.ip().is_unspecified() { return target; }
  let loopback = if target.is_ipv4() { IpAddr::V4(Ipv4Addr::LOCALHOST) } else { IpAddr::V6(Ipv6Addr::LOCALHOST) };
  SocketAddr::new(loopback, target.port())
}

#[cfg(feature = "role-obj")]
fn format_vol_endpoint(vol_uuid: [u8; 16]) -> String {
  let mut out = String::with_capacity(36);
  out.push_str("vol#");
  for byte in vol_uuid { let _ = write!(out, "{byte:02x}"); }
  out
}

#[cfg(feature = "role-obj")]
struct RawDriveSpec { meta_dir: PathBuf, dev_path: PathBuf }

#[cfg(feature = "role-obj")]
fn resolve_raw_drive_specs(cfg: &DaemonCfg) -> Result<Option<Vec<RawDriveSpec>>> {
  let raw_li = if cfg.node.nvme_li.is_empty() {
    let probed = probe_raw_drive_li();
    if probed.is_empty() { return Ok(None); }
    probed
  } else if cfg.node.nvme_li.iter().any(|nvme| is_raw_dev_path(&nvme.path)) {
    cfg.node.nvme_li.iter().map(|nvme| nvme.path.clone()).collect()
  } else {
    return Ok(None);
  };
  let data_dir = cfg.engine.data_dir.as_ref().ok_or_else(|| {
    Error::Invalid(String::from("role-obj raw block drives require data_dir for catalog metadata"))
  })?;
  Ok(Some(raw_li.into_iter().enumerate().map(|(id, dev_path)| {
    let name = if id == 0 { String::from("obj-core-0") } else { format!("obj-core-0-d{id}") };
    RawDriveSpec { meta_dir: data_dir.join(name), dev_path }
  }).collect()))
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
      let sum = cfg.node.nvme_li.iter().map(|d| d.io_budget_cost.max(1)).sum::<u64>();
      out.sched_max_cost = if cfg.node.nvme_li.is_empty() { DEFAULT_NVME_IO_BUDGET_COST.saturating_mul(raw_cnt as u64) } else { sum }.max(1);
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
  if cfg.node.nvme_li.first().is_some_and(|d| d.ec_m > 0) {
    out.sched_max_cost = if core_idx == 0 {
      cfg.node.nvme_li.iter().map(|d| d.io_budget_cost.max(1)).sum::<u64>().max(1)
    } else {
      cfg.node.nvme_li[0].io_budget_cost.saturating_div(cores as u64).max(1)
    };
    out.fixed_buf_slots = if core_idx == 0 { 32 * dev_cnt.min(4) } else { 0 };
    return out;
  }
  let drive_idx = core_idx % dev_cnt;
  let sharing = (0..cores).filter(|i| i % dev_cnt == drive_idx).count().max(1);
  out.sched_max_cost = cfg.node.nvme_li[drive_idx].io_budget_cost.saturating_div(sharing as u64).max(1);
  out.fixed_buf_slots = 32;
  out
}

#[cfg(feature = "role-obj")]
fn spawn_obj_rpc_server(
  drive_li: &[LocalDiskObj],
  pool_handle: PoolSlotHandle<LocalObjTarget>,
  peer_base: SocketAddr,
  core_idx: usize,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let addr = service_peer_addr(peer_base, 1);
  let ep = PlainEndpoint::bind(current_net_core(), addr, plain_cfg(core_idx))
    .map_err(|err| Error::Server(format!("obj rpc bind `{addr}` failed: {err}")))?;
  let drive_uuid_li: Vec<(LocalDiskObj, [u8; 16])> = drive_li.iter().map(|d| (d.clone(), d.vol_uuid())).collect();
  let limits = ServerLimits::default().with_max_inflight_streams(4096).with_max_queued_streams(2048);
  let srv = ObjRpcServer::with_limits_multi_pool_handle(ep, drive_uuid_li, pool_handle, limits)
    .map_err(|err| Error::Server(format!("obj rpc server init failed: {err}")))?;
  let task_stop = stop.clone();
  Ok(spawn_local(async move {
    let res = {
      let mut serve = core::pin::pin!(srv.serve());
      match select(task_stop.wait(), &mut serve).await {
        Either::Left(()) => {
          srv.begin_drain();
          serve.await.map_err(|err| Error::Server(format!("obj rpc serve failed: {err}")))?;
          if srv.metrics().inflight_streams > 0 || srv.metrics().queued_streams > 0 {
            let _ = hio_exec::timeout(Duration::from_secs(5), async {
              while srv.metrics().inflight_streams > 0 || srv.metrics().queued_streams > 0 {
                hio_exec::sleep(Duration::from_millis(2)).await;
              }
            }).await;
          } else {
            hio_exec::sleep(Duration::from_millis(15)).await;
          }
          Ok(())
        }
        Either::Right(Ok(())) => Ok(()),
        Either::Right(Err(err)) => Err(Error::Server(format!("obj rpc serve failed: {err}"))),
      }
    };
    drop(srv);
    hio::yield_now().await;
    res
  }))
}

#[cfg(feature = "role-obj")]
async fn teardown_listeners(stop: &Shutdown, handle_li: Vec<ListenerHandle>) {
  stop.trigger();
  for mut h in handle_li { if hio_exec::timeout(Duration::from_millis(500), &mut h).await.is_err() { h.abort(); } }
  hio::yield_now().await;
}

#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send"))]
async fn sleep_stop(stop: Option<&Shutdown>, dur: Duration) -> bool {
  match stop {
    Some(s) => matches!(select(s.wait(), hio_exec::sleep(dur)).await, Either::Left(())),
    None => { hio_exec::sleep(dur).await; false }
  }
}

#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send"))]
async fn connect_peer_obj_rpc(
  addr: SocketAddr,
  core_idx: usize,
  stop: Option<&Shutdown>,
  retry_budget: Option<Duration>,
) -> Result<Rc<ObjPeerConn<PlatDriver>>> {
  let ep_cfg = plain_cfg(core_idx).with_handshake_timeout(Duration::from_millis(1_500));
  let ep = Rc::new(PlainEndpoint::bind(current_net_core(), ephemeral_bind_for(addr), ep_cfg)
    .map_err(|err| Error::Server(format!("obj client bind failed: {err}")))?);
  let deadline = retry_budget.map(|d| Instant::now() + d);
  let mut last_err: String;
  loop {
    let conn_fut = async {
      match deadline {
        Some(dl) => {
          let cap = dl.saturating_duration_since(Instant::now()).min(Duration::from_millis(2_000)).max(Duration::from_millis(1));
          match hio_exec::timeout(cap, ep.connect(addr)).await {
            Ok(res) => res.map_err(|e| e.to_string()),
            Err(_) => Err(String::from("connect attempt timeout")),
          }
        }
        None => ep.connect(addr).await.map_err(|e| e.to_string()),
      }
    };
    let res = match stop {
      Some(s) => match select(s.wait(), conn_fut).await {
        Either::Left(()) => return Err(Error::Server(String::from("obj client connect aborted on stop"))),
        Either::Right(r) => r,
      },
      None => conn_fut.await,
    };
    match res {
      Ok(conn) => return Ok(Rc::new(ObjPeerConn::new(ep, addr, RpcClient::new(conn)))),
      Err(err) => {
        last_err = err;
        let Some(dl) = deadline else { break };
        if Instant::now() >= dl { break; }
        let pause = Duration::from_millis(30).min(dl.saturating_duration_since(Instant::now()));
        if sleep_stop(stop, pause).await {
          return Err(Error::Server(String::from("obj client connect aborted on stop")));
        }
      }
    }
  }
  Err(Error::Server(format!("obj peer connect `{addr}` failed: {last_err}")))
}

#[cfg(feature = "role-obj")]
async fn connect_and_describe_peer(
  addr: SocketAddr,
  core_idx: usize,
  stop: &Shutdown,
  deadline: Instant,
) -> Result<(Rc<ObjPeerConn<PlatDriver>>, DescribeDrivesResp)> {
  let mut last_err = None;
  loop {
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() { break; }
    let peer_conn = connect_peer_obj_rpc(addr, core_idx, Some(stop), Some(rem)).await?;
    let probe: PeerObjClient<PlatDriver> =
      PeerObjClient::remote_reconnect(Rc::clone(&peer_conn), 0, Duration::from_secs(2));
    match select(stop.wait(), probe.describe_drives()).await {
      Either::Left(()) => return Err(Error::Server(String::from("obj peer describe aborted on stop"))),
      Either::Right(Ok(resp)) => return Ok((peer_conn, resp)),
      Either::Right(Err(err)) => last_err = Some(err.to_string()),
    }
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() { break; }
    if sleep_stop(Some(stop), Duration::from_millis(30).min(rem)).await {
      return Err(Error::Server(String::from("obj peer connect aborted on stop")));
    }
  }
  Err(Error::Server(format!("obj peer `{addr}` cold-start describe failed: {}", last_err.unwrap_or_else(|| String::from("timeout")))))
}

#[cfg(feature = "role-obj")]
async fn connect_local_ec_pool_client(
  addr: SocketAddr,
  core_idx: usize,
  stop: &Shutdown,
  wait_pool_ready: bool,
) -> Result<PeerObjClient<PlatDriver>> {
  let deadline = Instant::now() + EC_LOCAL_POOL_WAIT_TIMEOUT;
  let (mut client, mut last_err) = (None, None);
  while let Some(rem) = deadline.checked_duration_since(Instant::now()).filter(|d| !d.is_zero()) {
    let cli = match client.take() {
      Some(cli) => Some(cli),
      None => match connect_peer_obj_rpc(addr, core_idx, Some(stop), Some(rem)).await {
        Ok(conn) => {
          let cli = PeerObjClient::remote_pool_reconnect(conn, Duration::from_secs(5));
          if !wait_pool_ready { return Ok(cli); }
          Some(cli)
        }
        Err(err) if stop.hit() => return Err(err),
        Err(err) => { last_err = Some(err.to_string()); None }
      },
    };
    if let Some(cli) = cli {
      let rem = deadline.saturating_duration_since(Instant::now());
      if rem.is_zero() { break; }
      match select(stop.wait(), hio_exec::timeout(rem, cli.describe_drives())).await {
        Either::Left(()) => return Err(Error::Server(String::from("local ec pool wait aborted on stop"))),
        Either::Right(Ok(Ok(resp))) if resp.pool_ready => return Ok(cli),
        Either::Right(Ok(Ok(_))) => client = Some(cli),
        Either::Right(Ok(Err(err))) => last_err = Some(err.to_string()),
        Either::Right(Err(_)) => break,
      }
    }
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() { break; }
    if sleep_stop(Some(stop), Duration::from_millis(100).min(rem)).await {
      return Err(Error::Server(String::from("local ec pool wait aborted on stop")));
    }
  }
  Err(Error::Server(last_err.map_or_else(
    || format!("timed out waiting for core 0 EC pool readiness at `{addr}`"),
    |err| format!("local ec pool readiness probe failed at `{addr}`: {err}"),
  )))
}

#[cfg(feature = "role-obj")]
fn register_drive_uuid(seen: &mut HashSet<[u8; 16]>, uuid: [u8; 16], label: &str) -> Result<String> {
  if uuid == [0; 16] { return Err(Error::Invalid(format!("drive `{label}` reported uninitialized zero vol_uuid"))); }
  if !seen.insert(uuid) { return Err(Error::Invalid(format!("duplicate volume `{}` mounted at `{label}`", format_vol_endpoint(uuid)))); }
  Ok(format_vol_endpoint(uuid))
}

#[cfg(feature = "role-obj")]
fn build_initial_ec_sets(
  host_drive_li: Vec<Vec<DriveSpec<NodeObjDrive>>>,
  ec_k: u8,
  ec_m: u8,
) -> Result<Vec<ErasureSetCfg<NodeObjDrive>>> {
  let set_width = usize::from(ec_k) + usize::from(ec_m);
  let total_drives: usize = host_drive_li.iter().map(Vec::len).sum();
  if total_drives < set_width || !total_drives.is_multiple_of(set_width) {
    return Err(Error::Invalid(format!(
      "EC profile ({ec_k}+{ec_m}={set_width} drives/set) mismatches mounted cluster drive count {total_drives}"
    )));
  }
  if host_drive_li.len() == 1 {
    let set = host_interleaved_set(SetId(1), host_drive_li)
      .map_err(|err| Error::Invalid(format!("EC host_interleaved_set failed: {err}")))?;
    return Ok(vec![set]);
  }
  let per_host = host_drive_li[0].len();
  if set_width.is_multiple_of(per_host) {
    if host_drive_li.iter().any(|h| h.len() != per_host) {
      return Err(Error::Invalid(format!("remote host drive count mismatch against local drive count {per_host}")));
    }
    let hosts_per_set = (set_width / per_host).max(1);
    if !host_drive_li.len().is_multiple_of(hosts_per_set) {
      return Err(Error::Invalid(format!("cluster host count {} is not divisible by {hosts_per_set} hosts/set", host_drive_li.len())));
    }
    host_drive_li
      .chunks_exact(hosts_per_set)
      .enumerate()
      .map(|(sidx, chunk)| {
        let sid = SetId(u32::try_from(sidx + 1).unwrap_or(u32::MAX));
        host_interleaved_set(sid, chunk.to_vec())
          .map_err(|err| Error::Invalid(format!("EC host_interleaved_set `{}` failed: {err}", sid.0)))
      })
      .collect()
  } else {
    let interleaved = host_interleaved_set(SetId(1), host_drive_li)
      .map_err(|err| Error::Invalid(format!("EC host_interleaved_set failed: {err}")))?;
    Ok(interleaved.drive_li.chunks_exact(set_width).enumerate().map(|(sidx, chunk)| ErasureSetCfg {
      set_id: SetId(u32::try_from(sidx + 1).unwrap_or(u32::MAX)),
      drive_li: chunk.to_vec(),
    }).collect())
  }
}

#[cfg(feature = "role-obj")]
async fn gather_cluster_ec_drives(
  cfg: &DaemonCfg,
  core_idx: usize,
  local_drives: &[LocalDiskObj],
  stop: &Shutdown,
) -> Result<Vec<Vec<DriveSpec<NodeObjDrive>>>> {
  let self_obj_addr = cfg.node.peer_listen.map(|b| service_peer_addr(b, 1));
  let mut host_addr_li = cfg.node.obj_peer_li.clone();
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

  let mut seen_uuid = HashSet::new();
  let mut local_specs = Vec::with_capacity(local_drives.len());
  for (idx, d) in local_drives.iter().enumerate() {
    let ep = register_drive_uuid(&mut seen_uuid, d.vol_uuid(), &format!("local-d{idx}"))?;
    local_specs.push(DriveSpec::new(ep, NodeObjDrive::Local(d.clone())));
  }
  if single_local {
    return Ok(vec![local_specs]);
  }

  let remote_addrs: Vec<SocketAddr> = host_addr_li.iter().copied().filter(|&a| self_obj_addr != Some(a)).collect();
  let connect_stop = stop.child();
  let deadline = Instant::now() + EC_PEER_CONNECT_TIMEOUT;
  let peer_tasks: Vec<_> = remote_addrs.iter().map(|&addr| {
    let task_stop = connect_stop.clone();
    spawn_local(async move {
      let res = connect_and_describe_peer(addr, core_idx, &task_stop, deadline).await;
      if res.is_err() { task_stop.trigger(); }
      (addr, res)
    })
  }).collect();

  let mut remote_map = HashMap::with_capacity(remote_addrs.len());
  let mut first_err = None;
  for task in peer_tasks {
    match task.await {
      Ok((addr, Ok(info))) => { remote_map.insert(addr, info); }
      Ok((_, Err(err))) => { first_err.get_or_insert(err); }
      Err(err) => { first_err.get_or_insert_with(|| Error::Server(format!("obj peer connect task failed: {err}"))); }
    }
  }
  if let Some(err) = first_err { return Err(err); }

  let mut host_drive_li = Vec::with_capacity(host_addr_li.len() + 1);
  let mut local_slot = Some(local_specs);
  for &peer_addr in &host_addr_li {
    if self_obj_addr == Some(peer_addr) {
      if let Some(specs) = local_slot.take() { host_drive_li.push(specs); }
      continue;
    }
    let Some((peer_conn, desc)) = remote_map.remove(&peer_addr) else {
      return Err(Error::Server(format!("missing peer drive response from `{peer_addr}`")));
    };
    if desc.drive_li.is_empty() {
      return Err(Error::Invalid(format!("peer `{peer_addr}` reported zero drives")));
    }
    let mut remote_specs = Vec::with_capacity(desc.drive_li.len());
    for info in desc.drive_li {
      let ep = register_drive_uuid(&mut seen_uuid, info.vol_uuid, &format!("peer#{peer_addr}-d{}", info.drive_id))?;
      let cli = PeerObjClient::remote_reconnect(Rc::clone(&peer_conn), info.drive_id, Duration::from_secs(5));
      remote_specs.push(DriveSpec::new(ep, NodeObjDrive::Remote(Rc::new(cli))));
    }
    host_drive_li.push(remote_specs);
  }
  if let Some(specs) = local_slot.take() { host_drive_li.insert(0, specs); }
  if host_drive_li.len() > 1 {
    host_drive_li.sort_by(|a, b| a.iter().map(|d| d.endpoint.as_ref()).min().cmp(&b.iter().map(|d| d.endpoint.as_ref()).min()));
  }
  Ok(host_drive_li)
}

#[cfg(feature = "role-obj")]
fn restore_ec_sets(
  stored: &PersistedEcLayout,
  host_drive_li: Vec<Vec<DriveSpec<NodeObjDrive>>>,
  ec_k: u8,
  ec_m: u8,
) -> Result<Vec<ErasureSetCfg<NodeObjDrive>>> {
  let set_width = usize::from(ec_k) + usize::from(ec_m);
  let total_drives: usize = host_drive_li.iter().map(Vec::len).sum();
  if stored.ec_k != ec_k || stored.ec_m != ec_m || stored.slots.len() != total_drives {
    return Err(Error::Invalid(format!(
      "persisted EC pool layout mismatch: stored ({}+{}, slots={}) != configured ({}+{}, drives={total_drives})",
      stored.ec_k, stored.ec_m, stored.slots.len(), ec_k, ec_m
    )));
  }
  if total_drives < set_width || !total_drives.is_multiple_of(set_width) {
    return Err(Error::Invalid(format!(
      "EC profile ({ec_k}+{ec_m}={set_width} drives/set) mismatches mounted cluster drive count {total_drives}"
    )));
  }
  let mut drive_map: HashMap<String, NodeObjDrive> = HashMap::with_capacity(total_drives);
  for host in host_drive_li {
    for spec in host { drive_map.insert(spec.endpoint.as_ref().to_owned(), spec.store); }
  }
  let mut ordered_li = Vec::with_capacity(stored.slots.len());
  for slot_ep in &stored.slots {
    let Some(store) = drive_map.remove(slot_ep.as_str()) else {
      return Err(Error::Invalid(format!(
        "persisted EC pool layout mismatch: slot `{slot_ep}` missing or duplicated among mounted volumes"
      )));
    };
    ordered_li.push(DriveSpec::new(slot_ep.as_str(), store));
  }
  Ok(ordered_li.chunks_exact(set_width).enumerate().map(|(sidx, chunk)| ErasureSetCfg {
    set_id: SetId(u32::try_from(sidx + 1).unwrap_or(u32::MAX)),
    drive_li: chunk.to_vec(),
  }).collect())
}

#[cfg(feature = "role-obj")]
fn derive_meta_writer_id(cfg: &DaemonCfg, primary: &LocalDiskObj) -> u64 {
  let vol_hash = hash64(&primary.vol_uuid());
  if let Some(node_id) = cfg.engine.node_id.filter(|&id| id != 0) {
    return (u64::from(node_id) << 32) | u64::from((vol_hash as u32).max(1));
  }
  vol_hash.max(1)
}

#[cfg(feature = "role-obj")]
fn is_transient_cold_start_err(err: &ObjErr) -> bool {
  matches!(err, ObjErr::AlreadyExists | ObjErr::VersionConflict { .. })
    || matches!(err, ObjErr::Backend(msg) if msg.contains("unresolved prepare") || msg.contains("wal quorum") || msg.contains("wal prepared slot"))
}

#[cfg(feature = "role-obj")]
async fn cold_start_backoff(writer_id: u64, attempt: usize, stop: &Shutdown) -> Result<()> {
  let spread = ((writer_id >> 32).wrapping_mul(17).wrapping_add(writer_id)) % 23;
  let jitter = spread + (attempt as u64) * 7 + 3;
  if sleep_stop(Some(stop), Duration::from_millis(jitter)).await {
    return Err(Error::Server(String::from("obj pool startup aborted on stop")));
  }
  Ok(())
}

#[cfg(feature = "role-obj")]
fn decode_and_restore_layout(
  raw: &[u8],
  host_drive_li: Vec<Vec<DriveSpec<NodeObjDrive>>>,
  ec_k: u8,
  ec_m: u8,
) -> Result<Vec<ErasureSetCfg<NodeObjDrive>>> {
  let stored: PersistedEcLayout = sonic_rs::from_slice(raw)
    .map_err(|err| Error::Server(format!("corrupt {POOL_LAYOUT_KEY}: {err}")))?;
  restore_ec_sets(&stored, host_drive_li, ec_k, ec_m)
}

#[cfg(feature = "role-obj")]
async fn resolve_or_persist_ec_layout(
  meta_store: &NodePoolMetaStore,
  local_drives: &[LocalDiskObj],
  host_drive_li: Vec<Vec<DriveSpec<NodeObjDrive>>>,
  ec: (u8, u8),
  writer_id: u64,
  stop: &Shutdown,
) -> Result<Vec<ErasureSetCfg<NodeObjDrive>>> {
  let (ec_k, ec_m) = ec;
  let layout_key = ObjKey::parse(POOL_LAYOUT_KEY)
    .map_err(|err| Error::Server(format!("invalid pool_layout key: {err}")))?;
  let is_multi_host = host_drive_li.len() > 1;
  const MAX_LAYOUT_ATTEMPTS: usize = 12;

  for attempt in 0..MAX_LAYOUT_ATTEMPTS {
    if stop.hit() {
      return Err(Error::Server(String::from("obj pool startup aborted on stop")));
    }
    match meta_store.get(&layout_key).await {
      Ok(obj) => return decode_and_restore_layout(&obj.data, host_drive_li, ec_k, ec_m),
      Err(ObjErr::NotFound) => {
        if !is_multi_host {
          for (idx, sec) in local_drives.iter().enumerate().skip(1) {
            if sec.get(&layout_key).await.is_ok() {
              return Err(Error::Invalid(format!(
                "persisted EC pool layout mismatch: primary drive lacks {POOL_LAYOUT_KEY} present on local drive {idx}"
              )));
            }
          }
        }
        let initial_sets = build_initial_ec_sets(host_drive_li.clone(), ec_k, ec_m)?;
        let slots = initial_sets.iter().flat_map(|s| s.drive_li.iter().map(|d| d.endpoint.as_ref().to_owned())).collect();
        let encoded = sonic_rs::to_vec(&PersistedEcLayout { ec_k, ec_m, slots })
          .map_err(|err| Error::Server(format!("encode pool_layout failed: {err}")))?;
        match meta_store.put(&layout_key, &encoded, PutCond::if_absent()).await {
          Ok(_) => return Ok(initial_sets),
          Err(ref err) if is_transient_cold_start_err(err) => match meta_store.get(&layout_key).await {
            Ok(obj) => return decode_and_restore_layout(&obj.data, host_drive_li, ec_k, ec_m),
            Err(ref rerr)
              if (matches!(rerr, ObjErr::NotFound) || is_transient_cold_start_err(rerr))
                && attempt + 1 < MAX_LAYOUT_ATTEMPTS => cold_start_backoff(writer_id, attempt, stop).await?,
            Err(err) => return Err(Error::Server(format!("read pool_layout failed: {err}"))),
          },
          Err(err) => return Err(Error::Server(format!("persist pool_layout failed: {err}"))),
        }
      }
      Err(ref err) if is_transient_cold_start_err(err) && attempt + 1 < MAX_LAYOUT_ATTEMPTS => {
        cold_start_backoff(writer_id, attempt, stop).await?;
      }
      Err(err) => return Err(Error::Server(format!("read pool_layout failed: {err}"))),
    }
  }
  Err(Error::Server(String::from("persist pool_layout failed after concurrent retries")))
}

#[cfg(feature = "role-obj")]
async fn open_persisted_ec_pool(
  cfg: &DaemonCfg,
  core_idx: usize,
  local_drives: &[LocalDiskObj],
  ec_k: u8,
  ec_m: u8,
  stop: &Shutdown,
) -> Result<PoolCluster<NodeObjDrive, NodePoolMetaStore>> {
  let primary = local_drives
    .first()
    .cloned()
    .ok_or_else(|| Error::Invalid(String::from("EC pool requires at least one primary drive")))?;
  let host_drive_li = gather_cluster_ec_drives(cfg, core_idx, local_drives, stop).await?;
  let writer_id = derive_meta_writer_id(cfg, &primary);
  let meta_store = if host_drive_li.len() > 1 {
    NodePoolMetaStore::replicated_from_hosts(&host_drive_li, writer_id)
      .map_err(|err| Error::Invalid(format!("init replicated pool metadata failed: {err}")))?
  } else {
    NodePoolMetaStore::Single(primary)
  };
  let sets = resolve_or_persist_ec_layout(&meta_store, local_drives, host_drive_li, (ec_k, ec_m), writer_id, stop).await?;
  let mut profile = single_drive_profile(u32::from(ec_k.max(1)) * 4096);
  profile.data_cnt = ec_k;
  profile.parity_cnt = ec_m;
  let pool_cfg = PoolCfg::new(PoolId(1), profile, 100, sets);

  const MAX_OPEN_ATTEMPTS: usize = 12;
  for attempt in 0..MAX_OPEN_ATTEMPTS {
    if stop.hit() { return Err(Error::Server(String::from("obj pool startup aborted on stop"))); }
    let cluster_cfg = ClusterCfg {
      health: HealthCfg {
        slow_threshold: Duration::from_millis(500),
        degraded_threshold: 2,
        trip_threshold: 3,
        cooldown: Duration::from_secs(5),
      },
      ..ClusterCfg::default()
    };
    match PoolCluster::open(meta_store.clone(), cluster_cfg, vec![pool_cfg.clone()]).await {
      Ok(cluster) => return Ok(cluster),
      Err(PoolErr::StaleTicket) if attempt + 1 < MAX_OPEN_ATTEMPTS => cold_start_backoff(writer_id, attempt, stop).await?,
      Err(PoolErr::Obj(ref oerr)) if is_transient_cold_start_err(oerr) && attempt + 1 < MAX_OPEN_ATTEMPTS => {
        cold_start_backoff(writer_id, attempt, stop).await?;
      }
      Err(err) => return Err(Error::Invalid(format!("PoolCluster open failed: {err}"))),
    }
  }
  Err(Error::Invalid(String::from("PoolCluster open failed after concurrent retries")))
}

#[cfg(feature = "role-obj")]
async fn ensure_no_persisted_ec_pool(primary: &LocalDiskObj) -> Result<()> {
  for raw in [POOL_LAYOUT_KEY, "m/sys/node/pool_layout"] {
    let layout_key = ObjKey::parse(raw).map_err(|err| Error::Server(format!("invalid pool_layout key: {err}")))?;
    match primary.get(&layout_key).await {
      Ok(_) => return Err(Error::Invalid(String::from("persisted EC pool_layout exists on drive, refusing non-EC startup"))),
      Err(ObjErr::NotFound) => {}
      Err(err) => return Err(Error::Server(format!("read pool_layout failed: {err}"))),
    }
  }
  Ok(())
}

#[cfg(feature = "role-obj")]
async fn open_core0_drive_li(cfg: &DaemonCfg, raw_specs: Option<Vec<RawDriveSpec>>) -> Result<Vec<LocalDiskObj>> {
  if let Some(specs) = raw_specs {
    let mut drive_li = Vec::with_capacity(specs.len());
    for RawDriveSpec { meta_dir, dev_path } in specs {
      let disk = if is_raw_dev_path(&dev_path) {
        DiskObjStore::open_raw(DiskCfg::new(meta_dir), &dev_path).await
      } else {
        DiskObjStore::open(DiskCfg::new(meta_dir)).await
      }
      .map_err(|err| Error::Server(format!("DiskObjStore raw open `{}` failed: {err}", dev_path.display())))?;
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
      let name = if dup_idx == 0 { String::from("obj-core-0") } else { format!("obj-core-0-d{dup_idx}") };
      let disk = DiskObjStore::open(DiskCfg::new(nvme.path.join(name)))
        .await
        .map_err(|err| Error::Server(format!("DiskObjStore open failed: {err}")))?;
      drive_li.push(LocalDiskObj::new(disk));
    }
    return Ok(drive_li);
  }
  let base_dir = cfg.node.nvme_li.first().map(|nvme| nvme.path.clone()).or_else(|| cfg.engine.data_dir.clone())
    .ok_or_else(|| Error::Invalid(String::from("role-obj requires data_dir or nvme_li")))?;
  let disk = DiskObjStore::open(DiskCfg::new(base_dir.join("obj-core-0")))
    .await
    .map_err(|err| Error::Server(format!("DiskObjStore open failed: {err}")))?;
  Ok(vec![LocalDiskObj::new(disk)])
}

#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send"))]
fn requires_obj_backend(cfg: &DaemonCfg, roles: ResolvedRoles) -> bool {
  roles.kv || roles.s3 || roles.compact || (roles.mail && cfg.conf_dir.join("mail.nt").exists())
}

/// Opens per-core local `DiskObjStore` / `PoolCluster` (or connects remote `PeerObjClient`) (`P02` + `IF126` + `IF131` + `IF184` + `IF187`).
#[cfg(any(feature = "role-obj", feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-worker", feature = "role-compact", feature = "mail_send"))]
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
      let raw_specs = resolve_raw_drive_specs(cfg)?;
      let is_raw = raw_specs.is_some();

      if core_idx == 0 {
        let drive_li = open_core0_drive_li(cfg, raw_specs).await?;
        let primary = drive_li.first().cloned()
          .ok_or_else(|| Error::Invalid(String::from("role-obj requires at least one drive")))?;

        if let Some((ec_k, ec_m)) = ec_cfg {
          if !cfg.node.obj_peer_li.is_empty() && cfg.node.peer_listen.is_none() {
            return Err(Error::Invalid(String::from("multi-host EC pool mode requires peer_listen on core 0")));
          }
          // Start internal drive RPC server BEFORE connecting peers to eliminate cold-start mutual waiting (IF184).
          let pool_handle = PoolSlotHandle::new();
          let srv_stop = stop.child();
          if let Some(peer_base) = cfg.node.peer_listen {
            handles.push(spawn_obj_rpc_server(&drive_li, pool_handle.clone(), peer_base, core_idx, &srv_stop)?);
          }
          let pool = match open_persisted_ec_pool(cfg, core_idx, &drive_li, ec_k, ec_m, stop).await {
            Ok(pool) if !stop.hit() => pool,
            Ok(_) => { teardown_listeners(&srv_stop, handles).await; return Err(Error::Server(String::from("obj pool startup aborted on stop"))); }
            Err(err) => { teardown_listeners(&srv_stop, handles).await; return Err(err); }
          };
          pool_handle.set_pool(LocalObjTarget::Pool(pool.clone()));
          return Ok((Some(NodeObjStore::Pool(pool)), handles));
        }

        ensure_no_persisted_ec_pool(&primary).await?;
        if let Some(peer_base) = cfg.node.peer_listen {
          let pool_handle = PoolSlotHandle::new();
          pool_handle.set_pool(LocalObjTarget::Local(primary.clone()));
          handles.push(spawn_obj_rpc_server(&drive_li, pool_handle, peer_base, core_idx, stop)?);
        }
        return Ok((Some(NodeObjStore::Local(primary)), handles));
      }

      if ec_cfg.is_some() || is_raw {
        let peer_base = cfg.node.peer_listen.ok_or_else(|| Error::Invalid(String::from("multi-core EC/raw block mode requires peer_listen on core 0")))?;
        let client = connect_local_ec_pool_client(connect_local_service_addr(peer_base, 1), core_idx, stop, ec_cfg.is_some()).await?;
        return Ok((Some(NodeObjStore::Remote(Rc::new(client))), handles));
      }

      let base_dir = cfg.node.nvme_li.get(core_idx % cfg.node.nvme_li.len().max(1)).map(|nvme| nvme.path.clone())
        .or_else(|| cfg.engine.data_dir.clone())
        .ok_or_else(|| Error::Invalid(String::from("role-obj requires data_dir or nvme_li")))?;
      let disk = DiskObjStore::open(DiskCfg::new(base_dir.join(format!("obj-core-{core_idx}")))).await
        .map_err(|err| Error::Server(format!("DiskObjStore open failed: {err}")))?;
      let local = LocalDiskObj::new(disk);
      ensure_no_persisted_ec_pool(&local).await?;
      return Ok((Some(NodeObjStore::Local(local)), handles));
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
      match connect_peer_obj_rpc(addr, core_idx, Some(stop), None).await {
        Ok(peer_conn) => {
          let client = PeerObjClient::remote_pool_reconnect(peer_conn, Duration::from_secs(5));
          return Ok((Some(NodeObjStore::Remote(Rc::new(client))), handles));
        }
        Err(err) => last_err = Some(err),
      }
    }
    return Err(last_err.unwrap_or_else(|| Error::Server(String::from("no reachable obj_peer_li endpoints"))));
  }

  if requires_obj_backend(cfg, roles) {
    return Err(Error::Invalid(String::from("role requires local role-obj or remote obj_peer_li endpoints")));
  }

  let _ = (cfg, core_idx, stop);
  Ok((None, handles))
}
