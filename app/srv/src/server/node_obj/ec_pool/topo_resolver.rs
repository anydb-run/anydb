//! Persisted `PTOP` drive locator resolution and Core 0 background topology sync loop.

use core::{cmp::Reverse, fmt::Display, time::Duration};
use std::{cell::RefCell, net::SocketAddr, path::PathBuf, rc::Rc, time::Instant};

use anydb_net::Shutdown;
use anydb_obj_pool::{
  DriveLocator, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr, PoolResult, TopoDriveDesc,
  TopoPoolDesc, TopoPoolResolver,
};
use anydb_obj_server::{ObjPeerConn, PeerObjClient, RemoteOnly};
use anydb_runtime_meta::ResolvedPeerMtlsCfg;
use anydb_spi_obj::ObjErr;
use anydb_spi_type::{
  MAX_NODE_ENDPOINTS, NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, NodeId,
  PlaneMask as SpiPlaneMask, offset_peer_addr,
};
use hio::PlatDriver;
#[cfg(feature = "quic-mtls")]
use hio::current_net_core;
use hio_exec::{Either, cold_pin, select, spawn_blocking, spawn_local, timeout};
use hio_rpc::{MAX_PATHS, NetClass as RpcNetClass, PathMeta, PlaneMask as RpcPlaneMask};
use ihash::{HashMap, HashMapExt};
use log::warn;

#[cfg(not(feature = "quic-mtls"))]
use super::super::rpc::ec_pool_endpoint_for;
#[cfg(feature = "quic-mtls")]
use super::super::rpc::with_obj_rpc_streams;
use super::{
  super::rpc::{
    PeerConnectSpec, PeerObjRpcConn, PeerRpcSecurity, bulk_meta, cap_bulk_paths_by_family,
    connect_peer_obj_rpc_paths, peer_handshake_timeout, wait::sleep_stop,
  },
  control::validate_drive_path_li,
  layout::{PeerHostGroup, find_static_host_group, peer_host_groups, self_obj_addr_set},
};
#[cfg(feature = "quic-mtls")]
use crate::server::{
  node::rpc_to_spi_net_class,
  peer_mtls::{DEFAULT_PEER_ALPN, PeerClientDialer, PeerClientEndpoint, PeerTransportCfg},
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  server::{
    local_stack::open_disk_obj,
    node::spi_to_rpc_net_class,
    obj_adapter::{LocalDiskObj, NodeObjDrive, NodePoolMetaStore},
  },
};

pub(super) const EC_DRIVE_RPC_TIMEOUT: Duration = Duration::from_secs(6);
pub(super) const CORE0_TOPO_SYNC_INTERVAL: Duration = Duration::from_millis(500);

pub(super) fn node_id_label(cfg: &DaemonCfg) -> Box<str> {
  cfg
    .engine
    .shared
    .node_id
    .filter(|&id| id != 0)
    .map_or_else(|| Box::from(""), |id| Box::from(id.to_string()))
}

pub(super) fn self_advertised_obj_addr(
  host_addr_li: &[SocketAddr],
  self_obj_addr_li: &[SocketAddr],
) -> Option<SocketAddr> {
  self_obj_addr_li
    .iter()
    .copied()
    .find(|a| host_addr_li.contains(a))
    .or_else(|| {
      self_obj_addr_li
        .iter()
        .copied()
        .find(|a| !a.ip().is_unspecified())
    })
}

pub(super) fn allowed_root_li_from_cfg(cfg: &DaemonCfg) -> Vec<PathBuf> {
  let mut root_li: Vec<PathBuf> = Vec::new();
  for p in cfg
    .node
    .nvme_li
    .iter()
    .map(|n| &n.path)
    .chain(cfg.engine.shared.data_dir.iter())
  {
    if !root_li.contains(p) {
      root_li.push(p.clone());
    }
  }
  root_li
}

fn check_public_paths_allowed(
  peer_mtls: Option<&ResolvedPeerMtlsCfg>,
  paths: &[PathMeta],
) -> Result<()> {
  let has_public = paths.iter().any(|p| p.net_class == RpcNetClass::Public);
  #[cfg(not(feature = "quic-mtls"))]
  if peer_mtls.is_some() || has_public {
    return Err(Error::Invalid(String::from(if peer_mtls.is_some() {
      "peer_mtls requires the `quic-mtls` feature"
    } else {
      "NetClass::Public peer endpoints require the `quic-mtls` feature"
    })));
  }
  #[cfg(feature = "quic-mtls")]
  if peer_mtls.is_none() && has_public {
    return Err(Error::Invalid(String::from(
      "NetClass::Public peer endpoints require mTLS credentials",
    )));
  }
  Ok(())
}

pub(super) fn wrap_remote_drive(
  cli: Rc<PeerObjClient<PlatDriver, RemoteOnly, PeerObjRpcConn>>,
) -> NodeObjDrive {
  #[cfg(feature = "quic-mtls")]
  {
    NodeObjDrive::RemotePeer(cli)
  }
  #[cfg(not(feature = "quic-mtls"))]
  {
    NodeObjDrive::Remote(cli)
  }
}

/// Builds a lazily reconnecting multi-path disconnected peer handle from `endpoints`.
pub fn make_disconnected_peer_conn_from_endpoints(
  endpoints: &NodeEndpointSet,
  core_idx: usize,
  peer_mtls: Option<&ResolvedPeerMtlsCfg>,
) -> Result<Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>> {
  let path_metas = ObjPeerConn::<PlatDriver>::path_metas_from_endpoint_set(endpoints)
    .map_err(|err| Error::Invalid(format!("invalid peer BULK endpoint set: {err}")))?;
  let primary_addr = path_metas[0].addr;
  #[cfg(feature = "quic-mtls")]
  {
    let hs = path_metas
      .iter()
      .map(|m| peer_handshake_timeout(m.addr))
      .max()
      .unwrap_or_else(|| peer_handshake_timeout(primary_addr));
    let mut t = with_obj_rpc_streams(PeerTransportCfg::from_resolved(
      core_idx,
      peer_mtls,
      DEFAULT_PEER_ALPN,
    )?);
    t.plain_cfg = t.plain_cfg.with_handshake_timeout(hs);
    let ep_cfg = t.endpoint_cfg.clone().with_handshake_timeout(hs);
    t = t.with_endpoint_cfg(ep_cfg);
    for meta in &path_metas {
      t.wire_mode_for(rpc_to_spi_net_class(meta.net_class), true)?;
    }
    let ep = Rc::new(PeerClientEndpoint::new(current_net_core(), t));
    ObjPeerConn::with_dialer_paths(Rc::new(PeerClientDialer::new(ep, true)), path_metas)
      .map(Rc::new)
      .map_err(|e| Error::Server(format!("init disconnected peer `{primary_addr}`: {e}")))
  }
  #[cfg(not(feature = "quic-mtls"))]
  {
    check_public_paths_allowed(peer_mtls, &path_metas)?;
    let (mut v4, mut v6) = (None, None);
    for meta in &path_metas {
      ec_pool_endpoint_for(meta.addr, core_idx, EC_DRIVE_RPC_TIMEOUT, &mut v4, &mut v6)?;
    }
    let (primary, alt) = if primary_addr.is_ipv6() {
      (v6, v4)
    } else {
      (v4, v6)
    };
    let ep = primary.ok_or_else(|| {
      Error::Server(format!(
        "init disconnected peer `{primary_addr}` missing client endpoint"
      ))
    })?;
    ObjPeerConn::with_endpoints_dual(ep, alt, endpoints)
      .map(Rc::new)
      .map_err(|e| Error::Server(format!("init disconnected peer `{primary_addr}`: {e}")))
  }
}

/// Builds a lazily reconnecting disconnected peer handle for degraded cold start.
pub(super) fn make_disconnected_peer_conn(
  addrs: &[SocketAddr],
  core_idx: usize,
  sec: PeerRpcSecurity<'_>,
) -> Result<Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>> {
  let mut eps = Vec::with_capacity(addrs.len());
  for &addr in addrs {
    let meta = bulk_meta(addr, sec);
    let spi_nc = if meta.net_class == RpcNetClass::Public { SpiNetClass::Public } else { SpiNetClass::Private };
    if !eps.iter().any(|seen: &NodeEndpoint| seen.addr == addr) {
      eps.push(
        NodeEndpoint::new(addr, spi_nc, SpiPlaneMask::BULK, meta.nic_group, 100)
          .map_err(|err| Error::Invalid(format!("invalid peer endpoint `{addr}`: {err}")))?,
      );
    }
    if eps.len() >= MAX_NODE_ENDPOINTS {
      break;
    }
  }
  let set = NodeEndpointSet::new(eps)
    .map_err(|err| Error::Invalid(format!("invalid peer endpoint set `{addrs:?}`: {err}")))?;
  make_disconnected_peer_conn_from_endpoints(&set, core_idx, sec.peer_mtls)
}

fn shifted_bulk_addr(ep: &NodeEndpoint) -> Option<SocketAddr> {
  ep.plane
    .intersects(SpiPlaneMask::DATA | SpiPlaneMask::CONTROL)
    .then(|| offset_peer_addr(ep.addr, 1))
}

fn endpoint_set_matches_bulk_addr(set: &NodeEndpointSet, addr: SocketAddr) -> bool {
  set
    .for_plane(SpiPlaneMask::BULK)
    .any(|ep| ep.addr == addr || shifted_bulk_addr(ep) == Some(addr))
}

fn bulk_paths_from_endpoint_set(set: &NodeEndpointSet, use_offset: bool) -> Vec<PathMeta> {
  let mut metas = Vec::new();
  for ep in set.for_plane(SpiPlaneMask::BULK) {
    let addr = if use_offset { shifted_bulk_addr(ep).unwrap_or(ep.addr) } else { ep.addr };
    if !metas.iter().any(|seen: &PathMeta| seen.addr == addr) {
      metas.push(
        PathMeta::new(addr)
          .with_net_class(spi_to_rpc_net_class(ep.net_class))
          .with_planes(RpcPlaneMask::BULK)
          .with_nic_group(ep.nic_group)
          .with_weight(ep.weight),
      );
    }
  }
  metas.sort_unstable_by_key(|m| (m.net_class == RpcNetClass::Public, Reverse(m.weight), m.addr));
  metas.truncate(MAX_PATHS);
  metas
}

fn push_opt_err(msg: String) -> PoolErr {
  PoolErr::Obj(ObjErr::InvalidArg(msg.into()))
}

fn backend_err(msg: impl Display) -> PoolErr {
  PoolErr::Obj(ObjErr::Backend(msg.to_string().into()))
}

#[derive(Default)]
struct PoolPeerCache {
  conns: HashMap<SocketAddr, Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>>,
  by_node: HashMap<Box<str>, Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>>,
  endpoints: HashMap<Box<str>, NodeEndpointSet>,
  offsets: HashMap<Box<str>, bool>,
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
  topo_ver: u64,
}

impl PoolPeerCache {
  fn find_conn_by_endpoints(
    &self,
    set: &NodeEndpointSet,
  ) -> Option<Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>> {
    set.for_plane(SpiPlaneMask::BULK).find_map(|ep| {
      self
        .conns
        .get(&ep.addr)
        .cloned()
        .or_else(|| shifted_bulk_addr(ep).and_then(|s| self.conns.get(&s).cloned()))
    })
  }

  fn determine_bulk_offset(
    &mut self,
    node_key: &str,
    set: &NodeEndpointSet,
    hint: Option<SocketAddr>,
  ) -> bool {
    if !set
      .for_plane(SpiPlaneMask::BULK)
      .any(|ep| shifted_bulk_addr(ep).is_some())
    {
      return false;
    }
    let exact = hint.is_some_and(|a| {
      set
        .for_plane(SpiPlaneMask::BULK)
        .any(|ep| ep.plane.intersects(SpiPlaneMask::DATA | SpiPlaneMask::CONTROL) && ep.addr == a)
    });
    let shifted = !exact && hint.is_some_and(|a| endpoint_set_matches_bulk_addr(set, a));
    let use_offset = !exact && (shifted || self.offsets.get(node_key).copied().unwrap_or(true));
    if !node_key.is_empty() {
      self.offsets.insert(Box::from(node_key), use_offset);
    }
    use_offset
  }
}

/// Resolves persisted `PTOP` drive locators into live local or remote `NodeObjDrive` handles.
pub struct PoolDriveResolver {
  local_by_uuid: RefCell<HashMap<[u8; 16], LocalDiskObj>>,
  remote_by_uuid: HashMap<[u8; 16], NodeObjDrive>,
  allowed_root_li: Vec<PathBuf>,
  cache: RefCell<PoolPeerCache>,
  self_obj_addrs: Vec<SocketAddr>,
  static_groups: Vec<PeerHostGroup>,
  self_node_id: Box<str>,
  core_idx: usize,
  peer_mtls: Option<ResolvedPeerMtlsCfg>,
  endpoints: Option<NodeEndpointSet>,
  stop: Shutdown,
}

impl PoolDriveResolver {
  /// Builds a drive resolver backed by local disks and pre-connected peer connections.
  pub fn new(
    cfg: &DaemonCfg,
    core_idx: usize,
    local_drives: &[LocalDiskObj],
    peer_conns: &[(SocketAddr, Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>)],
    stop: &Shutdown,
  ) -> Self {
    Self {
      local_by_uuid: RefCell::new(
        local_drives
          .iter()
          .map(|d| (d.vol_uuid(), d.clone()))
          .collect(),
      ),
      remote_by_uuid: HashMap::new(),
      allowed_root_li: allowed_root_li_from_cfg(cfg),
      cache: RefCell::new(PoolPeerCache {
        conns: peer_conns.iter().map(|(a, c)| (*a, Rc::clone(c))).collect(),
        ..PoolPeerCache::default()
      }),
      self_obj_addrs: self_obj_addr_set(cfg),
      static_groups: peer_host_groups(cfg, &[])
        .into_iter()
        .filter(|g| !g.is_self)
        .collect(),
      self_node_id: node_id_label(cfg),
      core_idx,
      peer_mtls: cfg.dir_services.peer_mtls.clone(),
      endpoints: cfg.dir_services.advertise_endpoint_li.clone(),
      stop: stop.clone(),
    }
  }

  /// Registers already-connected remote drives keyed by `vol_uuid` so `PTOP`
  /// resolution reuses live peer links even if a node's `remote_addr` changed.
  pub fn with_remote_drives(
    mut self,
    remote_drives: impl IntoIterator<Item = ([u8; 16], NodeObjDrive)>,
  ) -> Self {
    for (uuid, store) in remote_drives {
      if uuid != [0; 16] && !matches!(store, NodeObjDrive::Local(_)) {
        self.remote_by_uuid.insert(uuid, store);
      }
    }
    self
  }

  /// Registers per-member `NodeEndpointSet` descriptors for multi-path `BULK` resolution.
  pub fn with_peer_endpoint_sets(
    self,
    peer_sets: impl IntoIterator<Item = (NodeId, NodeEndpointSet)>,
  ) -> Self {
    for (nid, set) in peer_sets {
      if nid.0 != 0 {
        self.register_member_endpoint_set(Box::from(nid.0.to_string()), set);
      }
    }
    self
  }

  fn register_member_endpoint_set(&self, node_key: Box<str>, set: NodeEndpointSet) {
    let mut cache = self.cache.borrow_mut();
    cache.endpoints.insert(node_key.clone(), set.clone());
    let Some(conn) = cache
      .by_node
      .get(node_key.as_ref())
      .cloned()
      .or_else(|| cache.find_conn_by_endpoints(&set))
    else {
      return;
    };
    cache.by_node.insert(node_key.clone(), Rc::clone(&conn));
    let use_offset = cache.determine_bulk_offset(node_key.as_ref(), &set, Some(conn.addr()));
    let metas = bulk_paths_from_endpoint_set(&set, use_offset);
    if metas.is_empty() {
      return;
    }
    let can_update = check_public_paths_allowed(self.peer_mtls.as_ref(), &metas).is_ok();
    if can_update {
      let _ = conn.set_path_metas(metas.clone());
    }
    cache.conns.retain(|addr, v| {
      !Rc::ptr_eq(v, &conn)
        || metas
          .iter()
          .any(|m| m.addr == *addr && (can_update || m.net_class != RpcNetClass::Public))
    });
    if can_update {
      for meta in &metas {
        cache.conns.insert(meta.addr, Rc::clone(&conn));
      }
    }
  }

  /// Returns `true` if `loc` refers to a drive owned by the local node across any `BULK` endpoint.
  #[must_use]
  pub fn is_local_owner(&self, loc: &DriveLocator) -> bool {
    if !self.self_node_id.is_empty() && !loc.node_id.is_empty() {
      return loc.node_id == self.self_node_id;
    }
    if loc.remote_addr.is_empty() {
      return loc.node_id.is_empty();
    }
    let Ok(addr) = loc.remote_addr.parse::<SocketAddr>() else {
      return false;
    };
    if addr.ip().is_unspecified() || addr.port() == 0 {
      return false;
    }
    self.self_obj_addrs.contains(&addr)
      || self
        .endpoints
        .as_ref()
        .is_some_and(|eps| endpoint_set_matches_bulk_addr(eps, addr))
      || (!self.self_node_id.is_empty()
        && self
          .cache
          .borrow()
          .endpoints
          .get(self.self_node_id.as_ref())
          .is_some_and(|eps| endpoint_set_matches_bulk_addr(eps, addr)))
  }

  fn resolve_node_and_bulk_paths(
    &self,
    loc: &DriveLocator,
  ) -> PoolResult<(Option<Box<str>>, Vec<PathMeta>)> {
    let parsed_addr = (!loc.remote_addr.is_empty())
      .then(|| loc.remote_addr.parse::<SocketAddr>())
      .transpose()
      .map_err(|err| push_opt_err(format!("invalid remote_addr `{}`: {err}", loc.remote_addr)))?;
    let mut cache = self.cache.borrow_mut();
    let (resolved_node, ep_set) = if !loc.node_id.is_empty() {
      (Some(loc.node_id.clone()), cache.endpoints.get(loc.node_id.as_ref()).cloned())
    } else if let Some(addr) = parsed_addr {
      cache
        .endpoints
        .iter()
        .find(|(_, set)| endpoint_set_matches_bulk_addr(set, addr))
        .map_or((None, None), |(nid, s)| (Some(nid.clone()), Some(s.clone())))
    } else {
      (None, None)
    };
    if let Some(set) = ep_set {
      let use_offset =
        cache.determine_bulk_offset(resolved_node.as_deref().unwrap_or(""), &set, parsed_addr);
      let metas = bulk_paths_from_endpoint_set(&set, use_offset);
      if !metas.is_empty() {
        return Ok((resolved_node, metas));
      }
    }
    drop(cache);
    let sec = PeerRpcSecurity { endpoints: self.endpoints.as_ref(), peer_mtls: self.peer_mtls.as_ref() };
    if let Some(group) = find_static_host_group(&self.static_groups, loc.node_id.as_ref(), parsed_addr)
    {
      let resolved_node = resolved_node.or_else(|| group.node_id.map(|id| Box::from(id.0.to_string())));
      let mut metas = Vec::with_capacity(group.addrs.len() + 1);
      if let Some(addr) = parsed_addr {
        metas.push(bulk_meta(addr, sec));
      }
      for &addr in &group.addrs {
        if !metas.iter().any(|m| m.addr == addr) {
          metas.push(bulk_meta(addr, sec));
        }
      }
      let metas = cap_bulk_paths_by_family(metas);
      if !metas.is_empty() {
        return Ok((resolved_node, metas));
      }
    }
    if let Some(addr) = parsed_addr {
      return Ok((resolved_node, vec![bulk_meta(addr, sec)]));
    }
    Err(push_opt_err(String::from(
      "drive has no resolvable remote BULK endpoints in PTOP",
    )))
  }

  /// Resolves ordered candidate `BULK` path metadata for `loc` using member `NodeEndpointSet`
  /// metadata first and `loc.remote_addr` as fallback.
  pub fn resolve_candidate_bulk_paths(&self, loc: &DriveLocator) -> PoolResult<Vec<PathMeta>> {
    self
      .resolve_node_and_bulk_paths(loc)
      .map(|(_, paths)| paths)
  }

  /// Returns the cached shared `ObjPeerConn` for `node_id`, if any.
  #[must_use]
  pub fn cached_peer_conn(
    &self,
    node_id: NodeId,
  ) -> Option<Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>> {
    (node_id.0 != 0)
      .then(|| node_id.0.to_string())
      .and_then(|key| self.cache.borrow().by_node.get(key.as_str()).cloned())
  }

  /// Returns the cached shared `ObjPeerConn` registered for `addr`, if any.
  #[must_use]
  pub fn cached_peer_conn_for_addr(
    &self,
    addr: SocketAddr,
  ) -> Option<Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>> {
    self.cache.borrow().conns.get(&addr).cloned()
  }

  async fn open_local_by_path(&self, desc: &TopoDriveDesc) -> PoolResult<NodeObjDrive> {
    let raw_path = desc.locator.local_path.to_string();
    let root_li = self.allowed_root_li.clone();
    let canonical = spawn_blocking(move || validate_drive_path_li(&[raw_path], &root_li))
      .await
      .map_err(|err| backend_err(format_args!("drive path check failed: {err}")))?
      .map_err(push_opt_err)?
      .into_iter()
      .next()
      .ok_or_else(|| push_opt_err(String::from("resolved local drive path missing")))?;
    let disk = open_disk_obj(canonical).await.map_err(backend_err)?;
    if desc.locator.vol_uuid != [0; 16] && disk.vol_uuid() != desc.locator.vol_uuid {
      return Err(push_opt_err(format!(
        "drive `{}` vol_uuid mismatch at `{}`",
        desc.endpoint, desc.locator.local_path
      )));
    }
    self
      .local_by_uuid
      .borrow_mut()
      .insert(disk.vol_uuid(), disk.clone());
    Ok(NodeObjDrive::Local(disk))
  }

  fn cache_peer_conn(
    &self,
    node_key: Option<&str>,
    candidate_paths: &[PathMeta],
    conn: &Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>,
  ) {
    let mut cache = self.cache.borrow_mut();
    if let Some(key) = node_key {
      cache.by_node.insert(Box::from(key), Rc::clone(conn));
    }
    cache.conns.retain(|addr, v| {
      !Rc::ptr_eq(v, conn) || candidate_paths.iter().any(|meta| meta.addr == *addr)
    });
    for meta in candidate_paths {
      cache.conns.insert(meta.addr, Rc::clone(conn));
    }
  }

  async fn connect_remote(&self, desc: &TopoDriveDesc) -> PoolResult<NodeObjDrive> {
    let (resolved_node_id, candidate_paths) = self.resolve_node_and_bulk_paths(&desc.locator)?;
    check_public_paths_allowed(self.peer_mtls.as_ref(), &candidate_paths)
      .map_err(|err| push_opt_err(err.to_string()))?;
    let cached = {
      let cache = self.cache.borrow();
      resolved_node_id
        .as_deref()
        .and_then(|key| cache.by_node.get(key).cloned())
        .or_else(|| {
          candidate_paths
            .iter()
            .map(|m| m.addr)
            .chain(desc.locator.remote_addr.parse::<SocketAddr>().ok())
            .find_map(|addr| cache.conns.get(&addr).cloned())
        })
    };
    let peer_conn = if let Some(conn) = cached {
      conn.set_path_metas(candidate_paths.clone()).map_err(backend_err)?;
      conn
    } else {
      let deadline = Instant::now() + EC_DRIVE_RPC_TIMEOUT;
      let handshake_timeout = candidate_paths
        .iter()
        .map(|m| peer_handshake_timeout(m.addr))
        .max()
        .unwrap_or(Duration::ZERO);
      let conn = connect_peer_obj_rpc_paths(PeerConnectSpec {
        paths: &candidate_paths,
        core_idx: self.core_idx,
        peer_mtls: self.peer_mtls.as_ref(),
        stop: Some(&self.stop),
        deadline: Some(deadline),
        handshake_timeout,
        retry_pause: Duration::from_millis(30),
      })
      .await
      .map_err(backend_err)?;
      let rem = deadline.saturating_duration_since(Instant::now());
      let probe = timeout(rem, conn.mounted_drives(Duration::from_secs(2).min(rem)));
      let resp = match select(self.stop.wait(), probe).await {
        Either::Left(()) => return Err(backend_err("stopped")),
        Either::Right(Ok(Ok(resp))) => resp,
        Either::Right(Ok(Err(err))) => return Err(backend_err(err)),
        Either::Right(Err(_)) => {
          return Err(backend_err(format_args!("remote peer `{}` describe timed out", candidate_paths[0].addr)));
        }
      };
      if desc.locator.vol_uuid != [0; 16]
        && !resp.drive_li.iter().any(|info| info.vol_uuid == desc.locator.vol_uuid)
      {
        return Err(push_opt_err(format!(
          "remote peer `{}` missing vol_uuid for `{}`",
          candidate_paths[0].addr, desc.endpoint
        )));
      }
      conn
    };
    self.cache_peer_conn(resolved_node_id.as_deref(), &candidate_paths, &peer_conn);
    let cli = Rc::new(PeerObjClient::remote_conn_reconnect(
      peer_conn,
      desc.locator.vol_uuid,
      EC_DRIVE_RPC_TIMEOUT,
    ));
    Ok(wrap_remote_drive(cli))
  }

  async fn resolve_drive(&self, desc: &TopoDriveDesc) -> PoolResult<NodeObjDrive> {
    if desc.locator.vol_uuid != [0; 16] {
      let u = &desc.locator.vol_uuid;
      if let Some(d) = self
        .local_by_uuid
        .borrow()
        .get(u)
        .cloned()
        .map(NodeObjDrive::Local)
        .or_else(|| self.remote_by_uuid.get(u).cloned())
      {
        return Ok(d);
      }
    }
    if !desc.locator.local_path.is_empty() && self.is_local_owner(&desc.locator) {
      return self.open_local_by_path(desc).await;
    }
    if !desc.locator.remote_addr.is_empty()
      || (!desc.locator.node_id.is_empty() && !self.is_local_owner(&desc.locator))
    {
      return self.connect_remote(desc).await;
    }
    Err(push_opt_err(format!(
      "drive `{}` has no resolvable local_path or remote_addr in PTOP",
      desc.endpoint
    )))
  }

  /// Resolves every erasure set and drive inside `desc` into live [`PoolCfg`] handles.
  pub async fn resolve_pool(
    self: Rc<Self>,
    desc: TopoPoolDesc,
  ) -> PoolResult<PoolCfg<NodeObjDrive>> {
    let mut set_li = Vec::with_capacity(desc.sets.len());
    for set in &desc.sets {
      let mut drive_li = Vec::with_capacity(set.drives.len());
      for drv in &set.drives {
        drive_li.push(DriveSpec {
          endpoint: drv.endpoint.clone(),
          online: drv.online,
          store: self.resolve_drive(drv).await?,
        });
      }
      set_li.push(ErasureSetCfg {
        set_id: set.set_id,
        drive_li,
      });
    }
    Ok(PoolCfg::new(desc.pool_id, desc.profile, desc.weight, set_li).with_tier(desc.tier))
  }

  /// Wraps this resolver into a [`TopoPoolResolver`] callback for [`PoolCluster`].
  pub fn into_pool_resolver(self: &Rc<Self>) -> TopoPoolResolver<NodeObjDrive> {
    let this = Rc::clone(self);
    Rc::new(move |desc| {
      Box::pin({
        let r = Rc::clone(&this);
        async move { r.resolve_pool(desc).await }
      })
    })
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
impl PoolDriveResolver {
  /// Seeds member `NodeEndpointSet` descriptors from an initial `TopoSnapshot`.
  pub fn with_topo_snapshot(self, snap: &anydb_cluster_topo::TopoSnapshot) -> Self {
    self.sync_topo_snapshot(snap);
    self
  }

  /// Updates cached member `NodeEndpointSet` descriptors and active multi-path peer links
  /// from an adopted `TopoSnapshot`.
  pub fn sync_topo_snapshot(&self, snap: &anydb_cluster_topo::TopoSnapshot) {
    {
      let mut cache = self.cache.borrow_mut();
      if snap.ver.0 != 0 && snap.ver.0 < cache.topo_ver {
        return;
      }
      cache.topo_ver = snap.ver.0;
    }
    for member in &snap.member_li {
      if member.id.0 == 0 {
        continue;
      }
      let key: Box<str> = Box::from(member.id.0.to_string());
      if member.state == anydb_spi_cluster::MemberState::Down {
        let mut cache = self.cache.borrow_mut();
        cache.endpoints.remove(key.as_ref());
        cache.offsets.remove(key.as_ref());
        let conn_opt = cache.by_node.remove(key.as_ref()).or_else(|| {
          cache
            .find_conn_by_endpoints(&member.endpoint_li)
            .filter(|c| !cache.by_node.values().any(|active| Rc::ptr_eq(active, c)))
        });
        if let Some(conn) = conn_opt {
          cache.conns.retain(|_, v| !Rc::ptr_eq(v, &conn));
        }
        continue;
      }
      self.register_member_endpoint_set(key, member.endpoint_li.clone());
    }
  }
}

/// Spawns Core 0's periodic topology sync loop against persisted `sys/pool/topo/head`.
pub(super) fn spawn_core0_topo_sync_loop(
  cluster: PoolCluster<NodeObjDrive, NodePoolMetaStore>,
  stop: &Shutdown,
) {
  let task_stop = stop.clone();
  spawn_local(cold_pin(move || async move {
    loop {
      if sleep_stop(Some(&task_stop), CORE0_TOPO_SYNC_INTERVAL).await {
        return;
      }
      if let Err(err) = cluster.sync_persisted_topo_if_configured().await {
        warn!("core0 ec pool topology sync failed; will retry: {err}");
      }
    }
  }));
}
