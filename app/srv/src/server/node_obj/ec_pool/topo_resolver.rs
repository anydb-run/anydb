//! Persisted `PTOP` drive locator resolution and Core 0 background topology sync loop.

use core::time::Duration;
use std::{cell::RefCell, net::SocketAddr, path::PathBuf, rc::Rc, time::Instant};

use anydb_net::Shutdown;
use anydb_obj_pool::{
  DriveLocator, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr, PoolResult, TopoDriveDesc,
  TopoPoolDesc, TopoPoolResolver,
};
use anydb_obj_server::{ObjPeerConn, PeerObjClient, RemoteOnly};
use anydb_runtime_meta::ResolvedPeerMtlsCfg;
use anydb_spi_obj::ObjErr;
use anydb_spi_type::NodeEndpointSet;
use hio::PlatDriver;
#[cfg(feature = "quic-mtls")]
use hio::current_net_core;
use hio_exec::{spawn_blocking, spawn_local};
#[cfg(feature = "quic-mtls")]
use hio_rpc::{PathMeta, PlaneMask};
use ihash::{HashMap, HashMapExt};
use log::warn;

#[cfg(not(feature = "quic-mtls"))]
use super::super::rpc::ec_pool_endpoint_for;
#[cfg(feature = "quic-mtls")]
use super::super::rpc::{peer_handshake_timeout, with_obj_rpc_streams};
use super::{
  super::rpc::{PeerObjRpcConn, PeerRpcSecurity, connect_and_describe_peer, wait::sleep_stop},
  control::validate_drive_path_li,
  layout::self_obj_addrs,
};
#[cfg(feature = "quic-mtls")]
use crate::server::{
  node::{resolve_net_class, spi_to_rpc_net_class},
  peer_mtls::{DEFAULT_PEER_ALPN, PeerClientDialer, PeerClientEndpoint, PeerTransportCfg},
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  server::{
    local_stack::open_disk_obj,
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
    .find(|addr| host_addr_li.contains(addr))
    .or_else(|| {
      self_obj_addr_li
        .iter()
        .copied()
        .find(|addr| !addr.ip().is_unspecified())
    })
}

pub(super) fn allowed_root_li_from_cfg(cfg: &DaemonCfg) -> Vec<PathBuf> {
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

/// Builds a lazily reconnecting disconnected peer handle for degraded cold start.
pub(super) fn make_disconnected_peer_conn(
  addr: SocketAddr,
  core_idx: usize,
  sec: PeerRpcSecurity<'_>,
) -> Result<Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>> {
  #[cfg(feature = "quic-mtls")]
  {
    let effective_timeout = peer_handshake_timeout(addr);
    let mut transport = with_obj_rpc_streams(PeerTransportCfg::from_resolved(
      core_idx,
      sec.peer_mtls,
      DEFAULT_PEER_ALPN,
    )?);
    transport.plain_cfg = transport
      .plain_cfg
      .with_handshake_timeout(effective_timeout);
    let ep_cfg = transport
      .endpoint_cfg
      .clone()
      .with_handshake_timeout(effective_timeout);
    transport = transport.with_endpoint_cfg(ep_cfg);
    let net_class = resolve_net_class(addr, sec.endpoints, 1);
    transport.wire_mode_for(net_class, true)?;
    let ep = Rc::new(PeerClientEndpoint::new(current_net_core(), transport));
    let dialer = Rc::new(PeerClientDialer::new(ep, true));
    let meta = PathMeta::new(addr)
      .with_net_class(spi_to_rpc_net_class(net_class))
      .with_planes(PlaneMask::BULK)
      .with_weight(100);
    ObjPeerConn::with_dialer_paths(dialer, vec![meta])
      .map(Rc::new)
      .map_err(|err| Error::Server(format!("init disconnected peer `{addr}` failed: {err}")))
  }
  #[cfg(not(feature = "quic-mtls"))]
  {
    if sec.peer_mtls.is_some() {
      return Err(Error::Invalid(String::from(
        "peer_mtls requires the `quic-mtls` feature",
      )));
    }
    let (mut v4, mut v6) = (None, None);
    let ep = ec_pool_endpoint_for(addr, core_idx, EC_DRIVE_RPC_TIMEOUT, &mut v4, &mut v6)?;
    Ok(Rc::new(ObjPeerConn::disconnected(ep, addr)))
  }
}

fn is_remote_drive(store: &NodeObjDrive) -> bool {
  match store {
    NodeObjDrive::Local(_) => false,
    NodeObjDrive::Remote(_) => true,
    #[cfg(feature = "quic-mtls")]
    NodeObjDrive::RemotePeer(_) => true,
  }
}

/// Resolves persisted `PTOP` drive locators into live local or remote `NodeObjDrive` handles.
pub(super) struct PoolDriveResolver {
  local_by_uuid: RefCell<HashMap<[u8; 16], LocalDiskObj>>,
  remote_by_uuid: HashMap<[u8; 16], NodeObjDrive>,
  allowed_root_li: Vec<PathBuf>,
  peer_conns: RefCell<HashMap<SocketAddr, Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>>>,
  self_obj_addrs: Vec<SocketAddr>,
  self_node_id: Box<str>,
  core_idx: usize,
  peer_mtls: Option<ResolvedPeerMtlsCfg>,
  endpoints: Option<NodeEndpointSet>,
  stop: Shutdown,
}

impl PoolDriveResolver {
  pub(super) fn new(
    cfg: &DaemonCfg,
    core_idx: usize,
    local_drives: &[LocalDiskObj],
    peer_conns: &[(SocketAddr, Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>)],
    stop: &Shutdown,
  ) -> Self {
    let mut local_by_uuid = HashMap::with_capacity(local_drives.len());
    for drive in local_drives {
      local_by_uuid.insert(drive.vol_uuid(), drive.clone());
    }
    let mut conn_map = HashMap::with_capacity(peer_conns.len());
    for (addr, conn) in peer_conns {
      conn_map.insert(*addr, Rc::clone(conn));
    }
    Self {
      local_by_uuid: RefCell::new(local_by_uuid),
      remote_by_uuid: HashMap::new(),
      allowed_root_li: allowed_root_li_from_cfg(cfg),
      peer_conns: RefCell::new(conn_map),
      self_obj_addrs: self_obj_addrs(cfg),
      self_node_id: node_id_label(cfg),
      core_idx,
      peer_mtls: cfg.dir_services.peer_mtls.clone(),
      endpoints: cfg.dir_services.advertise_endpoint_li.clone(),
      stop: stop.clone(),
    }
  }

  /// Registers already-connected remote drives keyed by `vol_uuid` so `PTOP`
  /// resolution reuses live peer links even if a node's `remote_addr` changed.
  pub(super) fn with_remote_drives(
    mut self,
    remote_drives: impl IntoIterator<Item = ([u8; 16], NodeObjDrive)>,
  ) -> Self {
    for (uuid, store) in remote_drives {
      if uuid != [0; 16] && is_remote_drive(&store) {
        self.remote_by_uuid.insert(uuid, store);
      }
    }
    self
  }

  fn is_local_owner(&self, loc: &DriveLocator) -> bool {
    if loc.remote_addr.is_empty() {
      return loc.node_id.is_empty()
        || (!self.self_node_id.is_empty() && loc.node_id == self.self_node_id);
    }
    if let Ok(addr) = loc.remote_addr.parse::<SocketAddr>()
      && self.self_obj_addrs.contains(&addr)
    {
      return true;
    }
    !self.self_node_id.is_empty() && loc.node_id == self.self_node_id
  }

  async fn open_local_by_path(&self, desc: &TopoDriveDesc) -> PoolResult<NodeObjDrive> {
    let raw_path = desc.locator.local_path.to_string();
    let root_li = self.allowed_root_li.clone();
    let canonical_li = spawn_blocking(move || validate_drive_path_li(&[raw_path], &root_li))
      .await
      .map_err(|err| {
        PoolErr::Obj(ObjErr::Backend(
          format!("drive path check failed: {err}").into(),
        ))
      })?
      .map_err(|msg| PoolErr::Obj(ObjErr::InvalidArg(msg.into())))?;
    let Some(canonical) = canonical_li.into_iter().next() else {
      return Err(PoolErr::Obj(ObjErr::InvalidArg(
        "resolved local drive path missing".into(),
      )));
    };
    let disk = open_disk_obj(canonical)
      .await
      .map_err(|err| PoolErr::Obj(ObjErr::Backend(err.to_string().into())))?;
    let want_uuid = desc.locator.vol_uuid;
    if want_uuid != [0; 16] && disk.vol_uuid() != want_uuid {
      return Err(PoolErr::Obj(ObjErr::InvalidArg(
        format!(
          "drive `{}` vol_uuid mismatch at `{}`",
          desc.endpoint, desc.locator.local_path
        )
        .into(),
      )));
    }
    self
      .local_by_uuid
      .borrow_mut()
      .insert(disk.vol_uuid(), disk.clone());
    Ok(NodeObjDrive::Local(disk))
  }

  async fn connect_remote(&self, desc: &TopoDriveDesc) -> PoolResult<NodeObjDrive> {
    let addr: SocketAddr = desc.locator.remote_addr.parse().map_err(|err| {
      PoolErr::Obj(ObjErr::InvalidArg(
        format!(
          "invalid remote_addr `{}` for drive `{}`: {err}",
          desc.locator.remote_addr, desc.endpoint
        )
        .into(),
      ))
    })?;
    let cached = self.peer_conns.borrow().get(&addr).cloned();
    let peer_conn = match cached {
      Some(conn) => conn,
      None => {
        let sec = PeerRpcSecurity {
          endpoints: self.endpoints.as_ref(),
          peer_mtls: self.peer_mtls.as_ref(),
        };
        let deadline = Instant::now() + EC_DRIVE_RPC_TIMEOUT;
        let (conn, resp) =
          connect_and_describe_peer(addr, self.core_idx, sec, &self.stop, deadline)
            .await
            .map_err(|err| PoolErr::Obj(ObjErr::Backend(err.to_string().into())))?;
        let want_uuid = desc.locator.vol_uuid;
        if want_uuid != [0; 16] && !resp.drive_li.iter().any(|info| info.vol_uuid == want_uuid) {
          return Err(PoolErr::Obj(ObjErr::InvalidArg(
            format!(
              "remote peer `{addr}` does not report vol_uuid for drive `{}`",
              desc.endpoint
            )
            .into(),
          )));
        }
        self.peer_conns.borrow_mut().insert(addr, Rc::clone(&conn));
        conn
      }
    };
    let cli = Rc::new(PeerObjClient::remote_conn_reconnect(
      peer_conn,
      desc.locator.vol_uuid,
      EC_DRIVE_RPC_TIMEOUT,
    ));
    Ok(wrap_remote_drive(cli))
  }

  async fn resolve_drive(&self, desc: &TopoDriveDesc) -> PoolResult<NodeObjDrive> {
    let uuid = desc.locator.vol_uuid;
    if uuid != [0; 16] {
      if let Some(local) = self.local_by_uuid.borrow().get(&uuid).cloned() {
        return Ok(NodeObjDrive::Local(local));
      }
      if let Some(remote) = self.remote_by_uuid.get(&uuid).cloned() {
        return Ok(remote);
      }
    }
    if !desc.locator.local_path.is_empty() && self.is_local_owner(&desc.locator) {
      return self.open_local_by_path(desc).await;
    }
    if !desc.locator.remote_addr.is_empty() {
      return self.connect_remote(desc).await;
    }
    Err(PoolErr::Obj(ObjErr::InvalidArg(
      format!(
        "drive `{}` has no resolvable local_path or remote_addr in PTOP",
        desc.endpoint
      )
      .into(),
    )))
  }

  pub(super) async fn resolve_pool(
    self: Rc<Self>,
    desc: TopoPoolDesc,
  ) -> PoolResult<PoolCfg<NodeObjDrive>> {
    let mut set_li = Vec::with_capacity(desc.sets.len());
    for set in &desc.sets {
      let mut drive_li = Vec::with_capacity(set.drives.len());
      for drv in &set.drives {
        let store = self.resolve_drive(drv).await?;
        drive_li.push(DriveSpec {
          endpoint: drv.endpoint.clone(),
          online: drv.online,
          store,
        });
      }
      set_li.push(ErasureSetCfg {
        set_id: set.set_id,
        drive_li,
      });
    }
    Ok(PoolCfg::new(desc.pool_id, desc.profile, desc.weight, set_li).with_tier(desc.tier))
  }

  pub(super) fn into_pool_resolver(self: &Rc<Self>) -> TopoPoolResolver<NodeObjDrive> {
    let this = Rc::clone(self);
    Rc::new(move |desc| {
      let resolver = Rc::clone(&this);
      Box::pin(async move { resolver.resolve_pool(desc).await })
    })
  }
}

/// Spawns Core 0's periodic topology sync loop against persisted `sys/pool/topo/head`.
pub(super) fn spawn_core0_topo_sync_loop(
  cluster: PoolCluster<NodeObjDrive, NodePoolMetaStore>,
  stop: &Shutdown,
) {
  let task_stop = stop.clone();
  spawn_local(async move {
    loop {
      if sleep_stop(Some(&task_stop), CORE0_TOPO_SYNC_INTERVAL).await {
        return;
      }
      if let Err(err) = cluster.sync_persisted_topo_if_configured().await {
        warn!("core0 ec pool topology sync failed; will retry: {err}");
      }
    }
  });
}
