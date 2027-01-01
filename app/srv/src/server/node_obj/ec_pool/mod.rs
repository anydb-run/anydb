//! Cluster-wide erasure-coded pool discovery, layout persistence, cold-start recovery, and bounded GC scheduling (`IF131` + `IF184` + `IF187` + `IF262`).

mod cluster_expand;
mod control;
mod gc;
mod layout;
mod open;
mod replace_replica;
mod replicas;
mod topo_resolver;

use core::time::Duration;
use std::{net::SocketAddr, rc::Rc, time::Instant};

use anydb_net::Shutdown;
use anydb_obj_pool::{DriveLocator, DriveSpec, ErasureSetCfg};
use anydb_obj_server::{DescribeDrivesResp, ObjPeerConn};
use anydb_obj_wal_rep::{ReplicaProbe, probe_replica};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{NodeEndpointSet, NodeId, PlaneMask};
pub use cluster_expand::{
  ClusterDriveSpec, ClusterPoolSpec, ClusterSetSpec, PreparedClusterExpand, RemoteExpandCfg,
};
pub use control::{LocalDriveSpec, LocalPoolSpec, LocalSetSpec, PoolControlPlane};
pub use gc::{
  EcGcObs, EcGcSchedStats, GcClusterCoord, ObjGcLoopCfg, spawn_ec_gc_loop_with_cfg,
  spawn_ec_gc_loop_with_coord,
};
pub(super) use gc::{default_cluster_coord, spawn_ec_gc_loop};
use hio::PlatDriver;
use hio_exec::{Either, select, timeout};
use hio_rpc::PathMeta;
use ihash::{HashSet, HashSetExt};
pub use layout::{EcPoolLayout, decode_ec_pool_layout, sort_peer_addr_li};
pub(super) use layout::{PeerHostGroup, fresh_group, peer_host_groups};
use layout::{SlotStore, build_initial_ec_sets, encode_ec_layout, restore_ec_sets};
pub(super) use open::{EcPoolOpenSpec, cold_start_backoff, open_persisted_ec_pool};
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
pub(super) use topo_probe::{group_tracked_peer_conns, probe_initial_topo_snapshot};
pub use topo_resolver::{PoolDriveResolver, make_disconnected_peer_conn_from_endpoints};

use super::{
  POOL_LAYOUT_KEY,
  init_intent::{PoolInitIntent, verify_layout_matches_intent},
  rpc::{
    PeerConnectSpec, PeerObjRpcConn, PeerRpcSecurity, bulk_meta, cap_bulk_paths_by_family,
    connect_peer_obj_rpc_paths, peer_handshake_timeout, wait::sleep_stop,
  },
  vol_owner::VOL_OWNER_KEY,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  server::obj_adapter::{LocalDiskObj, NodeObjDrive, NodePoolMetaStore},
};

type ResolvedEcLayout = (
  EcPoolLayout,
  Vec<ErasureSetCfg<NodeObjDrive>>,
  Vec<(Box<str>, DriveLocator)>,
);

pub(super) async fn has_local_ec_marker(local_drives: &[LocalDiskObj]) -> bool {
  let layout_key = ObjKey::parse(POOL_LAYOUT_KEY).ok();
  let owner_key = ObjKey::parse(VOL_OWNER_KEY).ok();
  for drive in local_drives {
    if let Some(ref key) = layout_key {
      if matches!(
        probe_replica(drive, key).await,
        Ok(ReplicaProbe::Committed { .. })
      ) {
        return true;
      }
      if drive.get(key).await.is_ok() {
        return true;
      }
    }
    if let Some(ref key) = owner_key
      && drive.get(key).await.is_ok()
    {
      return true;
    }
  }
  false
}

async fn resolve_or_persist_ec_layout(
  meta_store: &NodePoolMetaStore,
  host_drive_li: Vec<Vec<DriveSpec<SlotStore>>>,
  ec: (u8, u8),
  writer_id: u64,
  stop: &Shutdown,
  intent: &PoolInitIntent,
) -> Result<ResolvedEcLayout> {
  let (ec_k, ec_m) = ec;
  if (intent.ec_k, intent.ec_m) != ec {
    return Err(Error::Invalid(String::from(
      "EC init intent profile differs from configuration",
    )));
  }
  let intended_layout = intent.layout();
  verify_layout_matches_intent(&intended_layout, intent)?;
  let layout_key = ObjKey::parse(POOL_LAYOUT_KEY)
    .map_err(|err| Error::Server(format!("invalid pool_layout key: {err}")))?;
  const MAX_LAYOUT_ATTEMPTS: usize = 12;

  for attempt in 0..MAX_LAYOUT_ATTEMPTS {
    if stop.hit() {
      return Err(Error::Stopped);
    }
    match meta_store.get(&layout_key).await {
      Ok(obj) => {
        let stored = decode_ec_pool_layout(&obj.data)?;
        verify_layout_matches_intent(&stored, intent)?;
        let (sets, locators) = restore_ec_sets(&stored, host_drive_li, ec_k, ec_m)?;
        return Ok((stored, sets, locators));
      }
      Err(ObjErr::NotFound) => {
        let (sets, locators) =
          restore_ec_sets(&intended_layout, host_drive_li.clone(), ec_k, ec_m)?;
        let encoded = encode_ec_layout(&intended_layout);
        match meta_store
          .put(&layout_key, &encoded, PutCond::if_absent())
          .await
        {
          Ok(_) => return Ok((intended_layout, sets, locators)),
          Err(ref err) if err.is_transient_conflict() => match meta_store.get(&layout_key).await {
            Ok(obj) => {
              let stored = decode_ec_pool_layout(&obj.data)?;
              verify_layout_matches_intent(&stored, intent)?;
              let (sets, locators) = restore_ec_sets(&stored, host_drive_li, ec_k, ec_m)?;
              return Ok((stored, sets, locators));
            }
            Err(ref rerr)
              if (matches!(rerr, ObjErr::NotFound) || rerr.is_transient_conflict())
                && attempt + 1 < MAX_LAYOUT_ATTEMPTS =>
            {
              cold_start_backoff(writer_id, attempt, stop).await?
            }
            Err(err) => return Err(Error::Server(format!("read pool_layout failed: {err}"))),
          },
          Err(err) => return Err(Error::Server(format!("persist pool_layout failed: {err}"))),
        }
      }
      Err(ref err) if err.is_transient_conflict() && attempt + 1 < MAX_LAYOUT_ATTEMPTS => {
        cold_start_backoff(writer_id, attempt, stop).await?;
      }
      Err(err) => return Err(Error::Server(format!("read pool_layout failed: {err}"))),
    }
  }
  Err(Error::Server(String::from(
    "persist pool_layout failed after concurrent retries",
  )))
}

pub(super) fn collect_peer_endpoint_sets(
  cfg: &DaemonCfg,
  extra: Vec<(NodeId, NodeEndpointSet)>,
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
  snap: Option<&anydb_cluster_topo::TopoSnapshot>,
) -> Vec<(NodeId, NodeEndpointSet)> {
  let mut seen = HashSet::new();
  let mut out = Vec::new();
  let mut push = |nid: NodeId, set: NodeEndpointSet| {
    if nid.0 != 0 && set.for_plane(PlaneMask::BULK).next().is_some() && seen.insert(nid.0) {
      out.push((nid, set));
    }
  };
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
  if let Some(snap) = snap {
    topo_probe::push_snap_sets(snap, &mut push);
  }
  for (nid, set) in extra {
    push(nid, set);
  }
  if let Some(nid) = cfg.engine.shared.node_id.filter(|&id| id != 0)
    && let Ok(Some(self_eps)) = cfg
      .dir_services
      .effective_advertise_endpoints(cfg.node.peer_listen)
  {
    push(NodeId::new(u64::from(nid)), self_eps);
  }
  out
}

pub(in super::super) async fn connect_and_describe_peer_multi(
  addrs: &[SocketAddr],
  core_idx: usize,
  sec: PeerRpcSecurity<'_>,
  peer_sets: &[(NodeId, NodeEndpointSet)],
  stop: &Shutdown,
  deadline: Instant,
) -> Result<(
  Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>,
  DescribeDrivesResp,
)> {
  let primary_addr = *addrs.first().ok_or_else(|| {
    Error::Invalid(String::from(
      "obj peer connect requires at least one address",
    ))
  })?;
  let mut paths: Vec<PathMeta> = addrs
    .iter()
    .find_map(|&addr| {
      replicas::find_peer_endpoint_set(peer_sets, "", Some(addr))
        .and_then(|(_, set)| replicas::mapped_bulk_endpoint_set(set, Some(addr)))
        .and_then(|bulk| ObjPeerConn::<PlatDriver>::path_metas_from_endpoint_set(&bulk).ok())
    })
    .unwrap_or_default();
  for &addr in addrs {
    if !paths.iter().any(|m| m.addr == addr) {
      paths.push(bulk_meta(addr, sec));
    }
  }
  let paths = cap_bulk_paths_by_family(paths);
  let hs = paths
    .iter()
    .map(|m| peer_handshake_timeout(m.addr))
    .max()
    .unwrap_or_else(|| peer_handshake_timeout(primary_addr));
  let mut last_err = None;
  while Instant::now() < deadline {
    let peer_conn = connect_peer_obj_rpc_paths(PeerConnectSpec {
      paths: &paths,
      core_idx,
      peer_mtls: sec.peer_mtls,
      stop: Some(stop),
      deadline: Some(deadline),
      handshake_timeout: hs,
      retry_pause: Duration::from_millis(30),
    })
    .await?;
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
      break;
    }
    let probe = timeout(rem, peer_conn.mounted_drives(Duration::from_secs(2)));
    match select(stop.wait(), probe).await {
      Either::Left(()) => return Err(Error::Stopped),
      Either::Right(Ok(Ok(resp))) => return Ok((peer_conn, resp)),
      Either::Right(Ok(Err(err))) => last_err = Some(err.to_string()),
      Either::Right(Err(_)) => break,
    }
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() || sleep_stop(Some(stop), Duration::from_millis(30).min(rem)).await {
      if rem.is_zero() {
        break;
      }
      return Err(Error::Stopped);
    }
  }
  Err(Error::Server(format!(
    "obj peer `{primary_addr}` cold-start describe failed: {}",
    last_err.unwrap_or_else(|| String::from("timeout"))
  )))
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
mod topo_probe {
  use core::time::Duration;
  use std::{net::SocketAddr, rc::Rc, time::Instant};

  use anydb_cluster_topo::TopoSnapshot;
  use anydb_net::Shutdown;
  use anydb_obj_server::ObjPeerConn;
  use anydb_spi_cluster::MemberState;
  #[cfg(not(feature = "quic-mtls"))]
  use anydb_spi_type::NetClass as SpiNetClass;
  use anydb_spi_type::{NodeEndpointSet, NodeId, offset_peer_addr};
  use hio::PlatDriver;
  #[cfg(feature = "quic-mtls")]
  use hio::current_net_core;
  use hio_exec::{Either, select, timeout};
  use hio_rpc::{CallOpts, ConnRpcClient};
  use ihash::{HashMap, HashMapExt};

  use super::replicas::{find_peer_endpoint_set, mapped_bulk_endpoint_set};
  #[cfg(not(feature = "quic-mtls"))]
  use crate::server::node_obj::rpc::ec_pool_endpoint_for;
  #[cfg(feature = "quic-mtls")]
  use crate::server::peer_mtls::{DEFAULT_PEER_ALPN, PeerClientEndpoint, PeerTransportCfg};
  use crate::{
    config::DaemonCfg,
    error::{Error, Result},
    server::{
      node::resolve_net_class,
      node_obj::rpc::PeerObjRpcConn,
      node_topo::{M_TOPO_SNAPSHOT, SVC_TOPO, WireSnapReq, WireSyncResp},
    },
  };

  pub(in super::super) fn push_snap_sets(
    snap: &TopoSnapshot,
    push: &mut impl FnMut(NodeId, NodeEndpointSet),
  ) {
    for member in snap
      .member_li
      .iter()
      .filter(|m| m.state != MemberState::Down)
    {
      push(member.id, member.endpoint_li.clone());
    }
    for member in snap
      .member_li
      .iter()
      .filter(|m| m.state == MemberState::Down)
    {
      push(member.id, member.endpoint_li.clone());
    }
  }

  pub(in super::super::super) type PeerConnRef = Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>;
  pub(in super::super::super) type TrackedPeerGroup = (Vec<SocketAddr>, PeerConnRef);

  pub(in super::super::super) fn group_tracked_peer_conns(
    peer_conns: Vec<(SocketAddr, PeerConnRef)>,
    peer_sets: &[(NodeId, NodeEndpointSet)],
  ) -> Vec<TrackedPeerGroup> {
    let mut by_ptr: HashMap<usize, usize> = HashMap::with_capacity(peer_conns.len());
    let mut out: Vec<TrackedPeerGroup> = Vec::with_capacity(peer_conns.len());
    let push_addr = |addrs: &mut Vec<SocketAddr>, addr: SocketAddr| {
      if !addrs.contains(&addr) {
        addrs.push(addr);
      }
    };
    for (addr, conn) in peer_conns {
      let ptr = Rc::as_ptr(&conn) as usize;
      let idx = if let Some(&idx) = by_ptr.get(&ptr) {
        idx
      } else {
        let idx = out.len();
        by_ptr.insert(ptr, idx);
        let mut init = vec![conn.addr()];
        for view in conn.bulk_slot_views() {
          push_addr(&mut init, view.meta.addr);
        }
        out.push((init, Rc::clone(&conn)));
        idx
      };
      push_addr(&mut out[idx].0, addr);
      if let Some((_, set)) = find_peer_endpoint_set(peer_sets, "", Some(addr))
        && let Some(bulk) = mapped_bulk_endpoint_set(set, Some(addr))
      {
        for ep in bulk.iter() {
          push_addr(&mut out[idx].0, ep.addr);
        }
      }
    }
    out
  }

  pub(in super::super::super) async fn probe_initial_topo_snapshot(
    cfg: &DaemonCfg,
    core_idx: usize,
    stop: &Shutdown,
  ) -> Result<Option<TopoSnapshot>> {
    let listen_li = cfg
      .dir_services
      .effective_peer_listen_li(cfg.node.peer_listen);
    let self_id = cfg.engine.shared.node_id.filter(|&id| id != 0);
    let is_local = |addr: SocketAddr| {
      listen_li.iter().any(|&base| {
        let port = base.port();
        port != 0
          && (addr == offset_peer_addr(base, 2)
            || addr == base
            || (addr.ip().is_loopback()
              && base.ip().is_unspecified()
              && (addr.port() == port || addr.port() == offset_peer_addr(base, 2).port())))
      })
    };
    let mut seeds: Vec<(SocketAddr, u16)> = cfg
      .node
      .consensus_peer_li
      .iter()
      .filter(|&&(id, addr)| Some(id) != self_id && !is_local(addr))
      .map(|&(_, addr)| (addr, 2_u16))
      .collect();
    if seeds.is_empty() {
      seeds.extend(
        cfg
          .node
          .kv_peer_li
          .iter()
          .copied()
          .filter(|&addr| !is_local(addr))
          .map(|addr| (addr, 0_u16)),
      );
    }
    if seeds.is_empty() {
      return Ok(None);
    }
    let endpoints = cfg.dir_services.advertise_endpoint_li.as_ref();
    let peer_mtls = cfg.dir_services.peer_mtls.as_ref();
    let per_seed = Duration::from_millis(150);
    let deadline = Instant::now() + Duration::from_millis(300);
    #[cfg(feature = "quic-mtls")]
    let peer_ep = {
      let mut t = PeerTransportCfg::from_resolved(core_idx, peer_mtls, DEFAULT_PEER_ALPN)?;
      t.plain_cfg = t.plain_cfg.with_handshake_timeout(per_seed);
      let ep_cfg = t.endpoint_cfg.clone().with_handshake_timeout(per_seed);
      t = t.with_endpoint_cfg(ep_cfg);
      for &(addr, off) in &seeds {
        t.wire_mode_for(resolve_net_class(addr, endpoints, off), true)?;
      }
      Rc::new(PeerClientEndpoint::new(current_net_core(), t))
    };
    #[cfg(not(feature = "quic-mtls"))]
    let (mut v4_ep, mut v6_ep) = {
      if peer_mtls.is_some() {
        return Err(Error::Invalid(String::from(
          "peer_mtls requires the `quic-mtls` feature",
        )));
      }
      if seeds
        .iter()
        .any(|&(addr, off)| resolve_net_class(addr, endpoints, off) == SpiNetClass::Public)
      {
        return Err(Error::Invalid(String::from(
          "NetClass::Public seed link requires the `quic-mtls` feature",
        )));
      }
      (None, None)
    };
    let req = WireSnapReq {
      min_ver: 0,
      wait_ms: 0,
    };
    for (addr, off) in seeds {
      let rem = deadline.saturating_duration_since(Instant::now());
      if rem.is_zero() {
        break;
      }
      let step_dur = per_seed.min(rem);
      let probe = async {
        #[cfg(feature = "quic-mtls")]
        let conn = peer_ep
          .connect_addr(addr, resolve_net_class(addr, endpoints, off), true)
          .await
          .ok()?;
        #[cfg(not(feature = "quic-mtls"))]
        let conn = {
          let _ = off;
          let ep = ec_pool_endpoint_for(addr, core_idx, step_dur, &mut v4_ep, &mut v6_ep).ok()?;
          ep.connect(addr).await.ok()?
        };
        let wire = ConnRpcClient::new(conn)
          .unary_with_opts::<WireSnapReq, WireSyncResp>(
            SVC_TOPO,
            M_TOPO_SNAPSHOT,
            &req,
            CallOpts::default().with_timeout(step_dur),
          )
          .await
          .ok()?;
        match wire {
          WireSyncResp::Snapshot { snap, .. } => TopoSnapshot::from_wire(snap)
            .ok()
            .filter(|s| !s.member_li.is_empty()),
          _ => None,
        }
      };
      match select(stop.wait(), timeout(step_dur, probe)).await {
        Either::Left(()) => return Err(Error::Stopped),
        Either::Right(Ok(Some(snap))) => return Ok(Some(snap)),
        Either::Right(_) => (),
      }
    }
    Ok(None)
  }
}
