//! Runtime `ObjPeerConn` `BULK`-plane endpoint hot refresh driven by cluster topology updates.

use core::{future::Future, time::Duration};
use std::{net::SocketAddr, rc::Rc, time::Instant};

use anydb_cluster_topo::{ApplyOutcome, TopoDelta, TopoSnapshot, TopoView};
use anydb_net::Shutdown;
use anydb_obj_server::ObjPeerConn;
use anydb_runtime_meta::ResolvedPeerMtlsCfg;
use anydb_spi_cluster::{MemberInfo, MemberState, NodeRoleMask};
use anydb_spi_type::{
  MAX_NODE_ENDPOINTS, NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, NodeId, PlaneMask,
  offset_peer_addr,
};
use hio::PlatDriver;
use hio_ctrl::ExpBackoff;
use hio_exec::{Either, cold_pin, select, sleep, try_spawn_local_in};
#[cfg(any(
  not(feature = "quic-mtls"),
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
use hio_quic_plain::PlainEndpoint;
use hio_rpc::PathMeta;

#[path = "hot_refresh/seed.rs"]
mod seed;
use seed::{ObjSeedConnCache, poll_topo_seeds};

#[cfg(any(
  not(feature = "quic-mtls"),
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
use super::rpc::{ec_pool_endpoint_for, peer_handshake_timeout};
use super::{
  super::{
    bootstrap::ListenerHandle,
    node_topo::{NodeTopoCoord, TopoSyncPayload, TopoWaitErr},
    node_topo_sync::TopoSeedPollReq,
    sched::BACKGROUND_GROUP,
  },
  connect_local_service_addr,
  rpc::PeerObjRpcConn,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::ResolvedRoles,
};

const BASE_RETRY_BACKOFF_MS: u64 = 50;
const MAX_RETRY_BACKOFF_MS: u64 = 500;
const LONG_POLL_WAIT_MS: u64 = 500;

/// Collects `SVC_TOPO` seed endpoints used by `node_obj` for background endpoint hot refresh.
#[must_use]
pub(super) fn collect_obj_topo_seeds(cfg: &DaemonCfg, roles: ResolvedRoles) -> Vec<SocketAddr> {
  fn push_unique(seeds: &mut Vec<SocketAddr>, addr: SocketAddr) {
    if !seeds.contains(&addr) {
      seeds.push(addr);
    }
  }

  let mut seeds = Vec::new();
  for &(_, addr) in &cfg.node.consensus_peer_li {
    push_unique(&mut seeds, addr);
  }
  if seeds.is_empty() {
    for &addr in &cfg.node.kv_peer_li {
      push_unique(&mut seeds, addr);
    }
  }
  if seeds.is_empty() {
    let listen_li = cfg
      .dir_services
      .effective_peer_listen_li(cfg.node.peer_listen);
    for (enabled, off) in [
      (roles.consensus && !cfg.node.consensus_learner, 2_u16),
      (roles.kv, 0_u16),
    ] {
      if enabled {
        for &base in listen_li.iter().filter(|b| b.port() != 0) {
          push_unique(&mut seeds, connect_local_service_addr(base, off));
        }
      }
    }
  }
  seeds
}

#[derive(Clone)]
enum TrackedConn {
  Plain(Rc<ObjPeerConn<PlatDriver>>),
  #[cfg(feature = "quic-mtls")]
  Peer(Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>),
}

type PeerObjConn = Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>;
type PeerObjPeerList = Vec<(Vec<SocketAddr>, PeerObjConn)>;
#[cfg(any(
  not(feature = "quic-mtls"),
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
type AltPlainEndpointPair = (
  Option<Rc<PlainEndpoint<PlatDriver>>>,
  Option<Rc<PlainEndpoint<PlatDriver>>>,
);

struct TrackedObjPeer {
  initial_addrs: Vec<SocketAddr>,
  conn: TrackedConn,
  #[cfg(any(
    not(feature = "quic-mtls"),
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
  primary_is_v6: bool,
  bound_nodes: Vec<NodeId>,
  obj_port_offset: Option<bool>,
  last_metas: Option<Vec<PathMeta>>,
}

impl TrackedObjPeer {
  fn new(initial_addrs: Vec<SocketAddr>, conn: TrackedConn) -> Self {
    #[cfg(any(
      not(feature = "quic-mtls"),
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
    let primary_is_v6 = match &conn {
      TrackedConn::Plain(c) => c.addr().is_ipv6(),
      #[cfg(feature = "quic-mtls")]
      TrackedConn::Peer(c) => c.addr().is_ipv6(),
    };
    Self {
      initial_addrs,
      conn,
      #[cfg(any(
        not(feature = "quic-mtls"),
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
      primary_is_v6,
      bound_nodes: Vec::new(),
      obj_port_offset: None,
      last_metas: None,
    }
  }

  fn bind_members_if_needed(&mut self, members: &[MemberInfo]) -> bool {
    if !self.bound_nodes.is_empty() {
      return true;
    }
    let live: Vec<_> = members
      .iter()
      .filter(|m| m.state != MemberState::Down && m.roles.contains(NodeRoleMask::DATA))
      .collect();
    let exact: Vec<NodeId> = live
      .iter()
      .filter(|m| {
        m.endpoint_li
          .for_plane(PlaneMask::BULK)
          .any(|ep| self.initial_addrs.contains(&ep.addr))
      })
      .map(|m| m.id)
      .collect();
    if !exact.is_empty() {
      self.obj_port_offset = Some(false);
      self.bound_nodes = exact;
      return true;
    }
    let shifted: Vec<NodeId> = live
      .iter()
      .filter(|m| {
        m.endpoint_li.for_plane(PlaneMask::BULK).any(|ep| {
          ep.plane.intersects(PlaneMask::DATA | PlaneMask::CONTROL)
            && self.initial_addrs.contains(&offset_peer_addr(ep.addr, 1))
        })
      })
      .map(|m| m.id)
      .collect();
    if !shifted.is_empty() {
      self.obj_port_offset = Some(true);
      self.bound_nodes = shifted;
      return true;
    }
    false
  }

  fn map_member_bulk_endpoints(&self, m: &MemberInfo, out: &mut Vec<NodeEndpoint>) {
    let use_offset = self.obj_port_offset == Some(true);
    for ep in m.endpoint_li.for_plane(PlaneMask::BULK) {
      let addr = if use_offset && ep.plane.intersects(PlaneMask::DATA | PlaneMask::CONTROL) {
        offset_peer_addr(ep.addr, 1)
      } else {
        ep.addr
      };
      if !out.iter().any(|seen| seen.addr == addr)
        && let Ok(mapped) =
          NodeEndpoint::new(addr, ep.net_class, PlaneMask::BULK, ep.nic_group, ep.weight)
      {
        out.push(mapped);
      }
      if out.len() >= MAX_NODE_ENDPOINTS {
        break;
      }
    }
  }

  fn target_endpoint_set(&self, view: &TopoView) -> Option<NodeEndpointSet> {
    if self.bound_nodes.len() == 1 && self.obj_port_offset != Some(true) {
      let m = view.member(self.bound_nodes[0])?;
      if m.state == MemberState::Down || !m.roles.contains(NodeRoleMask::DATA) {
        return None;
      }
      m.endpoint_li.for_plane(PlaneMask::BULK).next()?;
      return Some(m.endpoint_li.clone());
    }
    let mut eps = Vec::new();
    for &nid in &self.bound_nodes {
      let Some(m) = view
        .member(nid)
        .filter(|m| m.state != MemberState::Down && m.roles.contains(NodeRoleMask::DATA))
      else {
        continue;
      };
      self.map_member_bulk_endpoints(m, &mut eps);
      if eps.len() >= MAX_NODE_ENDPOINTS {
        break;
      }
    }
    (!eps.is_empty())
      .then(|| NodeEndpointSet::new(eps).ok())
      .flatten()
  }

  fn reconcile(
    &mut self,
    view: &TopoView,
    core_idx: usize,
    #[cfg(any(
      not(feature = "quic-mtls"),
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
    alt_eps: &mut AltPlainEndpointPair,
    peer_mtls: Option<&ResolvedPeerMtlsCfg>,
  ) -> Result<bool> {
    #[cfg(not(feature = "quic-mtls"))]
    let _ = peer_mtls;
    if !self.bind_members_if_needed(&view.cluster_topo().member_li) {
      return Ok(false);
    }
    let Some(target_set) = self.target_endpoint_set(view) else {
      return Ok(false);
    };
    if target_set
      .iter()
      .any(|ep| ep.net_class == SpiNetClass::Public)
    {
      #[cfg(not(feature = "quic-mtls"))]
      return Err(Error::Invalid(String::from(
        "obj hot refresh requires `quic-mtls` for NetClass::Public endpoint",
      )));
      #[cfg(feature = "quic-mtls")]
      {
        if matches!(self.conn, TrackedConn::Plain(_)) {
          return Err(Error::Invalid(String::from(
            "obj hot refresh cannot upgrade plain connection to NetClass::Public mTLS",
          )));
        }
        if peer_mtls.is_none() {
          return Err(Error::Invalid(String::from(
            "obj hot refresh requires peer_mtls for NetClass::Public endpoint",
          )));
        }
      }
    }
    let Ok(new_metas) = ObjPeerConn::<PlatDriver>::path_metas_from_endpoint_set(&target_set) else {
      return Ok(false);
    };
    if self.last_metas.as_ref() == Some(&new_metas) {
      return Ok(false);
    }
    #[cfg(any(
      not(feature = "quic-mtls"),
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
    if let TrackedConn::Plain(conn) = &self.conn
      && let Some(opp) = new_metas
        .iter()
        .map(|m| m.addr)
        .find(|a| a.is_ipv6() != self.primary_is_v6)
      && let Ok(alt) = ec_pool_endpoint_for(
        opp,
        core_idx,
        peer_handshake_timeout(opp),
        &mut alt_eps.0,
        &mut alt_eps.1,
      )
    {
      conn.set_alt_endpoint(Some(alt));
    }
    let res = match &self.conn {
      TrackedConn::Plain(c) => c.set_endpoints(&target_set),
      #[cfg(feature = "quic-mtls")]
      TrackedConn::Peer(c) => c.set_endpoints(&target_set),
    };
    if let Err(err) = res {
      log::debug!("node_obj hot refresh set_endpoints skipped: {err}");
      return Ok(false);
    }
    self.last_metas = Some(new_metas);
    Ok(true)
  }
}

/// Reconciles tracked [`ObjPeerConn`] handles against adopted cluster topology updates.
pub struct ObjPeerHotRefresher {
  core_idx: usize,
  peer_mtls: Option<ResolvedPeerMtlsCfg>,
  endpoints: Option<NodeEndpointSet>,
  view: TopoView,
  peers: Vec<TrackedObjPeer>,
  #[cfg(any(
    not(feature = "quic-mtls"),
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
  alt_eps: AltPlainEndpointPair,
}

impl ObjPeerHotRefresher {
  fn with_tracked(
    core_idx: usize,
    peer_mtls: Option<ResolvedPeerMtlsCfg>,
    endpoints: Option<NodeEndpointSet>,
    peers: Vec<(Vec<SocketAddr>, TrackedConn)>,
  ) -> Self {
    let tracked = peers
      .into_iter()
      .map(|(addrs, conn)| TrackedObjPeer::new(addrs, conn))
      .collect();
    Self {
      core_idx,
      peer_mtls,
      endpoints,
      view: TopoView::default(),
      peers: tracked,
      #[cfg(any(
        not(feature = "quic-mtls"),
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
      alt_eps: (None, None),
    }
  }

  /// Builds a topology hot-refresh controller for `peers`.
  #[must_use]
  pub fn new(core_idx: usize, peers: Vec<(Vec<SocketAddr>, Rc<ObjPeerConn<PlatDriver>>)>) -> Self {
    let tracked = peers
      .into_iter()
      .map(|(a, c)| (a, TrackedConn::Plain(c)))
      .collect();
    Self::with_tracked(core_idx, None, None, tracked)
  }

  /// Builds a topology hot-refresh controller for mixed plaintext/mTLS peer connections.
  #[must_use]
  pub fn new_peer(
    core_idx: usize,
    peer_mtls: Option<ResolvedPeerMtlsCfg>,
    endpoints: Option<NodeEndpointSet>,
    peers: PeerObjPeerList,
  ) -> Self {
    let tracked = peers
      .into_iter()
      .map(|(a, c)| {
        #[cfg(feature = "quic-mtls")]
        let w = TrackedConn::Peer(c);
        #[cfg(not(feature = "quic-mtls"))]
        let w = TrackedConn::Plain(c);
        (a, w)
      })
      .collect();
    Self::with_tracked(core_idx, peer_mtls, endpoints, tracked)
  }

  /// Returns the highest topology commit version adopted by this refresher.
  #[must_use]
  pub const fn topo_ver(&self) -> u64 {
    self.view.ver().0
  }

  /// Installs a full [`TopoSnapshot`] and updates any tracked [`ObjPeerConn`] whose `BULK` paths changed.
  pub fn install_snapshot(&mut self, snap: &TopoSnapshot) -> Result<usize> {
    let installed = self
      .view
      .install_snapshot(snap)
      .map_err(|err| Error::Server(format!("obj hot refresh install_snapshot failed: {err}")))?;
    if installed {
      self.reconcile_all()
    } else {
      Ok(0)
    }
  }

  /// Applies contiguous [`TopoDelta`] updates, returning `Err` when snapshot catch-up or rejection occurs.
  pub fn apply_deltas(&mut self, delta_li: Vec<TopoDelta>) -> Result<usize> {
    let mut adopted = false;
    for delta in delta_li {
      match self.view.apply_ordered(delta) {
        Ok(ApplyOutcome::Applied(applied)) if !applied.is_empty() => adopted = true,
        Ok(ApplyOutcome::BufferedGap { .. }) => {
          return Err(Error::Server(String::from("snapshot catch-up required")));
        }
        Err(err) => {
          return Err(Error::Server(format!(
            "obj hot refresh apply_ordered failed: {err}"
          )));
        }
        Ok(ApplyOutcome::Applied(_) | ApplyOutcome::IgnoredStale) => {}
      }
    }
    if adopted { self.reconcile_all() } else { Ok(0) }
  }

  fn reconcile_all(&mut self) -> Result<usize> {
    let peer_mtls = self.peer_mtls.as_ref();
    let mut updated = 0_usize;
    for p in &mut self.peers {
      if p.reconcile(
        &self.view,
        self.core_idx,
        #[cfg(any(
          not(feature = "quic-mtls"),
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
        &mut self.alt_eps,
        peer_mtls,
      )? {
        updated += 1;
      }
    }
    Ok(updated)
  }
}

fn apply_sync_payload(refresher: &mut ObjPeerHotRefresher, payload: TopoSyncPayload) -> bool {
  let res = match payload {
    TopoSyncPayload::Unchanged { .. } => return true,
    TopoSyncPayload::Deltas { delta_li, .. } => refresher.apply_deltas(delta_li),
    TopoSyncPayload::Snapshot { snap, .. } => refresher.install_snapshot(&snap),
  };
  if let Err(err) = res {
    log::warn!("obj hot refresh rejected topology update: {err}");
    false
  } else {
    true
  }
}

fn ensure_refresh_mtls_allowed(peer_mtls: Option<&ResolvedPeerMtlsCfg>) -> Result<()> {
  #[cfg(not(feature = "quic-mtls"))]
  if peer_mtls.is_some() {
    return Err(Error::Invalid(String::from(
      "peer_mtls requires the `quic-mtls` feature",
    )));
  }
  let _ = peer_mtls;
  Ok(())
}

async fn wait_or_stop<Fut: Future>(stop: &Shutdown, fut: Fut) -> Option<Fut::Output> {
  match select(stop.wait(), fut).await {
    Either::Left(()) => None,
    Either::Right(val) => Some(val),
  }
}

async fn backoff_or_stop(stop: &Shutdown) -> bool {
  wait_or_stop(stop, sleep(Duration::from_millis(200)))
    .await
    .is_some()
}

/// Spawns a non-blocking background `SVC_TOPO` long-poll loop refreshing `ObjPeerConn` endpoints.
pub fn spawn_obj_topo_refresh_loop(
  core_idx: usize,
  seed_addrs: Vec<SocketAddr>,
  refresher: ObjPeerHotRefresher,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  ensure_refresh_mtls_allowed(refresher.peer_mtls.as_ref())?;
  if seed_addrs.is_empty() {
    let task_stop = stop.clone();
    return try_spawn_local_in(BACKGROUND_GROUP, async move {
      task_stop.wait().await;
      Ok(())
    })
    .map_err(|err| Error::Server(format!("failed to spawn idle obj refresh task: {err}")));
  }
  let cache = ObjSeedConnCache::new(core_idx, refresher.peer_mtls.as_ref())?;
  let loop_stop = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      let (mut refresher, mut cache) = (refresher, cache);
      let mut backoff = ExpBackoff::from_duration(
        Duration::from_millis(BASE_RETRY_BACKOFF_MS),
        Duration::from_millis(MAX_RETRY_BACKOFF_MS),
      )
      .state();
      let (mut seed_cursor, mut next_retry_at) = (0_usize, None::<Instant>);

      while !loop_stop.hit() {
        if let Some(rem) = next_retry_at
          .map(|dl| dl.saturating_duration_since(Instant::now()))
          .filter(|r| !r.is_zero())
          && wait_or_stop(&loop_stop, sleep(rem)).await.is_none()
        {
          break;
        }
        let (cur_ver, endpoints) = (refresher.topo_ver(), refresher.endpoints.clone());
        let wait_ms = if cur_ver == 0 { 0 } else { LONG_POLL_WAIT_MS };
        let mut next_cursor = seed_cursor;
        let poll = poll_topo_seeds(
          &mut cache,
          TopoSeedPollReq {
            core_idx,
            endpoints: endpoints.as_ref(),
            seed_addrs: &seed_addrs,
            min_ver: cur_ver,
            wait_ms,
          },
          &mut next_cursor,
        );
        let Some(poll_res) = wait_or_stop(&loop_stop, poll).await else {
          break;
        };
        seed_cursor = next_cursor;

        match poll_res {
          Some(payload) => {
            backoff.reset();
            next_retry_at = None;
            if !apply_sync_payload(&mut refresher, payload) {
              let mut snap_cursor = seed_cursor;
              let snap_fut = poll_topo_seeds(
                &mut cache,
                TopoSeedPollReq {
                  core_idx,
                  endpoints: endpoints.as_ref(),
                  seed_addrs: &seed_addrs,
                  min_ver: 0,
                  wait_ms: 0,
                },
                &mut snap_cursor,
              );
              let Some(res) = wait_or_stop(&loop_stop, snap_fut).await else {
                break;
              };
              if let Some(TopoSyncPayload::Snapshot { snap, .. }) = res {
                seed_cursor = snap_cursor;
                if let Err(err) = refresher.install_snapshot(&snap) {
                  log::warn!("obj hot refresh catch-up snapshot failed: {err}");
                  seed_cursor = seed_cursor.wrapping_add(1);
                  next_retry_at = Some(Instant::now() + backoff.next_delay());
                }
              } else {
                seed_cursor = seed_cursor.wrapping_add(1);
                next_retry_at = Some(Instant::now() + backoff.next_delay());
              }
            }
          }
          None => {
            seed_cursor = seed_cursor.wrapping_add(1);
            next_retry_at = Some(Instant::now() + backoff.next_delay());
          }
        }
      }
      cache.clear();
      Ok(())
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn obj topo refresh loop: {err}")))
}

async fn sync_coord_snapshot(
  coord: &NodeTopoCoord,
  refresher: &mut ObjPeerHotRefresher,
  stop: &Shutdown,
  phase: &str,
) -> Option<bool> {
  match wait_or_stop(stop, coord.build_snapshot()).await? {
    Ok((_, _, snap)) => match refresher.install_snapshot(&snap) {
      Ok(_) => Some(true),
      Err(err) => {
        log::warn!("obj hot refresh {phase} coord snapshot failed: {err}");
        Some(false)
      }
    },
    Err(_) if coord.is_stopped() => None,
    Err(err) => {
      log::warn!("obj hot refresh {phase} coord build_snapshot failed: {err}");
      Some(false)
    }
  }
}

/// Spawns a background task subscribing directly to a local [`NodeTopoCoord`] for `ObjPeerConn` hot refresh.
pub fn spawn_obj_topo_coord_refresh_loop(
  coord: NodeTopoCoord,
  refresher: ObjPeerHotRefresher,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  ensure_refresh_mtls_allowed(refresher.peer_mtls.as_ref())?;
  let loop_stop = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      let mut refresher = refresher;
      let wait_dur = Duration::from_millis(LONG_POLL_WAIT_MS);
      while !loop_stop.hit() {
        if refresher.topo_ver() == 0 {
          match sync_coord_snapshot(&coord, &mut refresher, &loop_stop, "initial").await {
            None => break,
            Some(false) if !backoff_or_stop(&loop_stop).await => break,
            Some(false) => continue,
            Some(true) => {}
          }
        }
        let Some(step) = wait_or_stop(
          &loop_stop,
          coord.wait_for_sync(refresher.topo_ver(), wait_dur),
        )
        .await
        else {
          break;
        };
        match step {
          Ok(payload) => {
            if !apply_sync_payload(&mut refresher, payload) {
              match sync_coord_snapshot(&coord, &mut refresher, &loop_stop, "catch-up").await {
                None => break,
                Some(false) if !backoff_or_stop(&loop_stop).await => break,
                Some(_) => {}
              }
            }
          }
          Err(_) if coord.is_stopped() => break,
          Err(err) => {
            match err {
              TopoWaitErr::TooManyWaiters => {
                log::debug!("obj hot refresh coord wait_for_sync: too many waiters");
              }
              TopoWaitErr::Other(err) => {
                log::warn!("obj hot refresh coord wait_for_sync failed: {err}")
              }
            }
            if !backoff_or_stop(&loop_stop).await {
              break;
            }
          }
        }
      }
      Ok(())
    }),
  )
  .map_err(|err| {
    Error::Server(format!(
      "failed to spawn obj topo coord refresh loop: {err}"
    ))
  })
}

pub(super) fn maybe_spawn_obj_hot_refresh(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  core_idx: usize,
  peers: PeerObjPeerList,
  stop: &Shutdown,
  handles: &mut Vec<ListenerHandle>,
) -> Result<()> {
  if peers.is_empty() {
    return Ok(());
  }
  let seed_addrs = collect_obj_topo_seeds(cfg, roles);
  if seed_addrs.is_empty() {
    return Ok(());
  }
  let refresher = ObjPeerHotRefresher::new_peer(
    core_idx,
    cfg.dir_services.peer_mtls.clone(),
    cfg.dir_services.advertise_endpoint_li.clone(),
    peers,
  );
  handles.push(spawn_obj_topo_refresh_loop(
    core_idx, seed_addrs, refresher, stop,
  )?);
  Ok(())
}
