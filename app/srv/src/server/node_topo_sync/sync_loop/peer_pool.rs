//! Peer connection pool reconciliation and multi-path dialing for [`KvRpcClient`] (`IF89`).

#[path = "peer_pool/helpers.rs"]
mod helpers;

use core::{cell::RefCell, future::Future, pin::Pin, time::Duration};
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{TopoSnapshot, TopoView};
use anydb_kv_rpc::{KvLocalStore, KvRpcClient};
#[cfg(feature = "quic-mtls")]
use anydb_runtime_meta::ResolvedPeerMtlsCfg;
use anydb_spi_cluster::{MemberInfo, MemberState, NodeRoleMask};
use anydb_spi_type::{NetClass as SpiNetClass, NodeEndpointSet, NodeId, PlaneMask};
use helpers::{
  FAST_REFRESH_WAIT, await_inflight_peers, clear_cooldowns_collect_inflight, data_path_metas,
  member_data_addr, warn_dial_failure,
};
use hio::PlatDriver;
#[cfg(feature = "quic-mtls")]
use hio::current_net_core;
use hio_ctrl::KeyedCooldown;
use hio_exec::{join_all, timeout, try_now_ns, try_spawn_local_in};
use hio_quic_plain::{PlainConn, PlainEndpoint};
#[cfg(feature = "quic-mtls")]
use hio_rpc::PeerRpcConn;
use hio_rpc::{NetClass as RpcNetClass, PathMeta, PathState, RpcConn};
use hio_sync::Notify;
use ihash::{HashMap, HashSet};

#[cfg(feature = "quic-mtls")]
use super::super::seeds::fetch_snapshot_from_seeds_with_mtls;
use super::super::seeds::{
  CONNECT_TIMEOUT, bind_client_ep_for, ensure_plain_peer_mtls_addrs, fetch_snapshot_from_seeds,
};
#[cfg(feature = "quic-mtls")]
use crate::server::peer_mtls::{DEFAULT_PEER_ALPN, PeerClientEndpoint, PeerTransportCfg};
use crate::{
  error::{Error, Result},
  server::{kv_adapter::NodeLocalKv, node_witness::cluster_spi_node_id, sched::BACKGROUND_GROUP},
};

pub(super) const PEER_CONNECT_COOLDOWN: Duration = Duration::from_millis(500);

/// Upper bound for the synchronous reconnect performed on an explicit topology refresh.
const REFRESH_RECONNECT_WAIT: Duration = Duration::from_millis(2_000);

pub fn target_for_kv_client(
  snap: &TopoSnapshot,
  seed_addr_li: &[SocketAddr],
  peer_listen: Option<SocketAddr>,
) -> SocketAddr {
  let active = snap
    .member_li
    .iter()
    .filter(|m| m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA))
    .find_map(member_data_addr);
  active
    .or_else(|| snap.member_li.iter().find_map(member_data_addr))
    .or_else(|| seed_addr_li.first().copied())
    .or(peer_listen)
    .unwrap_or_else(|| SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0))
}

#[derive(Default)]
pub struct TrackedPeers {
  desired_map: HashMap<NodeId, (u64, NodeEndpointSet)>,
  connected_map: HashMap<NodeId, (u64, NodeEndpointSet, Vec<SocketAddr>)>,
  connect_fail_until: KeyedCooldown<NodeId>,
  connect_inflight: HashSet<NodeId>,
  resync_pending: HashSet<NodeId>,
  connect_wake: Rc<Notify>,
  alt_ep: Option<Rc<PlainEndpoint<PlatDriver>>>,
}

impl TrackedPeers {
  /// Returns the desired endpoint set recorded for `id`.
  pub fn desired_endpoints(&self, id: NodeId) -> Option<&NodeEndpointSet> {
    self.desired_map.get(&id).map(|(_, set)| set)
  }

  /// Returns the highest-preference live connection address for `id`.
  pub fn connected_addr(&self, id: NodeId) -> Option<SocketAddr> {
    self
      .connected_map
      .get(&id)
      .and_then(|(_, _, addrs)| addrs.first().copied())
  }

  /// Returns `true` when a background reconnect task or resync request is pending.
  pub(super) fn has_reconnect_pending(&self) -> bool {
    !self.connect_inflight.is_empty() || !self.resync_pending.is_empty()
  }

  /// Returns how long to wait before the next reconnect attempt window.
  pub(super) fn next_reconnect_wait(&self, now_ns: u64, max_wait: Duration) -> Duration {
    self
      .connect_fail_until
      .iter()
      .map(|(_, entry)| entry.remaining_ns(now_ns))
      .filter(|rem| *rem > 0)
      .min()
      .map_or(max_wait, |rem| {
        Duration::from_nanos(rem)
          .min(max_wait)
          .max(Duration::from_millis(1))
      })
  }

  /// Returns the client endpoint matching `addr`'s family, binding a sibling on demand.
  fn ep_for(
    &mut self,
    base: &Rc<PlainEndpoint<PlatDriver>>,
    addr: SocketAddr,
  ) -> Option<Rc<PlainEndpoint<PlatDriver>>> {
    let Ok(local) = base.local_addr() else {
      return Some(Rc::clone(base));
    };
    if local.is_ipv6() == addr.is_ipv6() {
      return Some(Rc::clone(base));
    }
    if self.alt_ep.is_none() {
      self.alt_ep = bind_client_ep_for(0, addr)
        .inspect_err(|e| log::warn!("sync_loop alt bind {addr}: {e}"))
        .ok();
    }
    let alt = self.alt_ep.as_ref()?;
    alt
      .local_addr()
      .is_ok_and(|l| l.is_ipv6() == addr.is_ipv6())
      .then(|| Rc::clone(alt))
  }
}

type DialedPeer<C> = (SocketAddr, C);
type PeerDialFuture<'a, C> = Pin<Box<dyn Future<Output = Option<DialedPeer<C>>> + 'a>>;

pub(super) trait PeerDialEndpoint<C: RpcConn>: Clone + 'static {
  fn dial_meta<'a>(
    &'a self,
    meta: PathMeta,
    tracked: &'a Rc<RefCell<TrackedPeers>>,
  ) -> PeerDialFuture<'a, C>;
}

impl PeerDialEndpoint<PlainConn<PlatDriver>> for Rc<PlainEndpoint<PlatDriver>> {
  fn dial_meta<'a>(
    &'a self,
    meta: PathMeta,
    tracked: &'a Rc<RefCell<TrackedPeers>>,
  ) -> PeerDialFuture<'a, PlainConn<PlatDriver>> {
    Box::pin(async move {
      #[cfg(not(feature = "quic-mtls"))]
      if meta.net_class == RpcNetClass::Public {
        log::warn!(
          "refusing plaintext peer dial to NetClass::Public `{}` without `quic-mtls`",
          meta.addr
        );
        return None;
      }
      let cli_ep = tracked.borrow_mut().ep_for(self, meta.addr)?;
      match timeout(CONNECT_TIMEOUT, cli_ep.connect(meta.addr)).await {
        Ok(Ok(conn)) => Some((meta.addr, conn)),
        Ok(Err(err)) => warn_dial_failure("plaintext", meta.addr, format_args!("failed: {err}")),
        Err(_) => warn_dial_failure("plaintext", meta.addr, "timed out"),
      }
    })
  }
}

#[cfg(feature = "quic-mtls")]
impl PeerDialEndpoint<PeerRpcConn<PlatDriver>> for Rc<PeerClientEndpoint<PlatDriver>> {
  fn dial_meta<'a>(
    &'a self,
    meta: PathMeta,
    _tracked: &'a Rc<RefCell<TrackedPeers>>,
  ) -> PeerDialFuture<'a, PeerRpcConn<PlatDriver>> {
    Box::pin(async move {
      let spi_class = match meta.net_class {
        RpcNetClass::Private => SpiNetClass::Private,
        RpcNetClass::Public => SpiNetClass::Public,
      };
      match timeout(
        CONNECT_TIMEOUT,
        self.connect_addr(meta.addr, spi_class, true),
      )
      .await
      {
        Ok(Ok(conn)) => Some((meta.addr, conn)),
        Ok(Err(err @ Error::Invalid(_))) => {
          log::warn!("peer mTLS dial to `{}` rejected: {err}", meta.addr);
          None
        }
        Ok(Err(err)) => warn_dial_failure("peer mTLS", meta.addr, format_args!("failed: {err}")),
        Err(_) => warn_dial_failure("peer mTLS", meta.addr, "timed out"),
      }
    })
  }
}

struct InflightConnectGuard {
  id: NodeId,
  tracked: Rc<RefCell<TrackedPeers>>,
}

fn finish_connect_inflight(tracked: &Rc<RefCell<TrackedPeers>>, id: NodeId) {
  let wake = {
    let mut tr = tracked.borrow_mut();
    tr.connect_inflight.remove(&id);
    tr.resync_pending.remove(&id);
    Rc::clone(&tr.connect_wake)
  };
  wake.notify_waiter_li();
}

impl Drop for InflightConnectGuard {
  fn drop(&mut self) {
    finish_connect_inflight(&self.tracked, self.id);
  }
}

struct DialTarget {
  id: NodeId,
  incarnation: u64,
  endpoint_li: NodeEndpointSet,
  all_metas: Vec<PathMeta>,
  missing: Vec<PathMeta>,
}

fn update_connected<S: KvLocalStore + 'static, C: RpcConn + 'static>(
  tr: &mut TrackedPeers,
  client: &KvRpcClient<PlatDriver, S, C>,
  id: NodeId,
  incarnation: u64,
  endpoint_li: &NodeEndpointSet,
  metas: &[PathMeta],
) -> usize {
  let views = client.peer_slot_views(id);
  let is_live = |meta: &&PathMeta| {
    views.iter().any(|v| {
      v.state != PathState::CircuitOpen
        && v.meta.addr == meta.addr
        && v.meta.net_class == meta.net_class
        && v.meta.nic_group == meta.nic_group
    })
  };
  let addrs: Vec<SocketAddr> = metas.iter().filter(is_live).map(|meta| meta.addr).collect();
  let cnt = addrs.len();
  if cnt == 0 {
    tr.connected_map.remove(&id);
  } else {
    tr.connected_map
      .insert(id, (incarnation, endpoint_li.clone(), addrs));
  }
  cnt
}

pub(super) fn peer_pool_needs_sync<S: KvLocalStore + 'static, C: RpcConn + 'static>(
  client: &KvRpcClient<PlatDriver, S, C>,
  self_node: NodeId,
  tracked: &Rc<RefCell<TrackedPeers>>,
) -> bool {
  let members = client.routable_members();
  let active_has_data = |id: NodeId| {
    id != self_node
      && members.iter().any(|m| {
        m.id == id && m.state == MemberState::Active && !data_path_metas(&m.endpoint_li).is_empty()
      })
  };
  if client
    .peer_ids()
    .into_iter()
    .any(|id| !client.has_open_peer(id) || !active_has_data(id))
  {
    return true;
  }
  let tr = tracked.borrow();
  members.into_iter().any(|m| {
    if m.id == self_node || m.state != MemberState::Active || tr.connect_inflight.contains(&m.id) {
      return false;
    }
    let metas = data_path_metas(&m.endpoint_li);
    if metas.is_empty() {
      return client.has_peer(m.id);
    }
    let ep_changed = tr
      .desired_map
      .get(&m.id)
      .is_none_or(|cur| cur.0 != m.incarnation || cur.1 != m.endpoint_li);
    let missing = client.missing_peer_paths(m.id, &metas);
    if missing.is_empty() {
      return ep_changed;
    }
    true
  })
}

fn prepare_peer_pool_sync<S: KvLocalStore + 'static, C: RpcConn + 'static>(
  client: &KvRpcClient<PlatDriver, S, C>,
  self_node: NodeId,
  tracked: &Rc<RefCell<TrackedPeers>>,
  snap: &TopoSnapshot,
) -> Vec<DialTarget> {
  let active_li: Vec<&MemberInfo> = snap
    .member_li
    .iter()
    .filter(|m| {
      m.id != self_node && m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA)
    })
    .collect();
  let mut tr = tracked.borrow_mut();
  tr.desired_map
    .retain(|id, _| active_li.iter().any(|m| m.id == *id));
  for m in &active_li {
    let unchanged = tr
      .desired_map
      .get(&m.id)
      .is_some_and(|cur| cur.0 == m.incarnation && cur.1 == m.endpoint_li);
    if !unchanged {
      tr.connect_fail_until.remove(&m.id);
      tr.desired_map
        .insert(m.id, (m.incarnation, m.endpoint_li.clone()));
    }
  }
  let mut evict_li: Vec<NodeId> = tr
    .connected_map
    .keys()
    .copied()
    .chain(client.peer_ids())
    .filter(|id| !tr.desired_map.contains_key(id) || !client.has_open_peer(*id))
    .collect();
  evict_li.sort_unstable();
  evict_li.dedup();
  for id in evict_li {
    tr.connected_map.remove(&id);
    let _ = client.remove_peer(id);
  }
  let now_ns = try_now_ns().unwrap_or_default();
  let mut dial_li = Vec::new();
  for m in active_li {
    let metas = data_path_metas(&m.endpoint_li);
    if metas.is_empty() {
      tr.connected_map.remove(&m.id);
      let _ = client.remove_peer(m.id);
      continue;
    }
    let inc_changed = tr
      .connected_map
      .get(&m.id)
      .is_some_and(|cur| cur.0 != m.incarnation);
    if inc_changed {
      tr.connected_map.remove(&m.id);
      let _ = client.remove_peer(m.id);
    }
    let ep_changed = tr
      .connected_map
      .get(&m.id)
      .is_some_and(|cur| cur.1 != m.endpoint_li);
    let missing = client.missing_peer_paths(m.id, &metas);
    let has_overlap = missing.len() < metas.len();
    if !inc_changed && ep_changed && (missing.is_empty() || has_overlap) {
      if client.sync_peer_paths(m.id, &metas, &[]) == 0 {
        tr.connected_map.remove(&m.id);
      } else {
        update_connected(&mut tr, client, m.id, m.incarnation, &m.endpoint_li, &metas);
      }
    }
    if missing.is_empty() {
      update_connected(&mut tr, client, m.id, m.incarnation, &m.endpoint_li, &metas);
      continue;
    }
    if !tr.connect_fail_until.is_active(&m.id, now_ns) {
      dial_li.push(DialTarget {
        id: m.id,
        incarnation: m.incarnation,
        endpoint_li: m.endpoint_li.clone(),
        all_metas: metas,
        missing,
      });
    }
  }
  dial_li
}

/// Dials all missing `DATA`-plane endpoints of `target` concurrently and reconciles the multi-path pool.
async fn connect_member_peer<
  S: KvLocalStore + 'static,
  C: RpcConn + 'static,
  E: PeerDialEndpoint<C>,
>(
  client: &KvRpcClient<PlatDriver, S, C>,
  ep: &E,
  tracked: &Rc<RefCell<TrackedPeers>>,
  target: &DialTarget,
) -> bool {
  let dial_futs = target.missing.iter().copied().map(|meta| async move {
    let conn = ep.dial_meta(meta, tracked).await?;
    let still_desired = tracked
      .borrow()
      .desired_map
      .get(&target.id)
      .is_some_and(|(inc, set)| *inc == target.incarnation && *set == target.endpoint_li);
    let still_adopted = client.routable_members().iter().any(|cur| {
      cur.id == target.id
        && cur.incarnation == target.incarnation
        && cur.endpoint_li == target.endpoint_li
    });
    if !still_desired || !still_adopted {
      return None;
    }
    let single = [conn];
    let _ = client.sync_peer_paths(target.id, &target.all_metas, &single);
    let mut tr = tracked.borrow_mut();
    let _ = update_connected(
      &mut tr,
      client,
      target.id,
      target.incarnation,
      &target.endpoint_li,
      &target.all_metas,
    );
    Some(())
  });
  let _ = join_all(dial_futs).await;
  let still_desired = tracked
    .borrow()
    .desired_map
    .get(&target.id)
    .is_some_and(|(inc, set)| *inc == target.incarnation && *set == target.endpoint_li);
  let still_adopted = client.routable_members().iter().any(|cur| {
    cur.id == target.id
      && cur.incarnation == target.incarnation
      && cur.endpoint_li == target.endpoint_li
  });
  if !still_desired || !still_adopted {
    log::warn!("peer {} dropped at topo {}", target.id, client.topo_ver());
    return false;
  }
  let synced = client.sync_peer_paths(target.id, &target.all_metas, &[]);
  let mut tr = tracked.borrow_mut();
  let now_ns = try_now_ns().unwrap_or_default();
  let live_cnt = update_connected(
    &mut tr,
    client,
    target.id,
    target.incarnation,
    &target.endpoint_li,
    &target.all_metas,
  );
  if live_cnt >= target.all_metas.len() && live_cnt > 0 {
    tr.connect_fail_until.remove(&target.id);
  } else {
    tr.connect_fail_until
      .arm(target.id, PEER_CONNECT_COOLDOWN, (), now_ns);
    if live_cnt == 0 {
      log::warn!(
        "peer {} reconnect failed live=0/{} synced={} dialed={} topo={}",
        target.id,
        target.all_metas.len(),
        synced,
        target.missing.len(),
        client.topo_ver()
      );
    }
  }
  live_cnt > 0
}

pub(super) async fn sync_peer_pool_inner<
  S: KvLocalStore + 'static,
  C: RpcConn + 'static,
  E: PeerDialEndpoint<C>,
>(
  client: &KvRpcClient<PlatDriver, S, C>,
  ep: &E,
  self_node: NodeId,
  tracked: &Rc<RefCell<TrackedPeers>>,
  snap: &TopoSnapshot,
  skip_inflight: bool,
) {
  if snap.ver.0 < client.topo_ver() {
    return;
  }
  let mut target_li = prepare_peer_pool_sync(client, self_node, tracked, snap);
  if skip_inflight {
    let tr = tracked.borrow();
    target_li.retain(|target| !tr.connect_inflight.contains(&target.id));
  }
  let fut_li = target_li
    .iter()
    .map(|target| connect_member_peer(client, ep, tracked, target));
  join_all(fut_li).await;
}

/// Reconciles `KvRpcClient` peer connections against adopted [`TopoSnapshot`] members (`IF89`).
pub async fn sync_peer_pool<S: KvLocalStore + 'static>(
  client: &KvRpcClient<PlatDriver, S>,
  ep: &Rc<PlainEndpoint<PlatDriver>>,
  self_node: NodeId,
  tracked: &Rc<RefCell<TrackedPeers>>,
  snap: &TopoSnapshot,
) {
  sync_peer_pool_inner(client, ep, self_node, tracked, snap, false).await;
}

/// Reconciles mixed plaintext/mTLS [`KvRpcClient`] peer connections against `snap` (`G11`).
#[cfg(feature = "quic-mtls")]
pub(in crate::server) async fn sync_peer_pool_with_mtls<S: KvLocalStore + 'static>(
  client: &KvRpcClient<PlatDriver, S, PeerRpcConn<PlatDriver>>,
  ep: &Rc<PeerClientEndpoint<PlatDriver>>,
  self_node: NodeId,
  tracked: &Rc<RefCell<TrackedPeers>>,
  snap: &TopoSnapshot,
) {
  sync_peer_pool_inner(client, ep, self_node, tracked, snap, false).await;
}

pub(super) fn sync_peer_pool_nonblocking<
  S: KvLocalStore + 'static,
  C: RpcConn + 'static,
  E: PeerDialEndpoint<C>,
>(
  client: &Rc<KvRpcClient<PlatDriver, S, C>>,
  ep: &E,
  self_node: NodeId,
  tracked: &Rc<RefCell<TrackedPeers>>,
  snap: &TopoSnapshot,
) {
  if snap.ver.0 < client.topo_ver() {
    return;
  }
  for target in prepare_peer_pool_sync(client, self_node, tracked, snap) {
    let id = target.id;
    {
      let mut tr = tracked.borrow_mut();
      if !tr.connect_inflight.insert(id) {
        tr.resync_pending.insert(id);
        continue;
      }
    }
    let (t_client, t_ep, t_tracked) = (Rc::clone(client), ep.clone(), Rc::clone(tracked));
    if try_spawn_local_in(BACKGROUND_GROUP, async move {
      let _guard = InflightConnectGuard {
        id,
        tracked: Rc::clone(&t_tracked),
      };
      connect_member_peer(&t_client, &t_ep, &t_tracked, &target).await;
      while t_tracked.borrow_mut().resync_pending.remove(&id) {
        let next_snap = t_client.topo_snapshot();
        if let Some(next_target) =
          prepare_peer_pool_sync(&t_client, self_node, &t_tracked, &next_snap)
            .into_iter()
            .find(|t| t.id == id)
        {
          connect_member_peer(&t_client, &t_ep, &t_tracked, &next_target).await;
        }
      }
      Ok::<(), Error>(())
    })
    .is_err()
    {
      finish_connect_inflight(tracked, id);
    }
  }
}

/// Clears dial cooldowns, spawns non-blocking reconnects, and waits briefly so live
/// idle-closed peers recover quickly while dead peers never stall `sync_loop`.
pub(super) async fn sync_peer_pool_refresh_fast<
  S: KvLocalStore + 'static,
  C: RpcConn + 'static,
  E: PeerDialEndpoint<C>,
>(
  client: &Rc<KvRpcClient<PlatDriver, S, C>>,
  ep: &E,
  self_node: NodeId,
  tracked: &Rc<RefCell<TrackedPeers>>,
  snap: &TopoSnapshot,
) {
  if snap.ver.0 < client.topo_ver() {
    return;
  }
  let _ = clear_cooldowns_collect_inflight(self_node, tracked, snap);
  sync_peer_pool_nonblocking(client, ep, self_node, tracked, snap);
  let inflight_li: Vec<NodeId> = tracked.borrow().connect_inflight.iter().copied().collect();
  await_inflight_peers(tracked, &inflight_li, FAST_REFRESH_WAIT).await;
}

/// Clears dial cooldowns and performs one bounded reconnect pass for an explicit refresh.
pub(super) async fn sync_peer_pool_on_refresh_inner<
  S: KvLocalStore + 'static,
  C: RpcConn + 'static,
  E: PeerDialEndpoint<C>,
>(
  client: &KvRpcClient<PlatDriver, S, C>,
  ep: &E,
  self_node: NodeId,
  tracked: &Rc<RefCell<TrackedPeers>>,
  snap: &TopoSnapshot,
) {
  if snap.ver.0 < client.topo_ver() {
    return;
  }
  let budget = REFRESH_RECONNECT_WAIT.max(CONNECT_TIMEOUT + Duration::from_millis(300));
  let start_ns = try_now_ns().unwrap_or_default();
  let inflight_li = clear_cooldowns_collect_inflight(self_node, tracked, snap);
  let sync_fut = sync_peer_pool_inner(client, ep, self_node, tracked, snap, true);
  if timeout(budget, sync_fut).await.is_err() {
    log::warn!("refresh sync timeout node {self_node} topo {}", snap.ver.0);
  }
  let elapsed_ns = try_now_ns().unwrap_or_default().saturating_sub(start_ns);
  let budget_ns = u64::try_from(budget.as_nanos()).unwrap_or(u64::MAX);
  let remain = Duration::from_nanos(budget_ns.saturating_sub(elapsed_ns));
  await_inflight_peers(tracked, &inflight_li, remain).await;
}

/// Clears dial cooldowns and performs one bounded reconnect pass for an explicit refresh.
pub async fn sync_peer_pool_on_refresh<S: KvLocalStore + 'static>(
  client: &KvRpcClient<PlatDriver, S>,
  ep: &Rc<PlainEndpoint<PlatDriver>>,
  self_node: NodeId,
  tracked: &Rc<RefCell<TrackedPeers>>,
  snap: &TopoSnapshot,
) {
  sync_peer_pool_on_refresh_inner(client, ep, self_node, tracked, snap).await;
}

/// Tuple returned by [`build_remote_kv_client`].
pub type RemoteKvClientParts = (
  Rc<KvRpcClient<PlatDriver, NodeLocalKv>>,
  Rc<PlainEndpoint<PlatDriver>>,
  Rc<RefCell<TrackedPeers>>,
);

/// Tuple returned by [`build_remote_kv_client_with_mtls`].
#[cfg(feature = "quic-mtls")]
pub(in crate::server) type PeerRemoteKvClientParts = (
  Rc<KvRpcClient<PlatDriver, NodeLocalKv, PeerRpcConn<PlatDriver>>>,
  Rc<PeerClientEndpoint<PlatDriver>>,
  Rc<RefCell<TrackedPeers>>,
);

/// Builds a pure-remote `ClusterRouter` + `KvRpcClient` verified against `seed_addr_li` (`IF89`).
pub async fn build_remote_kv_client(
  node_id: u32,
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
) -> Result<RemoteKvClientParts> {
  ensure_plain_peer_mtls_addrs(seed_addr_li, 0, None, None)?;
  let spi_node = cluster_spi_node_id(node_id)?;
  let (shard_count, snap) = fetch_snapshot_from_seeds(seed_addr_li, core_idx).await?;
  if !snap
    .member_li
    .iter()
    .any(|m| m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA))
  {
    return Err(Error::Invalid(
      "kv topology snapshot has zero active DATA storage nodes".into(),
    ));
  }
  #[cfg(not(feature = "quic-mtls"))]
  if snap.member_li.iter().any(|m| {
    m.id != spi_node
      && m.state == MemberState::Active
      && m.is_role_routable(NodeRoleMask::DATA)
      && m
        .endpoint_li
        .for_plane(PlaneMask::DATA)
        .any(|ep| ep.net_class == SpiNetClass::Public)
  }) {
    return Err(Error::Invalid(String::from(
      "NetClass::Public peer link requires the `quic-mtls` feature and peer mTLS credentials",
    )));
  }
  let mut router = ClusterRouter::new(spi_node, shard_count, TopoView::default())
    .map_err(|err| Error::Server(format!("ClusterRouter init failed: {err}")))?;
  let _ = router
    .install_snapshot(&snap)
    .map_err(|err| Error::Server(format!("ClusterRouter install_snapshot failed: {err}")))?;
  let client = Rc::new(
    KvRpcClient::new(router, NodeLocalKv::default(), Duration::from_secs(5), 8)
      .with_topo_refresh_queue()
      .with_warn_hook(|args| log::warn!("{args}")),
  );
  let ep = bind_client_ep_for(core_idx, target_for_kv_client(&snap, seed_addr_li, None))?;
  let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
  sync_peer_pool(&client, &ep, spi_node, &tracked, &snap).await;
  let has_connected = snap.member_li.iter().any(|m| {
    m.id != spi_node
      && m.state == MemberState::Active
      && m.is_role_routable(NodeRoleMask::DATA)
      && client.has_peer(m.id)
  });
  if !has_connected {
    return Err(Error::Server(
      "failed to connect to any active DATA storage peer".into(),
    ));
  }
  Ok((client, ep, tracked))
}

/// Builds a mixed plaintext/mTLS remote `ClusterRouter` + `KvRpcClient` (`G11`).
#[cfg(feature = "quic-mtls")]
pub(in crate::server) async fn build_remote_kv_client_with_mtls(
  node_id: u32,
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
  peer_mtls: Option<&ResolvedPeerMtlsCfg>,
  endpoints: Option<&NodeEndpointSet>,
) -> Result<PeerRemoteKvClientParts> {
  let mut transport = PeerTransportCfg::from_resolved(core_idx, peer_mtls, DEFAULT_PEER_ALPN)?;
  transport.plain_cfg = transport.plain_cfg.with_handshake_timeout(CONNECT_TIMEOUT);
  let ep_cfg = transport
    .endpoint_cfg
    .clone()
    .with_handshake_timeout(CONNECT_TIMEOUT);
  transport = transport.with_endpoint_cfg(ep_cfg);

  let spi_node = cluster_spi_node_id(node_id)?;
  let (shard_count, snap) =
    fetch_snapshot_from_seeds_with_mtls(seed_addr_li, core_idx, peer_mtls, endpoints).await?;
  if !snap
    .member_li
    .iter()
    .any(|m| m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA))
  {
    return Err(Error::Invalid(
      "kv topology snapshot has zero active DATA storage nodes".into(),
    ));
  }
  let mut router = ClusterRouter::new(spi_node, shard_count, TopoView::default())
    .map_err(|err| Error::Server(format!("ClusterRouter init failed: {err}")))?;
  let _ = router
    .install_snapshot(&snap)
    .map_err(|err| Error::Server(format!("ClusterRouter install_snapshot failed: {err}")))?;
  let client = Rc::new(
    KvRpcClient::new(router, NodeLocalKv::default(), Duration::from_secs(5), 8)
      .with_topo_refresh_queue()
      .with_warn_hook(|args| log::warn!("{args}")),
  );
  let ep = Rc::new(PeerClientEndpoint::new(current_net_core(), transport));
  let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
  sync_peer_pool_with_mtls(&client, &ep, spi_node, &tracked, &snap).await;
  let has_connected = snap.member_li.iter().any(|m| {
    m.id != spi_node
      && m.state == MemberState::Active
      && m.is_role_routable(NodeRoleMask::DATA)
      && client.has_peer(m.id)
  });
  if !has_connected {
    if peer_mtls.is_none()
      && snap.member_li.iter().any(|m| {
        m.id != spi_node
          && m.state == MemberState::Active
          && m.is_role_routable(NodeRoleMask::DATA)
          && m
            .endpoint_li
            .for_plane(PlaneMask::DATA)
            .any(|p| p.net_class == SpiNetClass::Public)
      })
    {
      return Err(Error::Invalid(String::from(
        "NetClass::Public peer link requires mTLS credentials (peer_ca_cert, peer_cert, peer_key)",
      )));
    }
    return Err(Error::Server(
      "failed to connect to any active DATA storage peer".into(),
    ));
  }
  Ok((client, ep, tracked))
}
