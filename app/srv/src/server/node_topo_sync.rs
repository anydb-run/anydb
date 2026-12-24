//! Seed discovery, peer pool reconciliation, and router topology synchronization (`IF89`).

use core::{cell::RefCell, time::Duration};
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{MemberInfo, MemberState, NodeRoleMask, TopoSnapshot, TopoView};
use anydb_kv_rpc::{KvLocalStore, KvRpcClient};
use anydb_net::Shutdown;
use anydb_spi_type::NodeId;
use hio::{Either, PlatDriver, current_net_core, select, try_spawn_local_in};
use hio_quic_plain::PlainEndpoint;
use hio_rpc::RpcClient;
use ihash::{HashMap, HashSet, HashSetExt};

#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
use super::node_topo::{M_TOPO_ANNOUNCE, TopoAnnounceReq};
use super::{
  bootstrap::ListenerHandle,
  kv_adapter::NodeLocalKv,
  node::{ephemeral_bind_for, now_ms, plain_cfg},
  node_topo::{
    M_TOPO_SNAPSHOT, M_TOPO_WAIT_UPDATE, NodeTopoCoord, TopoSnapReq, TopoSnapResp,
    call_topo_rpc,
  },
  node_witness::cluster_spi_node_id,
  sched::BACKGROUND_GROUP,
};
use crate::error::{Error, Result};

/// Fetches `(shard_count, TopoSnapshot)` from any responsive peer in `seed_addrs`.
pub(super) async fn fetch_snapshot_from_seeds(
  seed_addrs: &[SocketAddr],
  core_idx: usize,
) -> Result<(u32, TopoSnapshot)> {
  if seed_addrs.is_empty() {
    return Err(Error::Invalid(String::from("kv_peer_li discovery seeds cannot be empty")));
  }
  let (mut v4_ep, mut v6_ep) = (None, None);
  let mut last_err = String::from("no kv peer seeds tried");
  for &addr in seed_addrs {
    let ep = cached_ep_for(core_idx, addr, &mut v4_ep, &mut v6_ep)?;
    match ep.connect(addr).await {
      Ok(conn) => {
        let client = RpcClient::new(conn);
        let req = TopoSnapReq { min_ver: 0, wait_ms: 0 };
        match call_topo_rpc::<_, TopoSnapResp>(
          &client,
          M_TOPO_SNAPSHOT,
          &req,
          Duration::from_secs(3),
        )
        .await
        {
          Ok(resp) if resp.ok && resp.shard_count > 0 => {
            if let Ok(snap) = TopoSnapshot::decode(&resp.snap_bytes) {
              return Ok((resp.shard_count, snap));
            }
            last_err = format!("invalid topo snapshot payload from `{addr}`");
          }
          Ok(resp) => {
            last_err = if resp.err.is_empty() {
              format!("peer `{addr}` has no authoritative shard topology yet")
            } else {
              resp.err
            };
          }
          Err(err) => last_err = format!("topo snapshot RPC to `{addr}` failed: {err}"),
        }
      }
      Err(err) => last_err = format!("connect `{addr}` failed: {err}"),
    }
  }
  Err(Error::Server(format!("kv topology discovery failed across seeds: {last_err}")))
}

#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
pub(super) async fn announce_to_seeds(
  seed_addrs: &[SocketAddr],
  core_idx: usize,
  req: &TopoAnnounceReq,
) -> Result<(u32, TopoSnapshot)> {
  let (mut v4_ep, mut v6_ep) = (None, None);
  let mut last_err = String::from("no kv peer seeds reached");
  for &addr in seed_addrs {
    let ep = cached_ep_for(core_idx, addr, &mut v4_ep, &mut v6_ep)?;
    if let Ok(conn) = ep.connect(addr).await {
      let rpc = RpcClient::new(conn);
      match call_topo_rpc::<_, TopoSnapResp>(
        &rpc,
        M_TOPO_ANNOUNCE,
        req,
        Duration::from_secs(3),
      )
      .await
      {
        Ok(resp) if resp.ok => {
          if let Ok(snap) = TopoSnapshot::decode(&resp.snap_bytes) {
            return Ok((resp.shard_count, snap));
          }
        }
        Ok(resp) => last_err = resp.err,
        Err(err) => last_err = err.to_string(),
      }
    }
  }
  Err(Error::Server(format!("topo announce failed: {last_err}")))
}

pub(super) fn bind_client_ep_for(
  core_idx: usize,
  target: SocketAddr,
) -> Result<Rc<PlainEndpoint<PlatDriver>>> {
  PlainEndpoint::bind(current_net_core(), ephemeral_bind_for(target), plain_cfg(core_idx))
    .map(Rc::new)
    .map_err(|err| Error::Server(format!("kv client bind failed: {err}")))
}

fn cached_ep_for(
  core_idx: usize,
  addr: SocketAddr,
  v4_ep: &mut Option<Rc<PlainEndpoint<PlatDriver>>>,
  v6_ep: &mut Option<Rc<PlainEndpoint<PlatDriver>>>,
) -> Result<Rc<PlainEndpoint<PlatDriver>>> {
  let slot = if addr.is_ipv6() { v6_ep } else { v4_ep };
  if let Some(ep) = slot {
    return Ok(Rc::clone(ep));
  }
  let ep = bind_client_ep_for(core_idx, addr)?;
  *slot = Some(Rc::clone(&ep));
  Ok(ep)
}

pub(super) fn target_for_kv_client(
  snap: &TopoSnapshot,
  seeds: &[SocketAddr],
  peer_listen: Option<SocketAddr>,
) -> SocketAddr {
  if let Some(addr) = snap
    .member_li
    .iter()
    .filter(|m| m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA))
    .find_map(|m| m.addr.as_ref().parse::<SocketAddr>().ok())
  {
    return addr;
  }
  if let Some(addr) = snap
    .member_li
    .iter()
    .find_map(|m| m.addr.as_ref().parse::<SocketAddr>().ok())
  {
    return addr;
  }
  seeds
    .first()
    .copied()
    .or(peer_listen)
    .unwrap_or_else(|| SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0))
}

#[derive(Default)]
pub(super) struct TrackedPeers {
  peers: HashMap<NodeId, (u64, String)>,
}

/// Reconciles `KvRpcClient` peer connections against authoritative [`TopoSnapshot`] members (`IF89`).
pub(super) async fn sync_peer_pool<S: KvLocalStore + 'static>(
  client: &KvRpcClient<PlatDriver, S>,
  ep: &PlainEndpoint<PlatDriver>,
  self_node: NodeId,
  tracked: &Rc<RefCell<TrackedPeers>>,
  snap: &TopoSnapshot,
) {
  let active_members: Vec<MemberInfo> = snap
    .member_li
    .iter()
    .filter(|m| {
      m.id != self_node && m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA)
    })
    .cloned()
    .collect();
  let mut keep_ids = HashSet::with_capacity(active_members.len());
  for m in &active_members {
    keep_ids.insert(m.id);
  }
  let to_remove: Vec<NodeId> = {
    let mut map = tracked.borrow_mut();
    let evicted: Vec<NodeId> = map
      .peers
      .keys()
      .copied()
      .filter(|id| !keep_ids.contains(id))
      .collect();
    for id in &evicted {
      map.peers.remove(id);
    }
    evicted
  };
  for id in to_remove {
    let _ = client.remove_peer(id);
  }
  for m in active_members {
    let addr_str = m.addr.as_ref().to_owned();
    let needs_connect = tracked
      .borrow()
      .peers
      .get(&m.id)
      .is_none_or(|(inc, addr)| *inc != m.incarnation || *addr != addr_str || !client.has_peer(m.id));
    if !needs_connect {
      continue;
    }
    if let Ok(sock) = addr_str.parse::<SocketAddr>()
      && let Ok(conn) = ep.connect(sock).await
    {
      let _ = client.add_peer(m.id, RpcClient::new(conn));
      tracked.borrow_mut().peers.insert(m.id, (m.incarnation, addr_str));
    }
  }
}

/// Builds a pure-remote `ClusterRouter` + `KvRpcClient` verified against `seed_addrs` (`IF89`).
pub(super) async fn build_remote_kv_client(
  node_id: u32,
  seed_addrs: &[SocketAddr],
  core_idx: usize,
) -> Result<(Rc<KvRpcClient<PlatDriver, NodeLocalKv>>, Rc<PlainEndpoint<PlatDriver>>, Rc<RefCell<TrackedPeers>>)> {
  let spi_node = cluster_spi_node_id(node_id)?;
  let (shard_count, snap) = fetch_snapshot_from_seeds(seed_addrs, core_idx).await?;
  let has_data_owner = snap
    .member_li
    .iter()
    .any(|m| m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA));
  if !has_data_owner {
    return Err(Error::Invalid(String::from(
      "kv topology snapshot has zero active DATA storage nodes",
    )));
  }
  let mut router = ClusterRouter::new(spi_node, shard_count, TopoView::default())
    .map_err(|err| Error::Server(format!("ClusterRouter init failed: {err}")))?;
  let _ = router
    .install_snapshot(&snap)
    .map_err(|err| Error::Server(format!("ClusterRouter install_snapshot failed: {err}")))?;
  let client = Rc::new(
    KvRpcClient::new(router, NodeLocalKv::default(), Duration::from_secs(5), 4)
      .with_topo_refresh_queue(),
  );
  let target = target_for_kv_client(&snap, seed_addrs, None);
  let ep = bind_client_ep_for(core_idx, target)?;
  let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
  sync_peer_pool(&client, &ep, spi_node, &tracked, &snap).await;
  let has_connected = snap
    .member_li
    .iter()
    .filter(|m| m.id != spi_node && m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA))
    .any(|m| client.has_peer(m.id));
  if !has_connected {
    return Err(Error::Server(String::from(
      "failed to connect to any active DATA storage peer",
    )));
  }
  Ok((client, ep, tracked))
}

async fn poll_any_seed(
  ep: &PlainEndpoint<PlatDriver>,
  client_peers: &[SocketAddr],
  min_ver: u64,
  wait_ms: u64,
) -> Option<(u32, TopoSnapshot)> {
  let method = if min_ver == 0 && wait_ms == 0 { M_TOPO_SNAPSHOT } else { M_TOPO_WAIT_UPDATE };
  let req = TopoSnapReq { min_ver, wait_ms };
  for &addr in client_peers {
    if let Ok(conn) = ep.connect(addr).await {
      let rpc = RpcClient::new(conn);
      if let Ok(resp) = call_topo_rpc::<_, TopoSnapResp>(
        &rpc,
        method,
        &req,
        Duration::from_millis(wait_ms.saturating_add(2_000)),
      )
      .await
        && resp.ok
        && let Ok(snap) = TopoSnapshot::decode(&resp.snap_bytes)
      {
        return Some((resp.shard_count, snap));
      }
    }
  }
  None
}

/// Arguments bundling peer-sync state for [`spawn_topo_sync_loops`].
pub(super) struct TopoSyncArgs<S: KvLocalStore + 'static> {
  pub client: Rc<KvRpcClient<PlatDriver, S>>,
  pub ep: Rc<PlainEndpoint<PlatDriver>>,
  pub self_node: NodeId,
  pub seed_addrs: Vec<SocketAddr>,
  pub tracked: Rc<RefCell<TrackedPeers>>,
  pub local_topo: Option<NodeTopoCoord>,
}

/// Spawns `StaleEpoch` refresh handler + background `M_TOPO_WAIT_UPDATE` subscriber (`IF89`).
pub(super) fn spawn_topo_sync_loops<S: KvLocalStore + 'static>(
  args: TopoSyncArgs<S>,
  stop: &Shutdown,
) -> Result<Vec<ListenerHandle>> {
  let TopoSyncArgs { client, ep, self_node, seed_addrs, tracked, local_topo } = args;
  let mut handles = Vec::new();
  if !seed_addrs.is_empty() || local_topo.is_some() {
    let c1 = Rc::clone(&client);
    let ep1 = Rc::clone(&ep);
    let tr1 = Rc::clone(&tracked);
    let seeds1 = seed_addrs.clone();
    let lt1 = local_topo.clone();
    let stop1 = stop.clone();
    let h1 = try_spawn_local_in(BACKGROUND_GROUP, async move {
      loop {
        match select(stop1.wait(), c1.next_topo_refresh()).await {
          Either::Left(()) | Either::Right(None) => {
            c1.close_topo_refresh();
            break;
          }
          Either::Right(Some((req_id, _shard))) => {
            let mut snap_opt = None;
            if let Some(ref lt) = lt1
              && let Ok((_, _, snap)) = lt.build_snapshot().await
            {
              snap_opt = Some(snap);
            }
            if !seeds1.is_empty()
              && let Some((sc, remote_snap)) = poll_any_seed(&ep1, &seeds1, 0, 0).await
            {
              if let Some(ref lt) = lt1 {
                lt.merge_snapshot(sc, remote_snap).await;
                if let Ok((_, _, merged)) = lt.build_snapshot().await {
                  snap_opt = Some(merged);
                }
              } else {
                snap_opt = Some(remote_snap);
              }
            }
            if let Some(ref snap) = snap_opt {
              sync_peer_pool(&c1, &ep1, self_node, &tr1, snap).await;
            }
            c1.finish_topo_refresh_snapshot(req_id, snap_opt);
          }
        }
      }
      Ok(())
    })
    .map_err(|err| Error::Server(format!("failed to spawn topo refresh loop: {err}")))?;
    handles.push(h1);

    let c2 = Rc::clone(&client);
    let stop2 = stop.clone();
    let h2 = try_spawn_local_in(BACKGROUND_GROUP, async move {
      loop {
        let cur_ver = c2.topo_ver();
        let next_snap = if let Some(ref lt) = local_topo {
          match select(stop2.wait(), lt.wait_for_update(cur_ver, Duration::from_millis(500))).await {
            Either::Left(()) => break,
            Either::Right(()) => {
              let mut out = lt.build_snapshot().await.ok().map(|(_, sc, s)| (sc, s));
              if !seeds1_or_empty(&seed_addrs)
                && let Some((sc, rs)) = poll_any_seed(&ep, &seed_addrs, 0, 0).await
              {
                lt.merge_snapshot(sc, rs).await;
                if let Ok((_, sc2, merged)) = lt.build_snapshot().await {
                  out = Some((sc2, merged));
                }
              }
              out
            }
          }
        } else {
          match select(stop2.wait(), poll_any_seed(&ep, &seed_addrs, cur_ver, 500)).await {
            Either::Left(()) => break,
            Either::Right(opt) => opt,
          }
        };
        if let Some((_, snap)) = next_snap {
          if let Some(ref lt) = local_topo {
            lt.merge_snapshot(c2.shard_count(), snap.clone()).await;
          }
          if c2.install_snapshot(&snap).is_ok() {
            sync_peer_pool(&c2, &ep, self_node, &tracked, &snap).await;
          }
        }
        if stop2.hit() {
          break;
        }
      }
      Ok(())
    })
    .map_err(|err| Error::Server(format!("failed to spawn topo subscriber loop: {err}")))?;
    handles.push(h2);
  }
  let _ = now_ms();
  Ok(handles)
}

#[inline]
fn seeds1_or_empty(seeds: &[SocketAddr]) -> bool {
  seeds.is_empty()
}
