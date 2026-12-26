//! Peer connection pool reconciliation and long-poll topology sync loop (`IF89` + `IF186`).

use core::{cell::RefCell, future::pending, time::Duration};
use std::{
  mem,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Instant,
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{ApplyOutcome, TopoSnapshot, TopoView};
use anydb_kv_rpc::{KvLocalStore, KvRpcClient};
use anydb_net::Shutdown;
use anydb_spi_cluster::{MemberInfo, MemberState, NodeRoleMask};
use anydb_spi_type::{NodeId, PlaneMask};
use hio::{
  Either, PlatDriver, select,
  time::{sleep, timeout},
  try_spawn_local_in,
};
use hio_quic_plain::PlainEndpoint;
use hio_rpc::{CallOpts, RpcClient, RpcErr};
use ihash::{HashMap, HashMapExt, HashSet};

use super::{
  heartbeat::{HEARTBEAT_INTERVAL, send_heartbeats_to_seeds},
  seeds::{CONNECT_TIMEOUT, SeedConnCache, bind_client_ep_for, fetch_snapshot_from_seeds},
  wire_to_sync_payload,
};
use crate::{
  error::{Error, Result},
  server::{
    bootstrap::ListenerHandle,
    kv_adapter::NodeLocalKv,
    node_topo::{
      M_TOPO_SNAPSHOT, M_TOPO_WAIT_UPDATE, NodeTopoCoord, SVC_TOPO, TopoSyncPayload, WireSnapReq,
      WireSyncResp,
    },
    node_witness::cluster_spi_node_id,
    sched::BACKGROUND_GROUP,
  },
};

const BASE_RETRY_BACKOFF_MS: u64 = 100;
const MAX_RETRY_BACKOFF_MS: u64 = 500;
const LONG_POLL_WAIT_MS: u64 = 500;
const PEER_CONNECT_COOLDOWN: Duration = Duration::from_millis(500);

#[inline]
fn member_data_addr(m: &MemberInfo) -> Option<SocketAddr> {
  m.endpoint_li
    .primary_for_plane(PlaneMask::DATA)
    .map(|ep| ep.addr)
    .or_else(|| m.endpoint_li.primary_addr())
}

pub fn target_for_kv_client(
  snap: &TopoSnapshot,
  seed_addr_li: &[SocketAddr],
  peer_listen: Option<SocketAddr>,
) -> SocketAddr {
  if let Some(addr) = snap
    .member_li
    .iter()
    .filter(|m| m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA))
    .find_map(member_data_addr)
  {
    return addr;
  }
  if let Some(addr) = snap.member_li.iter().find_map(member_data_addr) {
    return addr;
  }
  seed_addr_li
    .first()
    .copied()
    .or(peer_listen)
    .unwrap_or_else(|| SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0))
}

#[derive(Default)]
pub struct TrackedPeers {
  desired_map: HashMap<NodeId, (u64, SocketAddr)>,
  connected_map: HashMap<NodeId, (u64, SocketAddr)>,
  connect_fail_until: HashMap<NodeId, Instant>,
  connect_inflight: HashSet<NodeId>,
}

struct InflightConnectGuard {
  id: NodeId,
  tracked: Rc<RefCell<TrackedPeers>>,
}

impl Drop for InflightConnectGuard {
  fn drop(&mut self) {
    self.tracked.borrow_mut().connect_inflight.remove(&self.id);
  }
}

fn peer_pool_needs_sync<S: KvLocalStore + 'static>(
  client: &KvRpcClient<PlatDriver, S>,
  self_node: NodeId,
  tracked: &Rc<RefCell<TrackedPeers>>,
) -> bool {
  if client
    .peer_ids()
    .into_iter()
    .any(|id| !client.has_live_peer(id))
  {
    return true;
  }
  let (now, tr) = (Instant::now(), tracked.borrow());
  client.routable_members().into_iter().any(|m| {
    m.id != self_node
      && m.state == MemberState::Active
      && member_data_addr(&m).is_some()
      && !client.has_live_peer(m.id)
      && !tr.connect_inflight.contains(&m.id)
      && tr
        .connect_fail_until
        .get(&m.id)
        .is_none_or(|&until| now >= until)
  })
}

fn prepare_peer_pool_sync<S: KvLocalStore + 'static>(
  client: &KvRpcClient<PlatDriver, S>,
  self_node: NodeId,
  tracked: &Rc<RefCell<TrackedPeers>>,
  snap: &TopoSnapshot,
) -> Vec<(MemberInfo, SocketAddr)> {
  let active_li: Vec<MemberInfo> = snap
    .member_li
    .iter()
    .filter(|m| {
      m.id != self_node && m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA)
    })
    .cloned()
    .collect();
  let mut tr = tracked.borrow_mut();
  let prev_desired = mem::take(&mut tr.desired_map);
  for m in &active_li {
    if let Some(sock) = member_data_addr(m) {
      let target = (m.incarnation, sock);
      if prev_desired.get(&m.id) != Some(&target) {
        tr.connect_fail_until.remove(&m.id);
      }
      tr.desired_map.insert(m.id, target);
    }
  }
  let mut evict_li: Vec<NodeId> = tr
    .connected_map
    .iter()
    .filter(|(id, cur)| tr.desired_map.get(*id) != Some(*cur) || !client.has_live_peer(**id))
    .map(|(id, _)| *id)
    .collect();
  for id in client.peer_ids() {
    if (!tr.desired_map.contains_key(&id) || !client.has_live_peer(id)) && !evict_li.contains(&id) {
      evict_li.push(id);
    }
  }
  for id in evict_li {
    tr.connected_map.remove(&id);
    let _ = client.remove_peer(id);
  }
  let now = Instant::now();
  let mut dial_li = Vec::new();
  for m in active_li {
    let Some(sock) = member_data_addr(&m) else {
      continue;
    };
    let target = (m.incarnation, sock);
    let already_ready = tr.desired_map.get(&m.id) == Some(&target)
      && tr.connected_map.get(&m.id) == Some(&target)
      && client.has_live_peer(m.id);
    let in_cooldown = tr
      .connect_fail_until
      .get(&m.id)
      .is_some_and(|&until| now < until);
    if !already_ready && !in_cooldown {
      dial_li.push((m, sock));
    }
  }
  dial_li
}

/// Reconciles `KvRpcClient` peer connections against adopted [`TopoSnapshot`] members (`IF89`).
pub async fn sync_peer_pool<S: KvLocalStore + 'static>(
  client: &KvRpcClient<PlatDriver, S>,
  ep: &PlainEndpoint<PlatDriver>,
  self_node: NodeId,
  tracked: &Rc<RefCell<TrackedPeers>>,
  snap: &TopoSnapshot,
) {
  if snap.ver.0 < client.topo_ver() {
    return;
  }
  let dial_li = prepare_peer_pool_sync(client, self_node, tracked, snap);
  for (m, sock) in dial_li {
    let target = (m.incarnation, sock);
    let Ok(Ok(conn)) = timeout(CONNECT_TIMEOUT, ep.connect(sock)).await else {
      tracked
        .borrow_mut()
        .connect_fail_until
        .insert(m.id, Instant::now() + PEER_CONNECT_COOLDOWN);
      continue;
    };
    let still_desired = tracked.borrow().desired_map.get(&m.id) == Some(&target);
    let still_adopted = client.routable_members().iter().any(|cur| {
      cur.id == m.id && cur.incarnation == m.incarnation && member_data_addr(cur) == Some(sock)
    });
    if still_desired && still_adopted {
      let _ = client.add_peer(m.id, RpcClient::new(conn));
      let mut tr = tracked.borrow_mut();
      tr.connected_map.insert(m.id, target);
      tr.connect_fail_until.remove(&m.id);
    } else {
      drop(conn);
    }
  }
}

fn sync_peer_pool_nonblocking<S: KvLocalStore + 'static>(
  client: &Rc<KvRpcClient<PlatDriver, S>>,
  ep: &Rc<PlainEndpoint<PlatDriver>>,
  self_node: NodeId,
  tracked: &Rc<RefCell<TrackedPeers>>,
  snap: &TopoSnapshot,
) {
  if snap.ver.0 < client.topo_ver() {
    return;
  }
  let dial_li = prepare_peer_pool_sync(client, self_node, tracked, snap);
  for (m, sock) in dial_li {
    if !tracked.borrow_mut().connect_inflight.insert(m.id) {
      continue;
    }
    let target = (m.incarnation, sock);
    let t_client = Rc::clone(client);
    let t_ep = Rc::clone(ep);
    let t_tracked = Rc::clone(tracked);
    if try_spawn_local_in(BACKGROUND_GROUP, async move {
      let _guard = InflightConnectGuard {
        id: m.id,
        tracked: Rc::clone(&t_tracked),
      };
      let Ok(Ok(conn)) = timeout(CONNECT_TIMEOUT, t_ep.connect(sock)).await else {
        t_tracked
          .borrow_mut()
          .connect_fail_until
          .insert(m.id, Instant::now() + PEER_CONNECT_COOLDOWN);
        return Ok::<(), Error>(());
      };
      let still_desired = t_tracked.borrow().desired_map.get(&m.id) == Some(&target);
      let still_adopted = t_client.routable_members().iter().any(|cur| {
        cur.id == m.id && cur.incarnation == m.incarnation && member_data_addr(cur) == Some(sock)
      });
      if still_desired && still_adopted {
        let _ = t_client.add_peer(m.id, RpcClient::new(conn));
        let mut tr = t_tracked.borrow_mut();
        tr.connected_map.insert(m.id, target);
        tr.connect_fail_until.remove(&m.id);
      } else {
        drop(conn);
      }
      Ok::<(), Error>(())
    })
    .is_err()
    {
      tracked.borrow_mut().connect_inflight.remove(&m.id);
    }
  }
}

/// Builds a pure-remote `ClusterRouter` + `KvRpcClient` verified against `seed_addr_li` (`IF89`).
pub async fn build_remote_kv_client(
  node_id: u32,
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
) -> Result<(
  Rc<KvRpcClient<PlatDriver, NodeLocalKv>>,
  Rc<PlainEndpoint<PlatDriver>>,
  Rc<RefCell<TrackedPeers>>,
)> {
  let spi_node = cluster_spi_node_id(node_id)?;
  let (shard_count, snap) = fetch_snapshot_from_seeds(seed_addr_li, core_idx).await?;
  if !snap
    .member_li
    .iter()
    .any(|m| m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA))
  {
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
  let target = target_for_kv_client(&snap, seed_addr_li, None);
  let ep = bind_client_ep_for(core_idx, target)?;
  let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
  sync_peer_pool(&client, &ep, spi_node, &tracked, &snap).await;
  let has_connected = snap
    .member_li
    .iter()
    .filter(|m| {
      m.id != spi_node && m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA)
    })
    .any(|m| client.has_peer(m.id));
  if !has_connected {
    return Err(Error::Server(String::from(
      "failed to connect to any active DATA storage peer",
    )));
  }
  Ok((client, ep, tracked))
}

enum SeedPollOutcome {
  Payload(Box<TopoSyncPayload>),
  Failed,
}

async fn poll_any_seed_cached(
  cache: &mut SeedConnCache,
  core_idx: usize,
  seed_addr_li: &[SocketAddr],
  min_ver: u64,
  wait_ms: u64,
  seed_cursor: &mut usize,
) -> SeedPollOutcome {
  if seed_addr_li.is_empty() {
    return SeedPollOutcome::Failed;
  }
  let start_idx = *seed_cursor;
  let len = seed_addr_li.len();
  let (mut had_transport_err, mut tried_any, now) = (false, false, Instant::now());
  let mut lag_unchanged: Option<TopoSyncPayload> = None;
  for off in 0..len {
    let idx = (start_idx + off) % len;
    let addr = seed_addr_li[idx];
    if cache.fail_until.get(&addr).is_some_and(|&dl| now < dl) && (off + 1 < len || tried_any) {
      continue;
    }
    tried_any = true;
    let cur_wait = if off == 0 { wait_ms } else { 0 };
    let method = if min_ver == 0 && cur_wait == 0 {
      M_TOPO_SNAPSHOT
    } else {
      M_TOPO_WAIT_UPDATE
    };
    let req = WireSnapReq {
      min_ver,
      wait_ms: cur_wait,
    };
    let wait_dur = Duration::from_millis(cur_wait.saturating_add(800));
    let Ok(rpc) = cache.get_or_connect(core_idx, addr).await else {
      cache.invalidate(addr);
      had_transport_err = true;
      continue;
    };
    match timeout(
      wait_dur,
      rpc.unary_with_opts::<WireSnapReq, WireSyncResp>(
        SVC_TOPO,
        method,
        &req,
        CallOpts::default().with_timeout(wait_dur),
      ),
    )
    .await
    {
      Ok(Ok(wire)) => match wire_to_sync_payload(wire) {
        Ok(TopoSyncPayload::Unchanged { ver, shard_count }) if min_ver > 0 && ver < min_ver => {
          lag_unchanged.get_or_insert(TopoSyncPayload::Unchanged { ver, shard_count });
        }
        Ok(payload) => {
          *seed_cursor = idx;
          return SeedPollOutcome::Payload(Box::new(payload));
        }
        Err(_) => had_transport_err = true,
      },
      Ok(Err(RpcErr::Closed | RpcErr::Transport(_) | RpcErr::Timeout)) | Err(_) => {
        had_transport_err = true;
        cache.invalidate(addr);
      }
      Ok(Err(_)) => had_transport_err = true,
    }
  }
  if let Some(p) = lag_unchanged
    && (wait_ms == 0 || !had_transport_err)
  {
    return SeedPollOutcome::Payload(Box::new(p));
  }
  SeedPollOutcome::Failed
}

struct SyncApplyCtx<'a, S: KvLocalStore + 'static> {
  client: &'a Rc<KvRpcClient<PlatDriver, S>>,
  ep: &'a Rc<PlainEndpoint<PlatDriver>>,
  self_node: NodeId,
  tracked: &'a Rc<RefCell<TrackedPeers>>,
  local_topo: Option<&'a NodeTopoCoord>,
  seed_cache: &'a mut SeedConnCache,
  core_idx: usize,
  seed_addr_li: &'a [SocketAddr],
}

async fn apply_sync_payload<S: KvLocalStore + 'static>(
  ctx: &mut SyncApplyCtx<'_, S>,
  payload: TopoSyncPayload,
  from_local: bool,
) -> Option<TopoSnapshot> {
  match payload {
    TopoSyncPayload::Unchanged { .. } => None,
    TopoSyncPayload::Deltas { delta_li, .. } => {
      let mut adopted = false;
      let mut need_snapshot = false;
      for delta in delta_li {
        match ctx.client.apply_ordered(delta) {
          Ok(ApplyOutcome::Applied(applied_li)) if !applied_li.is_empty() => adopted = true,
          Ok(ApplyOutcome::BufferedGap { .. }) | Err(_) => {
            need_snapshot = true;
            break;
          }
          Ok(ApplyOutcome::Applied(_) | ApplyOutcome::IgnoredStale) => {}
        }
      }
      if need_snapshot {
        if from_local
          && let Some(lt) = ctx.local_topo
          && let Ok((_, _, snap)) = lt.build_snapshot().await
          && matches!(ctx.client.install_snapshot(&snap), Ok(true))
        {
          sync_peer_pool_nonblocking(ctx.client, ctx.ep, ctx.self_node, ctx.tracked, &snap);
          return Some(snap);
        }
        let mut snap_cursor = 0_usize;
        if let SeedPollOutcome::Payload(box_p) = poll_any_seed_cached(
          ctx.seed_cache,
          ctx.core_idx,
          ctx.seed_addr_li,
          0,
          0,
          &mut snap_cursor,
        )
        .await
          && let TopoSyncPayload::Snapshot {
            shard_count, snap, ..
          } = *box_p
        {
          if let Some(lt) = ctx.local_topo {
            lt.merge_snapshot(shard_count, snap.clone()).await;
          }
          if matches!(ctx.client.install_snapshot(&snap), Ok(true)) {
            sync_peer_pool_nonblocking(ctx.client, ctx.ep, ctx.self_node, ctx.tracked, &snap);
            return Some(snap);
          }
        }
        if !from_local
          && let Some(lt) = ctx.local_topo
          && let Ok((_, _, snap)) = lt.build_snapshot().await
          && matches!(ctx.client.install_snapshot(&snap), Ok(true))
        {
          sync_peer_pool_nonblocking(ctx.client, ctx.ep, ctx.self_node, ctx.tracked, &snap);
          return Some(snap);
        }
      }
      if adopted {
        let snap = ctx.client.topo_snapshot();
        if !from_local && let Some(lt) = ctx.local_topo {
          lt.merge_snapshot(0, snap.clone()).await;
        }
        sync_peer_pool_nonblocking(ctx.client, ctx.ep, ctx.self_node, ctx.tracked, &snap);
        return Some(snap);
      }
      None
    }
    TopoSyncPayload::Snapshot {
      shard_count, snap, ..
    } => {
      if !from_local && let Some(lt) = ctx.local_topo {
        lt.merge_snapshot(shard_count, snap.clone()).await;
      }
      if matches!(ctx.client.install_snapshot(&snap), Ok(true)) {
        sync_peer_pool_nonblocking(ctx.client, ctx.ep, ctx.self_node, ctx.tracked, &snap);
        return Some(snap);
      }
      None
    }
  }
}

/// Arguments bundling peer-sync state for [`spawn_topo_sync_loops`].
pub struct TopoSyncArgs<S: KvLocalStore + 'static> {
  pub client: Rc<KvRpcClient<PlatDriver, S>>,
  pub ep: Rc<PlainEndpoint<PlatDriver>>,
  pub self_node: NodeId,
  pub seed_addrs: Vec<SocketAddr>,
  pub tracked: Rc<RefCell<TrackedPeers>>,
  pub local_topo: Option<NodeTopoCoord>,
}

/// Spawns single-core serial topology refresh + long-poll subscriber reconciliation (`IF89` + `IF186`).
pub fn spawn_topo_sync_loops<S: KvLocalStore + 'static>(
  args: TopoSyncArgs<S>,
  stop: &Shutdown,
) -> Result<Vec<ListenerHandle>> {
  let TopoSyncArgs {
    client,
    ep,
    self_node,
    seed_addrs: seed_addr_li,
    tracked,
    local_topo,
  } = args;
  if seed_addr_li.is_empty() && local_topo.is_none() {
    return Ok(Vec::new());
  }
  let (has_local, hb_client, hb_seeds, loop_stop) = (
    local_topo.is_some(),
    Rc::clone(&client),
    seed_addr_li.clone(),
    stop.clone(),
  );
  let handle =
    try_spawn_local_in(BACKGROUND_GROUP, async move {
      let (
        mut seed_cache,
        mut remote_backoff_ms,
        mut remote_next_poll_at,
        mut seed_cursor,
        core_idx,
      ) = (
        SeedConnCache::new(),
        0_u64,
        None::<Instant>,
        0_usize,
        0_usize,
      );
      let (mut local_min_ver, mut remote_min_ver) = (client.topo_ver(), client.topo_ver());
      enum StepAction {
        Stop,
        Refresh(u64),
        Payload {
          from_remote: bool,
          payload: Box<TopoSyncPayload>,
        },
        RemoteFailed,
      }
      loop {
        if loop_stop.hit() {
          break;
        }
        let cur_ver = client.topo_ver();
        local_min_ver = local_min_ver.max(cur_ver);
        remote_min_ver = remote_min_ver.max(cur_ver);
        let step = {
          let refresh_fut = client.next_topo_refresh();
          let local_fut = async {
            match local_topo.as_ref() {
              Some(lt) => {
                lt.wait_for_sync(local_min_ver, Duration::from_millis(LONG_POLL_WAIT_MS))
                  .await
              }
              None => pending().await,
            }
          };
          let mut next_cursor = seed_cursor;
          let remote_fut = async {
            if seed_addr_li.is_empty() {
              return pending().await;
            }
            if let Some(dl) = remote_next_poll_at {
              let rem = dl.saturating_duration_since(Instant::now());
              if !rem.is_zero() {
                sleep(rem).await;
              }
            }
            poll_any_seed_cached(
              &mut seed_cache,
              core_idx,
              &seed_addr_li,
              remote_min_ver,
              LONG_POLL_WAIT_MS,
              &mut next_cursor,
            )
            .await
          };
          match select(
            loop_stop.wait(),
            select(refresh_fut, select(local_fut, remote_fut)),
          )
          .await
          {
            Either::Left(())
            | Either::Right(Either::Left(None))
            | Either::Right(Either::Right(Either::Left(Err(_)))) => StepAction::Stop,
            Either::Right(Either::Left(Some((req_id, _)))) => StepAction::Refresh(req_id),
            Either::Right(Either::Right(Either::Left(Ok(p)))) => StepAction::Payload {
              from_remote: false,
              payload: Box::new(p),
            },
            Either::Right(Either::Right(Either::Right(SeedPollOutcome::Payload(p)))) => {
              seed_cursor = next_cursor;
              StepAction::Payload {
                from_remote: true,
                payload: p,
              }
            }
            Either::Right(Either::Right(Either::Right(SeedPollOutcome::Failed))) => {
              seed_cursor = next_cursor;
              StepAction::RemoteFailed
            }
          }
        };
        match step {
          StepAction::Stop => break,
          StepAction::Refresh(req_id) => {
            let mut snap_opt = None;
            if let Some(ref lt) = local_topo
              && let Ok((_, _, snap)) = lt.build_snapshot().await
              && matches!(client.install_snapshot(&snap), Ok(true))
            {
              sync_peer_pool_nonblocking(&client, &ep, self_node, &tracked, &snap);
              snap_opt = Some(snap);
            }
            if !seed_addr_li.is_empty()
              && let SeedPollOutcome::Payload(payload) = poll_any_seed_cached(
                &mut seed_cache,
                core_idx,
                &seed_addr_li,
                client.topo_ver(),
                0,
                &mut seed_cursor,
              )
              .await
            {
              remote_backoff_ms = 0;
              remote_next_poll_at = None;
              let mut ctx = SyncApplyCtx {
                client: &client,
                ep: &ep,
                self_node,
                tracked: &tracked,
                local_topo: local_topo.as_ref(),
                seed_cache: &mut seed_cache,
                core_idx,
                seed_addr_li: &seed_addr_li,
              };
              if let Some(adopted) = apply_sync_payload(&mut ctx, *payload, false).await {
                snap_opt = Some(adopted);
              } else if snap_opt.is_none() {
                snap_opt = Some(client.topo_snapshot());
              }
            }
            if peer_pool_needs_sync(&client, self_node, &tracked) {
              let snap = client.topo_snapshot();
              sync_peer_pool_nonblocking(&client, &ep, self_node, &tracked, &snap);
            }
            client.finish_topo_refresh_snapshot(req_id, snap_opt);
          }
          StepAction::Payload {
            from_remote,
            payload,
          } => {
            if from_remote {
              remote_backoff_ms = 0;
              remote_next_poll_at = None;
            }
            let v_opt = match &*payload {
              TopoSyncPayload::Deltas { ver, .. } | TopoSyncPayload::Snapshot { ver, .. } => {
                Some(*ver)
              }
              TopoSyncPayload::Unchanged { .. } => None,
            };
            if let Some(ver) = v_opt {
              if from_remote {
                remote_min_ver = remote_min_ver.max(ver);
              } else {
                local_min_ver = local_min_ver.max(ver);
              }
              let mut ctx = SyncApplyCtx {
                client: &client,
                ep: &ep,
                self_node,
                tracked: &tracked,
                local_topo: local_topo.as_ref(),
                seed_cache: &mut seed_cache,
                core_idx,
                seed_addr_li: &seed_addr_li,
              };
              let _ = apply_sync_payload(&mut ctx, *payload, !from_remote).await;
            }
          }
          StepAction::RemoteFailed => {
            seed_cursor = seed_cursor.wrapping_add(1);
            remote_backoff_ms = if remote_backoff_ms == 0 {
              BASE_RETRY_BACKOFF_MS
            } else {
              remote_backoff_ms
                .saturating_mul(2)
                .min(MAX_RETRY_BACKOFF_MS)
            };
            remote_next_poll_at = Some(Instant::now() + Duration::from_millis(remote_backoff_ms));
          }
        }
        if peer_pool_needs_sync(&client, self_node, &tracked) {
          let snap = client.topo_snapshot();
          sync_peer_pool_nonblocking(&client, &ep, self_node, &tracked, &snap);
        }
      }
      client.close_topo_refresh();
      seed_cache.clear();
      Ok(())
    })
    .map_err(|err| Error::Server(format!("failed to spawn topo sync loop: {err}")))?;
  let mut handles = vec![handle];
  if has_local && !hb_seeds.is_empty() {
    let hb_stop = stop.clone();
    let hb_handle = try_spawn_local_in(BACKGROUND_GROUP, async move {
      let (mut hb_cache, mut backoff_map) = (SeedConnCache::new(), HashMap::new());
      loop {
        if hb_stop.hit() {
          break;
        }
        let inc_opt = hb_client
          .topo_snapshot()
          .member_li
          .into_iter()
          .find(|m| m.id == self_node && m.state != MemberState::Down)
          .map(|m| m.incarnation);
        if let Some(inc) = inc_opt {
          let fut = send_heartbeats_to_seeds(
            &mut hb_cache,
            &mut backoff_map,
            0,
            &hb_seeds,
            self_node.0,
            inc,
          );
          if matches!(select(hb_stop.wait(), fut).await, Either::Left(())) {
            break;
          }
        }
        if matches!(
          select(hb_stop.wait(), sleep(HEARTBEAT_INTERVAL)).await,
          Either::Left(())
        ) {
          break;
        }
      }
      hb_cache.clear();
      Ok(())
    })
    .map_err(|err| Error::Server(format!("failed to spawn topo heartbeat loop: {err}")))?;
    handles.push(hb_handle);
  }
  Ok(handles)
}
