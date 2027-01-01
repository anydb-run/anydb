//! Long-poll topology synchronization and heartbeat loop (`IF89` + `IF186`).

#[path = "sync_loop/peer_pool.rs"]
mod peer_pool;
#[cfg(feature = "role-kv")]
#[path = "sync_loop/rejoin.rs"]
mod rejoin;

use core::{
  cell::{Cell, RefCell},
  future::pending,
  pin::pin,
  time::Duration,
};
use std::{net::SocketAddr, rc::Rc, time::Instant};

use anydb_cluster_topo::{ApplyOutcome, TopoSnapshot};
use anydb_kv_rpc::{KvLocalStore, KvRpcClient};
use anydb_net::Shutdown;
use anydb_runtime_meta::ResolvedPeerMtlsCfg;
use anydb_spi_cluster::MemberState;
use anydb_spi_type::{Epoch, NodeEndpointSet, NodeId, ShardId};
use hio::PlatDriver;
use hio_ctrl::{ExpBackoff, KeyedCooldown};
use hio_exec::{Either, cold_pin, select, sleep, try_now_ms, try_now_ns, try_spawn_local_in};
use hio_quic_plain::{PlainConn, PlainEndpoint};
#[cfg(feature = "quic-mtls")]
use hio_rpc::PeerRpcConn;
use hio_rpc::RpcConn;
use hio_sync::Notify;
#[cfg(feature = "quic-mtls")]
pub(in crate::server) use peer_pool::build_remote_kv_client_with_mtls;
#[cfg(all(feature = "quic-mtls", feature = "role-kv"))]
pub(in crate::server) use peer_pool::sync_peer_pool_with_mtls;
use peer_pool::{
  PEER_CONNECT_COOLDOWN, PeerDialEndpoint, peer_pool_needs_sync, sync_peer_pool_nonblocking,
  sync_peer_pool_refresh_fast,
};
pub use peer_pool::{
  TrackedPeers, build_remote_kv_client, sync_peer_pool, sync_peer_pool_on_refresh,
  target_for_kv_client,
};

use super::{
  TopoSeedPollOutcome, TopoSeedPollReq,
  heartbeat::{HEARTBEAT_INTERVAL, send_heartbeats_to_seeds},
  poll_topo_seed_once,
  seeds::SeedConnCache,
};
#[cfg(feature = "quic-mtls")]
use crate::server::peer_mtls::PeerClientEndpoint;
use crate::{
  error::{Error, Result},
  server::{
    bootstrap::ListenerHandle,
    node_topo::{NodeTopoCoord, TopoSyncPayload, TopoWaitErr},
    sched::BACKGROUND_GROUP,
  },
};

const BASE_RETRY_BACKOFF_MS: u64 = 100;
const MAX_RETRY_BACKOFF_MS: u64 = 500;
const LONG_POLL_WAIT_MS: u64 = 2_000;
const PEER_HEALTH_CHECK_INTERVAL: Duration = Duration::from_secs(5);

fn self_incarnation_from_snap(snap: &TopoSnapshot, self_node: NodeId) -> Option<u64> {
  snap
    .member_li
    .iter()
    .find(|m| m.id == self_node && m.state != MemberState::Down)
    .map(|m| m.incarnation)
}

/// Periodically checks member-peer health and resolves once the next reconnect window elapses.
async fn peer_resync_tick<S: KvLocalStore + 'static, C: RpcConn + 'static>(
  client: &Rc<KvRpcClient<PlatDriver, S, C>>,
  self_node: NodeId,
  tracked: &Rc<RefCell<TrackedPeers>>,
) {
  loop {
    let pending_reconnect = tracked.borrow().has_reconnect_pending();
    if pending_reconnect || peer_pool_needs_sync(client, self_node, tracked) {
      break;
    }
    sleep(PEER_HEALTH_CHECK_INTERVAL).await;
  }
  let now_ns = try_now_ns().unwrap_or_default();
  let wait = tracked
    .borrow()
    .next_reconnect_wait(now_ns, PEER_CONNECT_COOLDOWN);
  sleep(wait).await;
}

struct SyncApplyCtx<'a, S: KvLocalStore + 'static, C: RpcConn + 'static, E: PeerDialEndpoint<C>> {
  client: &'a Rc<KvRpcClient<PlatDriver, S, C>>,
  ep: &'a E,
  self_node: NodeId,
  tracked: &'a Rc<RefCell<TrackedPeers>>,
  local_topo: Option<&'a NodeTopoCoord>,
  seed_addr_li: &'a [SocketAddr],
  self_inc_state: &'a Rc<Cell<(u64, Option<u64>)>>,
}

impl<S: KvLocalStore + 'static, C: RpcConn + 'static, E: PeerDialEndpoint<C>>
  SyncApplyCtx<'_, S, C, E>
{
  fn record_self_inc(&self, snap: &TopoSnapshot) {
    self
      .self_inc_state
      .set((snap.ver.0, self_incarnation_from_snap(snap, self.self_node)));
  }

  fn install_snapshot(&self, snap: &TopoSnapshot) -> Result<bool> {
    let installed = self.client.install_snapshot(snap).map_err(|err| {
      Error::Server(format!(
        "sync_loop install_snapshot (ver={}): {err}",
        snap.ver.0
      ))
    })?;
    if installed {
      self.record_self_inc(snap);
      sync_peer_pool_nonblocking(self.client, self.ep, self.self_node, self.tracked, snap);
    }
    Ok(installed)
  }

  async fn local_install(&self) -> Result<Option<TopoSnapshot>> {
    let Some(lt) = self.local_topo else {
      return Ok(None);
    };
    let (_, _, snap) = lt
      .build_snapshot()
      .await
      .map_err(|err| Error::Server(format!("sync_loop local build_snapshot: {err}")))?;
    Ok(self.install_snapshot(&snap)?.then_some(snap))
  }

  async fn apply_sync_payload(
    &self,
    seed_cache: &mut SeedConnCache,
    core_idx: usize,
    payload: TopoSyncPayload,
    from_local: bool,
  ) -> Result<Option<TopoSnapshot>> {
    match payload {
      TopoSyncPayload::Unchanged { .. } => Ok(None),
      TopoSyncPayload::Deltas { ver, delta_li, .. } => {
        let (mut adopted, mut need_snapshot) = (false, false);
        let mut delta_err: Option<Error> = None;
        for delta in delta_li {
          let dver = delta.ver.0;
          match self.client.apply_ordered(delta) {
            Ok(ApplyOutcome::Applied(li)) if !li.is_empty() => adopted = true,
            Ok(ApplyOutcome::BufferedGap {
              missing_from,
              missing_to,
            }) => {
              log::debug!(
                "sync_loop delta gap at ver={dver} (missing {}..={}); fetching snapshot",
                missing_from.0,
                missing_to.0
              );
              need_snapshot = true;
              break;
            }
            Err(err) => {
              log::warn!(
                "sync_loop apply_ordered failed (ver={dver}, from_local={from_local}): {err}"
              );
              delta_err = Some(Error::Server(format!(
                "sync_loop apply_ordered (ver={dver}): {err}"
              )));
              need_snapshot = true;
              break;
            }
            Ok(ApplyOutcome::Applied(_) | ApplyOutcome::IgnoredStale) => {}
          }
        }
        if need_snapshot {
          if from_local && let Some(s) = self.local_install().await? {
            seed_cache.observe_snapshot(&s);
            return Ok(Some(s));
          }
          let mut snap_cursor = 0_usize;
          let outcome = poll_topo_seed_once(
            seed_cache,
            TopoSeedPollReq {
              core_idx,
              endpoints: None,
              seed_addrs: self.seed_addr_li,
              min_ver: 0,
              wait_ms: 0,
            },
            &mut snap_cursor,
          )
          .await;
          let is_failed = matches!(outcome, TopoSeedPollOutcome::Failed);
          if let TopoSeedPollOutcome::Payload(box_p) = outcome
            && let TopoSyncPayload::Snapshot {
              shard_count, snap, ..
            } = *box_p
          {
            let installed = self.install_snapshot(&snap)?;
            seed_cache.observe_snapshot(&snap);
            if let Some(lt) = self.local_topo {
              lt.merge_snapshot(shard_count, snap.clone()).await;
            }
            if installed {
              return Ok(Some(snap));
            }
          }
          if !from_local && let Some(s) = self.local_install().await? {
            seed_cache.observe_snapshot(&s);
            return Ok(Some(s));
          }
          if let Some(err) = delta_err {
            return Err(err);
          }
          if is_failed && !self.seed_addr_li.is_empty() {
            return Err(Error::Server(format!(
              "sync_loop failed to fetch recovery snapshot for delta payload ver={ver}"
            )));
          }
        }
        if adopted {
          let snap = self.client.topo_snapshot();
          seed_cache.observe_snapshot(&snap);
          self.record_self_inc(&snap);
          if !from_local && let Some(lt) = self.local_topo {
            lt.merge_snapshot(0, snap.clone()).await;
          }
          sync_peer_pool_nonblocking(self.client, self.ep, self.self_node, self.tracked, &snap);
          return Ok(Some(snap));
        }
        Ok(None)
      }
      TopoSyncPayload::Snapshot {
        shard_count, snap, ..
      } => {
        let installed = self.install_snapshot(&snap)?;
        seed_cache.observe_snapshot(&snap);
        if !from_local && let Some(lt) = self.local_topo {
          lt.merge_snapshot(shard_count, snap.clone()).await;
        }
        Ok(installed.then_some(snap))
      }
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

/// Arguments bundling mixed plaintext/mTLS peer-sync state for [`spawn_topo_sync_loops_with_mtls`].
#[cfg(feature = "quic-mtls")]
pub(in crate::server) struct PeerTopoSyncArgs<S: KvLocalStore + 'static> {
  pub client: Rc<KvRpcClient<PlatDriver, S, PeerRpcConn<PlatDriver>>>,
  pub ep: Rc<PeerClientEndpoint<PlatDriver>>,
  pub self_node: NodeId,
  pub seed_addrs: Vec<SocketAddr>,
  pub tracked: Rc<RefCell<TrackedPeers>>,
  pub local_topo: Option<NodeTopoCoord>,
  pub peer_mtls: Option<ResolvedPeerMtlsCfg>,
  pub endpoints: Option<NodeEndpointSet>,
}

struct SyncLoopStart<S: KvLocalStore + 'static, C: RpcConn + 'static, E: PeerDialEndpoint<C>> {
  client: Rc<KvRpcClient<PlatDriver, S, C>>,
  ep: E,
  self_node: NodeId,
  seed_addrs: Vec<SocketAddr>,
  tracked: Rc<RefCell<TrackedPeers>>,
  local_topo: Option<NodeTopoCoord>,
  peer_mtls: Option<ResolvedPeerMtlsCfg>,
  endpoints: Option<NodeEndpointSet>,
  commit_wake: Option<Rc<Notify>>,
}

type LocalShardState = (bool, Option<Epoch>);

fn capture_local_shards<S: KvLocalStore + 'static, C: RpcConn + 'static>(
  client: &KvRpcClient<PlatDriver, S, C>,
) -> Vec<LocalShardState> {
  let shard_cnt = client.shard_count();
  let now_ms = try_now_ms().unwrap_or(0);
  let mut out = Vec::with_capacity(usize::try_from(shard_cnt).unwrap_or(0));
  for sid in 0..shard_cnt {
    let entry = client
      .route_shard(ShardId(u64::from(sid)), now_ms)
      .map_or((false, None), |t| (t.is_local, t.shard_epoch));
    out.push(entry);
  }
  out
}

fn refresh_acquired_local_shards<S: KvLocalStore + 'static, C: RpcConn + 'static>(
  client: &KvRpcClient<PlatDriver, S, C>,
  prev: &mut Vec<LocalShardState>,
) -> bool {
  let shard_cnt = client.shard_count();
  let target_len = usize::try_from(shard_cnt).unwrap_or(0);
  if prev.len() != target_len {
    prev.resize(target_len, (false, None));
  }
  let now_ms = try_now_ms().unwrap_or(0);
  let mut acquired = false;
  for sid in 0..shard_cnt {
    let cur = client
      .route_shard(ShardId(u64::from(sid)), now_ms)
      .map_or((false, None), |t| (t.is_local, t.shard_epoch));
    if let Some(slot) = prev.get_mut(usize::try_from(sid).unwrap_or(usize::MAX)) {
      if cur.0 && cur != *slot {
        acquired = true;
      }
      *slot = cur;
    }
  }
  acquired
}

/// Spawns single-core serial topology refresh + long-poll subscriber reconciliation (`IF89` + `IF186`).
pub fn spawn_topo_sync_loops<S: KvLocalStore + 'static>(
  args: TopoSyncArgs<S>,
  stop: &Shutdown,
) -> Result<Vec<ListenerHandle>> {
  spawn_topo_sync_loops_with_wake(args, None, stop)
}

/// Spawns topology sync loops and notifies `commit_wake` once a client topology update installs.
pub(in crate::server) fn spawn_topo_sync_loops_with_wake<S: KvLocalStore + 'static>(
  args: TopoSyncArgs<S>,
  commit_wake: Option<Rc<Notify>>,
  stop: &Shutdown,
) -> Result<Vec<ListenerHandle>> {
  spawn_topo_sync_loops_inner(
    SyncLoopStart::<S, PlainConn<PlatDriver>, Rc<PlainEndpoint<PlatDriver>>> {
      client: args.client,
      ep: args.ep,
      self_node: args.self_node,
      seed_addrs: args.seed_addrs,
      tracked: args.tracked,
      local_topo: args.local_topo,
      peer_mtls: None,
      endpoints: None,
      commit_wake,
    },
    stop,
  )
}

/// Spawns single-core serial topology refresh + long-poll subscriber reconciliation with
/// mixed plaintext/mTLS seed and peer dialing (`G11`).
#[cfg(feature = "quic-mtls")]
pub(in crate::server) fn spawn_topo_sync_loops_with_mtls<S: KvLocalStore + 'static>(
  args: PeerTopoSyncArgs<S>,
  stop: &Shutdown,
) -> Result<Vec<ListenerHandle>> {
  spawn_topo_sync_loops_with_mtls_and_wake(args, None, stop)
}

/// Spawns mixed plaintext/mTLS topology sync loops and notifies `commit_wake` on client updates.
#[cfg(feature = "quic-mtls")]
pub(in crate::server) fn spawn_topo_sync_loops_with_mtls_and_wake<S: KvLocalStore + 'static>(
  args: PeerTopoSyncArgs<S>,
  commit_wake: Option<Rc<Notify>>,
  stop: &Shutdown,
) -> Result<Vec<ListenerHandle>> {
  spawn_topo_sync_loops_inner(
    SyncLoopStart::<S, PeerRpcConn<PlatDriver>, Rc<PeerClientEndpoint<PlatDriver>>> {
      client: args.client,
      ep: args.ep,
      self_node: args.self_node,
      seed_addrs: args.seed_addrs,
      tracked: args.tracked,
      local_topo: args.local_topo,
      peer_mtls: args.peer_mtls,
      endpoints: args.endpoints,
      commit_wake,
    },
    stop,
  )
}

fn spawn_topo_sync_loops_inner<
  S: KvLocalStore + 'static,
  C: RpcConn + 'static,
  E: PeerDialEndpoint<C>,
>(
  args: SyncLoopStart<S, C, E>,
  stop: &Shutdown,
) -> Result<Vec<ListenerHandle>> {
  let (client, ep, self_node) = (args.client, args.ep, args.self_node);
  let (seed_addr_li, tracked, local_topo) = (args.seed_addrs, args.tracked, args.local_topo);
  let (peer_mtls, endpoints, commit_wake) = (args.peer_mtls, args.endpoints, args.commit_wake);
  if seed_addr_li.is_empty() && local_topo.is_none() {
    return Ok(Vec::new());
  }
  #[cfg(feature = "role-kv")]
  let hb_local_topo = local_topo.clone();
  let (has_local, hb_client, hb_seeds, loop_stop) = (
    local_topo.is_some(),
    Rc::clone(&client),
    seed_addr_li.clone(),
    stop.clone(),
  );
  let (hb_mtls, hb_endpoints) = (peer_mtls.clone(), endpoints.clone());
  let self_inc_state = Rc::new(Cell::new((u64::MAX, None::<u64>)));
  let sync_self_inc = Rc::clone(&self_inc_state);
  let handle = try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      let mut seed_cache = SeedConnCache::new().with_peer_mtls(peer_mtls, endpoints);
    seed_cache.set_self_node(self_node);
      seed_cache.observe_snapshot(&client.topo_snapshot());
      let mut prev_local_shards = commit_wake
        .is_some()
        .then(|| capture_local_shards(&client));
      let mut remote_backoff = ExpBackoff::from_duration(
        Duration::from_millis(BASE_RETRY_BACKOFF_MS),
        Duration::from_millis(MAX_RETRY_BACKOFF_MS),
      )
      .state();
      let (mut remote_next_poll_at, mut seed_cursor) = (None::<Instant>, 0_usize);
      let core_idx = 0_usize;
      let apply_ctx = SyncApplyCtx {
        client: &client,
        ep: &ep,
        self_node,
        tracked: &tracked,
        local_topo: local_topo.as_ref(),
        seed_addr_li: &seed_addr_li,
        self_inc_state: &sync_self_inc,
      };
      enum StepAction {
        Stop,
        Refresh(u64),
        Payload(bool, Box<TopoSyncPayload>),
        RemoteFailed,
        PeerResync,
      }
      while !loop_stop.hit() {
        let (cur_ver, mut next_cursor) = (client.topo_ver(), seed_cursor);
        let step = {
          let local_fut = async {
            let Some(lt) = local_topo.as_ref() else {
              return pending().await;
            };
            loop {
              match lt.wait_for_sync(cur_ver, Duration::from_secs(10)).await {
                Ok(TopoSyncPayload::Unchanged { .. }) => {}
                Ok(payload) => return Ok(payload),
                Err(TopoWaitErr::TooManyWaiters) => {
                  sleep(Duration::from_millis(50)).await;
                }
                Err(err) => return Err(err),
              }
            }
          };
          let remote_fut = async {
            if seed_addr_li.is_empty() {
              return pending().await;
            }
            if let Some(rem) = remote_next_poll_at
              .map(|dl| dl.saturating_duration_since(Instant::now()))
              .filter(|r| !r.is_zero())
            {
              sleep(rem).await;
            }
            // Peer reconnect wakeups are serviced inline so they never cancel an in-flight
            // control-plane long poll, which would otherwise restart `CONNECT_TIMEOUT` dials
            // against dead `CONTROL` candidates on every resync window.
            let mut poll = pin!(poll_topo_seed_once(
              &mut seed_cache,
              TopoSeedPollReq {
                core_idx,
                endpoints: None,
                seed_addrs: &seed_addr_li,
                min_ver: cur_ver,
                wait_ms: LONG_POLL_WAIT_MS,
              },
              &mut next_cursor,
            ));
            loop {
              match select(
                poll.as_mut(),
                peer_resync_tick(&client, self_node, &tracked),
              )
              .await
              {
                Either::Left(outcome) => return outcome,
                Either::Right(()) => {
                  sync_peer_pool_nonblocking(
                    &client,
                    &ep,
                    self_node,
                    &tracked,
                    &client.topo_snapshot(),
                  );
                }
              }
            }
          };
          let resync_fut = async {
            if !seed_addr_li.is_empty() {
              return pending().await;
            }
            peer_resync_tick(&client, self_node, &tracked).await;
          };
          match select(
            loop_stop.wait(),
            select(
              client.next_topo_refresh(),
              select(local_fut, select(remote_fut, resync_fut)),
            ),
          )
          .await
          {
            Either::Left(())
            | Either::Right(Either::Left(None))
            | Either::Right(Either::Right(Either::Left(Err(_)))) => StepAction::Stop,
            Either::Right(Either::Left(Some((req_id, _)))) => StepAction::Refresh(req_id),
            Either::Right(Either::Right(Either::Left(Ok(p)))) => {
              StepAction::Payload(false, Box::new(p))
            }
            Either::Right(Either::Right(Either::Right(Either::Left(
              TopoSeedPollOutcome::Payload(p),
            )))) => {
              seed_cursor = next_cursor;
              StepAction::Payload(true, p)
            }
            Either::Right(Either::Right(Either::Right(Either::Left(
              TopoSeedPollOutcome::Failed,
            )))) => {
              seed_cursor = next_cursor;
              StepAction::RemoteFailed
            }
            Either::Right(Either::Right(Either::Right(Either::Right(())))) => StepAction::PeerResync,
          }
        };
        let mut topo_updated = false;
        match step {
          StepAction::Stop => break,
          StepAction::Refresh(req_id) => {
            let mut snap_opt = match apply_ctx.local_install().await {
              Ok(snap) => snap,
              Err(err) => {
                log::warn!("sync_loop refresh local_install failed: {err}");
                None
              }
            };
            if let Some(ref snap) = snap_opt {
              seed_cache.observe_snapshot(snap);
              topo_updated = true;
            }
            if !seed_addr_li.is_empty() {
              let now_ns = try_now_ns().unwrap_or_default();
              seed_cache.deprioritize_closed_data_peers(
                &seed_addr_li,
                self_node,
                |id| client.has_open_peer(id),
                now_ns,
              );
            }
            if !seed_addr_li.is_empty()
              && let TopoSeedPollOutcome::Payload(payload) = poll_topo_seed_once(
                &mut seed_cache,
                TopoSeedPollReq {
                  core_idx,
                  endpoints: None,
                  seed_addrs: &seed_addr_li,
                  min_ver: client.topo_ver(),
                  wait_ms: 0,
                },
                &mut seed_cursor,
              )
              .await
            {
              match apply_ctx
                .apply_sync_payload(&mut seed_cache, core_idx, *payload, false)
                .await
              {
                Ok(applied) => {
                  remote_backoff.reset();
                  remote_next_poll_at = None;
                  topo_updated |= applied.is_some();
                  snap_opt = applied.or_else(|| snap_opt.or_else(|| Some(client.topo_snapshot())));
                }
                Err(err) => {
                  log::warn!("sync_loop refresh apply_sync_payload failed: {err}");
                  seed_cursor = seed_cursor.wrapping_add(1);
                  remote_next_poll_at = Some(Instant::now() + remote_backoff.next_delay());
                  snap_opt = snap_opt.or_else(|| Some(client.topo_snapshot()));
                }
              }
            }
            if peer_pool_needs_sync(&client, self_node, &tracked)
              || tracked.borrow().has_reconnect_pending()
            {
              let fallback_snap = client.topo_snapshot();
              let snap = snap_opt.as_ref().map_or(&fallback_snap, |snap| snap);
              sync_peer_pool_refresh_fast(&client, &ep, self_node, &tracked, snap).await;
            }
            client.finish_topo_refresh_snapshot(req_id, snap_opt);
          }
          StepAction::Payload(from_remote, payload) => {
            if matches!(&*payload, TopoSyncPayload::Unchanged { .. }) {
              if from_remote {
                remote_backoff.reset();
                remote_next_poll_at = None;
              }
            } else {
              match apply_ctx
                .apply_sync_payload(&mut seed_cache, core_idx, *payload, !from_remote)
                .await
              {
                Ok(res) => {
                  if from_remote {
                    remote_backoff.reset();
                    remote_next_poll_at = None;
                  }
                  if res.is_some() {
                    topo_updated = true;
                  } else {
                    log::debug!(
                      "sync_loop ignored stale/empty payload (from_remote={from_remote}, cur_ver={})",
                      client.topo_ver()
                    );
                  }
                }
                Err(err) => {
                  log::warn!(
                    "sync_loop apply_sync_payload failed (from_remote={from_remote}, cur_ver={}): {err}",
                    client.topo_ver()
                  );
                  if from_remote {
                    seed_cursor = seed_cursor.wrapping_add(1);
                    remote_next_poll_at = Some(Instant::now() + remote_backoff.next_delay());
                  }
                }
              }
            }
          }
          StepAction::RemoteFailed => {
            seed_cursor = seed_cursor.wrapping_add(1);
            remote_next_poll_at = Some(Instant::now() + remote_backoff.next_delay());
          }
          StepAction::PeerResync => {}
        }
        if peer_pool_needs_sync(&client, self_node, &tracked) {
          sync_peer_pool_nonblocking(&client, &ep, self_node, &tracked, &client.topo_snapshot());
        }
        // Wake worker dispatch only when this node acquires or advances a local shard epoch.
        if topo_updated
          && let Some(wake) = &commit_wake
          && prev_local_shards
            .as_mut()
            .is_some_and(|prev| refresh_acquired_local_shards(&client, prev))
        {
          wake.notify_one();
        }
      }
      client.close_topo_refresh();
      seed_cache.clear();
      Ok(())
      }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn topo sync loop: {err}")))?;
  let mut handles = vec![handle];
  if has_local && !hb_seeds.is_empty() {
    let hb_stop = stop.clone();
    handles.push(
      try_spawn_local_in(
        BACKGROUND_GROUP,
        cold_pin(move || async move {
          let (mut hb_cache, mut backoff_map) = (
            SeedConnCache::new().with_peer_mtls(hb_mtls, hb_endpoints),
            KeyedCooldown::new(),
          );
          hb_cache.set_self_node(self_node);
          let (mut cached_ver, mut cached_inc) = (u64::MAX, None::<u64>);
          #[cfg(feature = "role-kv")]
          let mut rejoin_state = rejoin::RejoinState::new();
          while !hb_stop.hit() {
            let cur_ver = hb_client.topo_ver();
            if cur_ver != cached_ver {
              let snap = hb_client.topo_snapshot();
              hb_cache.observe_snapshot(&snap);
              #[cfg(feature = "role-kv")]
              rejoin_state.observe_snapshot(&snap, self_node);
              let shared = self_inc_state.get();
              let inc = if shared.0 == cur_ver {
                shared.1
              } else {
                let found = hb_client.self_member_incarnation();
                self_inc_state.set((cur_ver, found));
                found
              };
              cached_ver = cur_ver;
              cached_inc = inc;
            }
            #[cfg(feature = "role-kv")]
            if rejoin_state.should_retry_activate(Instant::now()) {
              let ctx = rejoin::RejoinCtx {
                client: &hb_client,
                self_node,
                seed_addr_li: &hb_seeds,
                local_topo: hb_local_topo.as_ref(),
                self_inc_state: &self_inc_state,
                stop: &hb_stop,
              };
              let fut = rejoin_state.retry_activate(&ctx, &mut hb_cache);
              if matches!(select(hb_stop.wait(), fut).await, Either::Left(())) {
                break;
              }
              cached_ver = u64::MAX;
              continue;
            }
            #[cfg(feature = "role-kv")]
            let hb_inc = rejoin_state.heartbeat_inc(cached_inc);
            #[cfg(not(feature = "role-kv"))]
            let hb_inc = cached_inc;
            if let Some(inc) = hb_inc {
              let fut = send_heartbeats_to_seeds(
                &mut hb_cache,
                &mut backoff_map,
                0,
                &hb_seeds,
                self_node.0,
                inc,
              );
              let summary = match select(hb_stop.wait(), fut).await {
                Either::Left(()) => break,
                Either::Right(summary) => summary,
              };
              #[cfg(feature = "role-kv")]
              if rejoin_state.should_start_rejoin(summary, Instant::now()) {
                let ctx = rejoin::RejoinCtx {
                  client: &hb_client,
                  self_node,
                  seed_addr_li: &hb_seeds,
                  local_topo: hb_local_topo.as_ref(),
                  self_inc_state: &self_inc_state,
                  stop: &hb_stop,
                };
                let fut = rejoin_state.perform_rejoin(&ctx, &mut hb_cache);
                if matches!(select(hb_stop.wait(), fut).await, Either::Left(())) {
                  break;
                }
                cached_ver = u64::MAX;
              }
              #[cfg(not(feature = "role-kv"))]
              let _ = summary;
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
        }),
      )
      .map_err(|err| Error::Server(format!("failed to spawn topo heartbeat loop: {err}")))?,
    );
  }
  Ok(handles)
}
