//! Remote query-gateway reporting and multi-core safe-point maintenance loops.

use core::time::Duration;
use std::rc::Rc;

use anydb_kv_rpc::{KvCoverageMember, KvMemberSafeReportReq, KvRpcErr};
use anydb_kv_shard::ShardMgr;
use anydb_net::Shutdown;
use anydb_spi_cache::BlockCache;
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs, ShardId, tso_to_hlc_u64};
use hio_chan::{MAsyncRx, MAsyncTx, TrySendErr, mpmc};
use hio_exec::{Either, cold_pin, select, sleep, try_spawn_local_in, try_wall_clock_ms};
use hio_rpc::CallBudget;
use ihash::{HashMap, HashMapExt};

use super::{
  REPORT_TTL_MS, SafepointFloorMode, advance_held_shards_with_floor, resolve_gc_lease_floor,
  round_deadline,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  server::{bootstrap::ListenerHandle, kv_adapter::RemoteKvStore, sched::BACKGROUND_GROUP},
};

/// Minimum interval between background remote safe-point rounds (4x fresher than `REPORT_TTL_MS`).
const MIN_REMOTE_SAFEPOINT_POLL_MS: u64 = 15_000;
/// Minimum durable floor advance step in milliseconds to avoid EC `read.guard` write storms.
const FLOOR_PERSIST_STEP_MS: u64 = 60_000;
/// Fallback initial coverage roster version before the first owner response populates the cache.
const DEFAULT_COVERAGE_VER: u64 = 1;
/// Maximum terminal 2PC records reclaimed per shard per maintenance round.
const TXN_CLEANUP_BATCH_LIMIT: u32 = 256;

fn has_remote_live_shard(remote: &RemoteKvStore, now_ms: u64) -> bool {
  let self_node = remote.client.self_node();
  (0..remote.client.shard_count()).any(|sid| {
    remote
      .client
      .route_shard(ShardId(u64::from(sid)), now_ms)
      .is_ok_and(|t| {
        !t.is_local
          && t.owner != self_node
          && t.shard_epoch.is_some()
          && remote.client.has_live_peer(t.owner)
      })
  })
}

fn all_shards_have_epoch(remote: &RemoteKvStore, now_ms: u64) -> bool {
  let cnt = remote.client.shard_count();
  cnt > 0
    && (0..cnt).all(|sid| {
      remote
        .client
        .route_shard(ShardId(u64::from(sid)), now_ms)
        .is_ok_and(|t| t.shard_epoch.is_some())
    })
}

fn cache_coverage_ver(
  cache: &mut HashMap<(ShardId, Epoch), u64>,
  shard: ShardId,
  epoch: Epoch,
  coverage_ver: u64,
) {
  let key = (shard, epoch);
  if cache.get(&key).copied() != Some(coverage_ver) {
    cache.retain(|(s, e), _| *s != shard || *e == epoch);
    cache.insert(key, coverage_ver);
  }
}

/// Outcome of one remote safe-point coordination round on a stateless query gateway.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QuerySafepointReport {
  /// Minimum live allowed floor loaded from `SYS_GC_LEASE` or pure-KV fallback, or zero when fail-closed.
  pub lease_floor_ts: u64,
  /// Effective safe-point upper bound reported to remote shard owners.
  pub reported_bound: HlcTs,
  /// Number of remote shards whose owner accepted this node's report.
  pub accepted_shard_cnt: usize,
}

fn prepare_remote_round(remote: &RemoteKvStore) -> Result<(DeadlineMs, u64, CallBudget)> {
  let deadline = round_deadline()?;
  let now_ms = remote
    .refresh_now()
    .map_err(|err| Error::Server(format!("safe-point monotonic clock unavailable: {err}")))?;
  let budget = remote
    .client
    .call_budget(Some(deadline))
    .map_err(|err| Error::Server(format!("safe-point call budget unavailable: {err}")))?;
  Ok((deadline, now_ms, budget))
}

#[derive(Default)]
struct RemoteSafePushSummary {
  accepted_cnt: usize,
  failed_cnt: usize,
  budget_expired: bool,
  last_err: Option<String>,
}

fn log_remote_push_outcome(role: &str, push: &RemoteSafePushSummary) {
  if push.failed_cnt > 0 || push.budget_expired {
    let err_suffix = push
      .last_err
      .as_deref()
      .map_or_else(String::new, |err| format!(" last_err={err}"));
    log::warn!(
      "anydbd: {role} safe-point remote push failed accepted={} failed={} budget_expired={}{err_suffix}",
      push.accepted_cnt,
      push.failed_cnt,
      push.budget_expired
    );
  } else if push.accepted_cnt > 0 {
    log::debug!(
      "anydbd: {role} safe-point pushed {} remote reports",
      push.accepted_cnt
    );
  }
}

/// Pushes this node's clamped safe-point observation to remote shard owners.
///
/// Only shards owned by a live remote peer with a known epoch receive a report; locally owned
/// shards are updated directly by [`super::drive_safepoint_round`]. Any routing or RPC failure
/// fails closed for that shard and never fabricates another node's report.
async fn push_remote_safe_reports(
  remote: &RemoteKvStore,
  (ceiling, oldest_active_ts): (HlcTs, Option<HlcTs>),
  now_ms: u64,
  budget: CallBudget,
  coverage_cache: &mut HashMap<(ShardId, Epoch), u64>,
) -> RemoteSafePushSummary {
  let self_node = remote.client.self_node();
  let self_member = KvCoverageMember {
    node_id: self_node.0,
    core_id: 0,
    keyspace_id: 0,
  };
  let (has_oldest_active, oldest_active_ms, oldest_active_log) = match oldest_active_ts {
    Some(ts) => (true, ts.physical_ms, ts.logical),
    None => (false, 0, 0),
  };
  let mut summary = RemoteSafePushSummary::default();
  for sid in 0..remote.client.shard_count() {
    if budget.is_expired() {
      summary.budget_expired = true;
      break;
    }
    let shard = ShardId(u64::from(sid));
    let target = match remote.client.route_shard(shard, now_ms) {
      Ok(target) => target,
      Err(err) => {
        summary.failed_cnt = summary.failed_cnt.saturating_add(1);
        summary.last_err = Some(format!("route shard={sid}: {err}"));
        log::debug!("anydbd: remote safe-point route failed shard={sid}: {err}");
        continue;
      }
    };
    if target.is_local || target.owner == self_node || !remote.client.has_live_peer(target.owner) {
      continue;
    }
    let Some(epoch) = target.shard_epoch else {
      continue;
    };
    let (owner, ep) = (target.owner.0, epoch.0);
    let key = (shard, epoch);
    let initial_ver = coverage_cache
      .get(&key)
      .copied()
      .unwrap_or(DEFAULT_COVERAGE_VER);
    let mut req = KvMemberSafeReportReq {
      wire_ver: 0,
      shard_id: shard.0,
      epoch: Some(ep),
      member: self_member,
      coverage_ver: initial_ver,
      has_oldest_active,
      oldest_active_ms,
      oldest_active_log,
      safe_upper_ms: ceiling.physical_ms,
      safe_upper_log: ceiling.logical,
      ttl_ms: REPORT_TTL_MS,
    };
    for attempt in 0..2 {
      match remote
        .client
        .reader_report_safe_with_budget(target, req, budget)
        .await
      {
        Ok(resp) if resp.accepted => {
          if resp.coverage_ver > 0 {
            cache_coverage_ver(coverage_cache, shard, epoch, resp.coverage_ver);
          }
          summary.accepted_cnt = summary.accepted_cnt.saturating_add(1);
          break;
        }
        Ok(resp) if resp.coverage_ver > 0 && resp.coverage_ver != req.coverage_ver => {
          let sent = req.coverage_ver;
          let active = resp.coverage_ver;
          cache_coverage_ver(coverage_cache, shard, epoch, active);
          if attempt == 0 && !budget.is_expired() {
            req.coverage_ver = active;
            continue;
          }
          if budget.is_expired() {
            summary.budget_expired = true;
          }
          summary.failed_cnt = summary.failed_cnt.saturating_add(1);
          summary.last_err = Some(format!(
            "coverage mismatch shard={sid} owner={owner} epoch={ep} sent={sent} active={active}"
          ));
          log::debug!(
            "anydbd: remote safe-point coverage mismatch shard={sid} owner={owner} epoch={ep} sent={sent} active={active}"
          );
          break;
        }
        Ok(_) => {
          summary.failed_cnt = summary.failed_cnt.saturating_add(1);
          summary.last_err = Some(format!(
            "rejected shard={sid} owner={owner} epoch={ep} ver={}",
            req.coverage_ver
          ));
          log::debug!(
            "anydbd: remote safe-point rejected shard={sid} owner={owner} epoch={ep} ver={}",
            req.coverage_ver
          );
          break;
        }
        Err(err) => {
          if matches!(err, KvRpcErr::StaleEpoch { .. } | KvRpcErr::NotHeld(_)) {
            coverage_cache.remove(&key);
          }
          summary.failed_cnt = summary.failed_cnt.saturating_add(1);
          summary.last_err = Some(format!("rpc shard={sid} owner={owner} epoch={ep}: {err}"));
          log::debug!(
            "anydbd: remote safe-point report failed shard={sid} owner={owner} epoch={ep}: {err}"
          );
          break;
        }
      }
    }
  }
  summary
}

async fn scan_remote_ceiling<B: KvStore>(
  backend: &B,
  remote: &RemoteKvStore,
  mode: SafepointFloorMode,
  now_wall_ms: u64,
  (deadline, now_ms): (DeadlineMs, u64),
) -> Result<Option<(u64, HlcTs)>> {
  if !all_shards_have_epoch(remote, now_ms) {
    return Ok(None);
  }
  let Some(ts) = resolve_gc_lease_floor(backend, mode, now_wall_ms, deadline).await? else {
    return Ok(None);
  };
  let ceiling = tso_to_hlc_u64(ts);
  Ok((ts > 0 && ceiling > HlcTs::ZERO).then_some((ts, ceiling)))
}

/// Runs one remote safe-point reporting round without a local `ShardMgr`, failing closed on
/// `GcLeaseFloorState::Unconfigured`.
///
/// Reads the cluster-wide `SYS_GC_LEASE` floor, optionally clamps it with `oldest_active_ts`,
/// and pushes `M_READER_REPORT_SAFE` to every live remote shard owner with `coverage_ver` retry.
pub async fn drive_query_safepoint_round<B: KvStore>(
  backend: &B,
  remote: &RemoteKvStore,
  now_wall_ms: u64,
  oldest_active_ts: Option<HlcTs>,
  coverage_cache: &mut HashMap<(ShardId, Epoch), u64>,
) -> Result<QuerySafepointReport> {
  drive_query_safepoint_round_with_mode(
    backend,
    remote,
    SafepointFloorMode::SqlRequired,
    now_wall_ms,
    oldest_active_ts,
    coverage_cache,
  )
  .await
}

/// Runs one remote safe-point reporting round under an explicit `SafepointFloorMode`.
pub async fn drive_query_safepoint_round_with_mode<B: KvStore>(
  backend: &B,
  remote: &RemoteKvStore,
  mode: SafepointFloorMode,
  now_wall_ms: u64,
  oldest_active_ts: Option<HlcTs>,
  coverage_cache: &mut HashMap<(ShardId, Epoch), u64>,
) -> Result<QuerySafepointReport> {
  let (deadline, now_ms, budget) = prepare_remote_round(remote)?;
  if !has_remote_live_shard(remote, now_ms) {
    return Ok(QuerySafepointReport::default());
  }
  let Some((lease_floor_ts, ceiling)) =
    scan_remote_ceiling(backend, remote, mode, now_wall_ms, (deadline, now_ms)).await?
  else {
    return Ok(QuerySafepointReport::default());
  };
  let push = push_remote_safe_reports(
    remote,
    (ceiling, oldest_active_ts),
    now_ms,
    budget,
    coverage_cache,
  )
  .await;
  log_remote_push_outcome("query", &push);
  Ok(QuerySafepointReport {
    lease_floor_ts,
    reported_bound: oldest_active_ts.map_or(ceiling, |ts| ts.min(ceiling)),
    accepted_shard_cnt: push.accepted_cnt,
  })
}

async fn run_query_safepoint_loop<B: KvStore + 'static>(
  backend: B,
  remote: RemoteKvStore,
  mode: SafepointFloorMode,
  poll_ms: u64,
  stop: Shutdown,
) {
  let poll = Duration::from_millis(poll_ms);
  let mut coverage_cache = HashMap::new();
  while !stop.hit() {
    match try_wall_clock_ms() {
      Ok(now_wall_ms) => {
        let round = drive_query_safepoint_round_with_mode(
          &backend,
          &remote,
          mode,
          now_wall_ms,
          None,
          &mut coverage_cache,
        );
        match select(stop.wait(), round).await {
          Either::Left(()) => break,
          Either::Right(Err(err)) if !stop.hit() => {
            log::warn!("anydbd: query safe-point coordinator failed: {err}");
          }
          Either::Right(_) => {}
        }
      }
      Err(err) => log::warn!("anydbd: safe-point wall clock unavailable: {err}"),
    }
    if matches!(select(stop.wait(), sleep(poll)).await, Either::Left(())) {
      break;
    }
  }
}

/// Spawns the periodic remote safe-point reporting loop for a standalone SQL query gateway.
pub fn spawn_query_safepoint_loop<B>(
  cfg: &DaemonCfg,
  backend: B,
  remote: RemoteKvStore,
  stop: &Shutdown,
) -> Result<ListenerHandle>
where
  B: KvStore + 'static,
{
  spawn_query_safepoint_loop_with_mode(cfg, backend, remote, SafepointFloorMode::SqlRequired, stop)
}

/// Spawns the periodic remote safe-point reporting loop under an explicit `SafepointFloorMode`.
pub fn spawn_query_safepoint_loop_with_mode<B>(
  cfg: &DaemonCfg,
  backend: B,
  remote: RemoteKvStore,
  mode: SafepointFloorMode,
  stop: &Shutdown,
) -> Result<ListenerHandle>
where
  B: KvStore + 'static,
{
  let poll_ms = cfg.node.compact_poll_ms.max(MIN_REMOTE_SAFEPOINT_POLL_MS);
  let stop_wait = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      run_query_safepoint_loop(backend, remote, mode, poll_ms, stop_wait).await;
      Ok(())
    }),
  )
  .map_err(|err| Error::Server(format!("spawn query safe-point failed: {err}")))
}

/// Flushes deferred 2PC confirmations and runs bounded terminal txn cleanup on held shards
/// whose verified GC read floor proof is active and above zero.
async fn cleanup_held_shards<O, D, C>(
  mgr: &ShardMgr<O, D, C>,
  remote: &RemoteKvStore,
  budget: CallBudget,
) where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
{
  if let Err(err) = remote.coord.flush_pending_confirmations(budget).await {
    log::debug!("anydbd: pending confirmation flush failed: {err}");
    return;
  }
  for lease in mgr.held_shard_li() {
    if budget.is_expired() {
      break;
    }
    let (sid, ep) = (lease.shard_id.0, lease.epoch.0);
    let floor = match mgr.authorized_gc_floor(lease.shard_id, lease.epoch) {
      Ok(Some(proof)) if proof.floor > HlcTs::ZERO => proof.floor,
      Ok(_) => continue,
      Err(err) => {
        log::debug!("anydbd: cleanup floor check failed shard={sid} epoch={ep}: {err}");
        continue;
      }
    };
    let cleanup = remote
      .coord
      .cleanup_txns_on_shard(lease.shard_id, floor, None, TXN_CLEANUP_BATCH_LIMIT, budget)
      .await;
    if let Err(err) = cleanup {
      log::debug!("anydbd: txn cleanup failed shard={sid} epoch={ep}: {err}");
    }
  }
}

/// Per-follower bounded channel pair transporting `(floor_ts, observed_ms)` from core 0.
pub(in crate::server::node_kv) type SafepointFollowerChan = (
  MAsyncTx<mpmc::Ring<(u64, u64)>>,
  MAsyncRx<mpmc::Ring<(u64, u64)>>,
);

/// Node-local leader/follower role for deduplicating cluster-wide safe-point scans
/// over bounded `hio_chan` channels without shared locks.
pub(in crate::server::node_kv) enum SafepointNodeRole {
  Leader {
    follower_ch_li: Vec<SafepointFollowerChan>,
  },
  Follower {
    floor_rx: MAsyncRx<mpmc::Ring<(u64, u64)>>,
    last_floor: (u64, u64),
  },
}

impl SafepointNodeRole {
  pub(super) fn is_leader(&self) -> bool {
    matches!(self, Self::Leader { .. })
  }

  pub(super) fn publish(&self, floor_ts: u64, observed_ms: u64) {
    let Self::Leader { follower_ch_li } = self else {
      return;
    };
    for (tx, rx) in follower_ch_li {
      let mut msg = (floor_ts, observed_ms);
      for _ in 0..4 {
        let Err(TrySendErr::Full(returned)) = tx.try_send(msg) else {
          break;
        };
        msg = returned;
        // Evict the oldest unread entry so a stalled follower still observes the latest floor.
        let _ = rx.try_recv();
      }
    }
  }

  pub(super) fn clear(&self) {
    self.publish(0, 0);
  }

  pub(super) fn load_fresh(&mut self, now_wall_ms: u64, ttl_ms: u64) -> Option<u64> {
    let Self::Follower {
      floor_rx,
      last_floor,
    } = self
    else {
      return None;
    };
    while let Ok(next) = floor_rx.try_recv() {
      *last_floor = next;
    }
    let (floor_ts, observed_ms) = *last_floor;
    if floor_ts == 0 || observed_ms == 0 || now_wall_ms.saturating_sub(observed_ms) > ttl_ms {
      return None;
    }
    Some(floor_ts)
  }
}

/// Bundled backend, routing client, core role, and SQL-floor policy for a local KV core.
pub(in crate::server::node_kv) struct SafepointRemoteSpec<B> {
  pub(in crate::server::node_kv) backend: B,
  pub(in crate::server::node_kv) remote: RemoteKvStore,
  pub(in crate::server::node_kv) role: SafepointNodeRole,
  pub(in crate::server::node_kv) mode: SafepointFloorMode,
}

struct SafepointRemoteCtx<B> {
  backend: B,
  remote: RemoteKvStore,
  role: SafepointNodeRole,
  mode: SafepointFloorMode,
  coverage_cache: HashMap<(ShardId, Epoch), u64>,
}

async fn drive_safepoint_maintenance_round<O, D, C, B>(
  mgr: &ShardMgr<O, D, C>,
  ctx: &mut SafepointRemoteCtx<B>,
  now_wall_ms: u64,
) where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
  B: KvStore,
{
  let (deadline, now_ms, budget) = match prepare_remote_round(&ctx.remote) {
    Ok(parts) => parts,
    Err(err) => {
      ctx.role.clear();
      log::debug!("anydbd: {err}");
      return;
    }
  };
  if ctx.role.is_leader() {
    match scan_remote_ceiling(
      &ctx.backend,
      &ctx.remote,
      ctx.mode,
      now_wall_ms,
      (deadline, now_ms),
    )
    .await
    {
      Ok(Some((ts, ceiling))) => {
        ctx.role.publish(ts, now_wall_ms);
        let r = advance_held_shards_with_floor(mgr, ts, FLOOR_PERSIST_STEP_MS).await;
        if r.advanced_shard_cnt > 0 {
          log::debug!(
            "anydbd: safe-point leader advanced {} shards (floor_ts={})",
            r.advanced_shard_cnt,
            r.lease_floor_ts
          );
        }
        if has_remote_live_shard(&ctx.remote, now_ms) {
          let push = push_remote_safe_reports(
            &ctx.remote,
            (ceiling, None),
            now_ms,
            budget,
            &mut ctx.coverage_cache,
          )
          .await;
          log_remote_push_outcome("leader", &push);
        }
      }
      Ok(None) => ctx.role.clear(),
      Err(err) => {
        log::warn!("anydbd: safe-point coordinator failed: {err}");
        ctx.role.clear();
      }
    }
  } else if let Some(floor_ts) = ctx.role.load_fresh(now_wall_ms, REPORT_TTL_MS) {
    let r = advance_held_shards_with_floor(mgr, floor_ts, FLOOR_PERSIST_STEP_MS).await;
    if r.advanced_shard_cnt > 0 {
      log::debug!(
        "anydbd: safe-point follower advanced {} shards (floor_ts={})",
        r.advanced_shard_cnt,
        r.lease_floor_ts
      );
    }
  }
  cleanup_held_shards(mgr, &ctx.remote, budget).await;
}

async fn run_safepoint_loop_with_remote<O, D, C, B>(
  mgr: Rc<ShardMgr<O, D, C>>,
  mut ctx: SafepointRemoteCtx<B>,
  poll_ms: u64,
  stop: Shutdown,
) where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
  B: KvStore + 'static,
{
  let poll = Duration::from_millis(poll_ms);
  let stagger_ms = if ctx.role.is_leader() {
    (ctx.remote.client.self_node().0 % 10).saturating_mul(1_000)
  } else {
    let first = mgr.held_shard_li().first().map_or(0, |l| l.shard_id.0 % 8);
    2_000_u64.saturating_add(first.saturating_mul(1_000))
  };
  let stagger = Duration::from_millis(stagger_ms);
  if stagger_ms > 0 && matches!(select(stop.wait(), sleep(stagger)).await, Either::Left(())) {
    return;
  }
  loop {
    match try_wall_clock_ms() {
      Ok(now_wall_ms) => drive_safepoint_maintenance_round(&mgr, &mut ctx, now_wall_ms).await,
      Err(err) => {
        ctx.role.clear();
        log::warn!("anydbd: safe-point wall clock unavailable: {err}");
      }
    }
    if matches!(select(stop.wait(), sleep(poll)).await, Either::Left(())) {
      break;
    }
  }
}

/// Spawns the per-core safe-point coordinator with remote reporting and 2PC txn cleanup.
///
/// Only the leader core (`SafepointNodeRole::Leader`) scans `SYS_GC_LEASE` and pushes remote
/// safe-point reports; follower cores advance local shard floors received via `hio_chan`.
pub(in crate::server::node_kv) fn spawn_safepoint_loop_with_remote<O, D, C, B>(
  cfg: &DaemonCfg,
  mgr: Rc<ShardMgr<O, D, C>>,
  spec: SafepointRemoteSpec<B>,
  stop: &Shutdown,
) -> Result<ListenerHandle>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
  B: KvStore + 'static,
{
  let poll_ms = cfg.node.compact_poll_ms.max(MIN_REMOTE_SAFEPOINT_POLL_MS);
  let ctx = SafepointRemoteCtx {
    backend: spec.backend,
    remote: spec.remote,
    role: spec.role,
    mode: spec.mode,
    coverage_cache: HashMap::new(),
  };
  let stop_wait = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      run_safepoint_loop_with_remote(mgr, ctx, poll_ms, stop_wait).await;
      Ok(())
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn safe-point coordinator: {err}")))
}
