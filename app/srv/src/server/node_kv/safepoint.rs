//! Periodic safe-point coordinator intersecting SQL history barriers with shard read floors.
//!
//! SQL/DDL barriers and watermarks live in `SYS_GC_LEASE`, while shard read protection tracks
//! member safe-point reports and bounded reader leases. This coordinator computes the minimum
//! live bound from `SYS_GC_LEASE`, clamps every real member report to that bound, and advances
//! each locally held shard floor through the verified roster proof. Any read failure, missing
//! member report, or unknown barrier leaves the read floor untouched so history is never
//! reclaimed ahead of protection.
//!
//! PG `advance_gc` and `SYS_GC_TASK` draining stay with the SQL GC lease holder's maintenance
//! loop, so this coordinator never competes for the GC lease and only publishes read-side floor
//! proofs.

use core::time::Duration;
use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_kv_rpc::{KvCoverageMember, KvMemberSafeReportReq, KvRpcErr};
use anydb_kv_shard::{MemberSafeReport, ShardMgr};
use anydb_net::Shutdown;
use anydb_spi_cache::BlockCache;
use anydb_spi_kv::{KvStore, scan_gc_lease_floor};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs, ShardId, tso_to_hlc_u64};
use hio_chan::{MAsyncRx, MAsyncTx, TrySendErr, mpmc};
use hio_exec::{Either, select, sleep, try_spawn_local_in, try_wall_clock_ms};
use hio_rpc::CallBudget;
use ihash::{HashMap, HashMapExt};

use super::super::{bootstrap::ListenerHandle, kv_adapter::RemoteKvStore, sched::BACKGROUND_GROUP};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
};

/// Minimum interval between safe-point coordination rounds.
const MIN_POLL_MS: u64 = 10;
/// Minimum interval between background remote safe-point rounds (4x fresher than `REPORT_TTL_MS`).
const MIN_REMOTE_SAFEPOINT_POLL_MS: u64 = 15_000;
/// Minimum durable floor advance step in milliseconds to avoid EC `read.guard` write storms.
const FLOOR_PERSIST_STEP_MS: u64 = 60_000;
/// Bounded RPC deadline of one coordination round.
const ROUND_TIMEOUT_MS: u64 = 5_000;
/// Validity of the member reports submitted by the local node.
const REPORT_TTL_MS: u64 = 60_000;
/// Fallback initial coverage roster version before the first owner response populates the cache.
const DEFAULT_COVERAGE_VER: u64 = 1;
/// Maximum terminal 2PC records reclaimed per shard per maintenance round.
const TXN_CLEANUP_BATCH_LIMIT: u32 = 256;

fn round_deadline() -> Result<DeadlineMs> {
  TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(ROUND_TIMEOUT_MS)),
    None,
    None,
  )
  .effective_deadline_checked()
  .map(|dl| dl.unwrap_or(DeadlineMs(u64::MAX)))
  .map_err(|err| Error::Server(format!("safe-point round deadline unavailable: {err}")))
}

/// Outcome of one safe-point coordination round.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SafepointRoundReport {
  /// Minimum live allowed floor loaded from `SYS_GC_LEASE`, or zero when fail-closed.
  pub lease_floor_ts: u64,
  /// Held shards whose read floor advanced under the clamped member reports.
  pub advanced_shard_cnt: usize,
}

/// Runs one coordination round over every shard held by `mgr`.
///
/// The round reads the global minimum of all keyspace GC watermarks and unexpired barriers
/// from `SYS_GC_LEASE`. A missing watermark, missing member report, or KV failure keeps the
/// round fail-closed. Only the node owning the shard lease may submit its own member report;
/// remote members must report through `M_READER_REPORT_SAFE`.
pub async fn drive_safepoint_round<O, D, C, B>(
  mgr: &ShardMgr<O, D, C>,
  backend: &B,
  now_wall_ms: u64,
) -> Result<SafepointRoundReport>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
  B: KvStore,
{
  drive_safepoint_round_with_step(mgr, backend, now_wall_ms, 0).await
}

async fn drive_safepoint_round_with_step<O, D, C, B>(
  mgr: &ShardMgr<O, D, C>,
  backend: &B,
  now_wall_ms: u64,
  min_floor_step_ms: u64,
) -> Result<SafepointRoundReport>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
  B: KvStore,
{
  if mgr.held_shard_li().is_empty() {
    return Ok(SafepointRoundReport::default());
  }
  let deadline = round_deadline()?;
  let Some(lease_floor_ts) = scan_gc_lease_floor(backend, now_wall_ms, deadline)
    .await
    .map_err(|err| Error::Server(format!("SYS_GC_LEASE floor read failed: {err}")))?
  else {
    return Ok(SafepointRoundReport::default());
  };
  Ok(advance_held_shards_with_floor(mgr, lease_floor_ts, min_floor_step_ms).await)
}

async fn advance_held_shards_with_floor<O, D, C>(
  mgr: &ShardMgr<O, D, C>,
  lease_floor_ts: u64,
  min_floor_step_ms: u64,
) -> SafepointRoundReport
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
{
  let lease_li = mgr.held_shard_li();
  if lease_li.is_empty() {
    return SafepointRoundReport::default();
  }
  let ceiling = tso_to_hlc_u64(lease_floor_ts);
  if ceiling == HlcTs::ZERO {
    return SafepointRoundReport::default();
  }
  let mut report = SafepointRoundReport {
    lease_floor_ts,
    ..SafepointRoundReport::default()
  };
  for lease in lease_li {
    let (sid, ep) = (lease.shard_id.0, lease.epoch.0);
    let (coverage_ver, member_li) = match mgr.active_coverage_roster(lease.shard_id, lease.epoch) {
      Ok(Some(roster)) => roster,
      Ok(None) => continue,
      Err(err) => {
        log::debug!("anydbd: safe-point roster unavailable shard={sid}: {err}");
        continue;
      }
    };
    if member_li.is_empty() {
      continue;
    }
    // Only reports observed by this node may be fabricated locally; remote members
    // must submit their own report over `M_READER_REPORT_SAFE`.
    for member in &member_li {
      if member.node_id != lease.owner {
        continue;
      }
      let member_report = MemberSafeReport {
        member: *member,
        owner_epoch: lease.epoch,
        coverage_ver,
        oldest_active_ts: None,
        safe_upper_ts: ceiling,
        observed_at_ms: 0,
        ttl_ms: REPORT_TTL_MS,
      };
      if let Err(err) = mgr
        .submit_member_safe_report(lease.shard_id, lease.epoch, member_report)
        .await
      {
        log::debug!("anydbd: local safe-point report failed shard={sid} epoch={ep}: {err}");
      }
    }
    let mut report_li = match mgr.collect_fresh_member_reports(lease.shard_id, lease.epoch) {
      Ok(report_li) => report_li,
      Err(err) => {
        log::debug!("anydbd: safe-point reports unavailable shard={sid} epoch={ep}: {err}");
        continue;
      }
    };
    let shard_ceiling = if min_floor_step_ms > 0 {
      let prev_floor = match mgr.read_floor(lease.shard_id, lease.epoch) {
        Ok(floor) => floor,
        Err(err) => {
          log::debug!("anydbd: safe-point read floor unavailable shard={sid} epoch={ep}: {err}");
          continue;
        }
      };
      let step_ms = min_floor_step_ms.saturating_add((sid % 30).saturating_mul(1_000));
      if prev_floor > HlcTs::ZERO
        && ceiling.physical_ms < prev_floor.physical_ms.saturating_add(step_ms)
      {
        prev_floor
      } else {
        ceiling
      }
    } else {
      ceiling
    };
    for member_report in &mut report_li {
      if member_report.safe_upper_ts > shard_ceiling {
        member_report.safe_upper_ts = shard_ceiling;
      }
    }
    if report_li.len() != member_li.len() {
      continue;
    }
    match mgr
      .advance_read_floor(lease.shard_id, lease.epoch, coverage_ver, &report_li)
      .await
    {
      Ok(proof) if proof.floor > HlcTs::ZERO => {
        report.advanced_shard_cnt = report.advanced_shard_cnt.saturating_add(1);
      }
      Ok(_) => {}
      Err(err) => {
        log::debug!("anydbd: safe-point floor advance failed shard={sid} epoch={ep}: {err}");
      }
    }
  }
  report
}

async fn run_safepoint_loop<O, D, C, B>(
  mgr: Rc<ShardMgr<O, D, C>>,
  backend: B,
  poll_ms: u64,
  stop: Shutdown,
) where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
  B: KvStore + 'static,
{
  let poll = Duration::from_millis(poll_ms);
  loop {
    match try_wall_clock_ms() {
      Ok(now_wall_ms) => {
        if let Err(err) = drive_safepoint_round(&mgr, &backend, now_wall_ms).await {
          log::warn!("anydbd: safe-point coordinator failed: {err}");
        }
      }
      Err(err) => log::warn!("anydbd: safe-point wall clock unavailable: {err}"),
    }
    if matches!(select(stop.wait(), sleep(poll)).await, Either::Left(())) {
      break;
    }
  }
}

/// Spawns the per-core periodic safe-point coordinator loop on the background group.
pub fn spawn_safepoint_loop<O, D, C, B>(
  cfg: &DaemonCfg,
  mgr: Rc<ShardMgr<O, D, C>>,
  backend: B,
  stop: &Shutdown,
) -> Result<ListenerHandle>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
  B: KvStore + 'static,
{
  let poll_ms = cfg.node.compact_poll_ms.max(MIN_POLL_MS);
  let stop_wait = stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    run_safepoint_loop(mgr, backend, poll_ms, stop_wait).await;
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn safe-point coordinator: {err}")))
}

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
  /// Minimum live allowed floor loaded from `SYS_GC_LEASE`, or zero when fail-closed.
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

/// Pushes this node's clamped safe-point observation to remote shard owners.
///
/// Only shards owned by a live remote peer with a known epoch receive a report; locally owned
/// shards are updated directly by [`drive_safepoint_round`]. Any routing or RPC failure fails
/// closed for that shard and never fabricates another node's report.
async fn push_remote_safe_reports(
  remote: &RemoteKvStore,
  (ceiling, oldest_active_ts): (HlcTs, Option<HlcTs>),
  now_ms: u64,
  budget: CallBudget,
  coverage_cache: &mut HashMap<(ShardId, Epoch), u64>,
) -> usize {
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
  let mut accepted_cnt = 0_usize;
  for sid in 0..remote.client.shard_count() {
    if budget.is_expired() {
      break;
    }
    let shard = ShardId(u64::from(sid));
    let target = match remote.client.route_shard(shard, now_ms) {
      Ok(target) => target,
      Err(err) => {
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
          accepted_cnt = accepted_cnt.saturating_add(1);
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
          log::debug!(
            "anydbd: remote safe-point coverage mismatch shard={sid} owner={owner} epoch={ep} sent={sent} active={active}"
          );
          break;
        }
        Ok(_) => {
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
          log::debug!(
            "anydbd: remote safe-point report failed shard={sid} owner={owner} epoch={ep}: {err}"
          );
          break;
        }
      }
    }
  }
  accepted_cnt
}

async fn scan_remote_ceiling<B: KvStore>(
  backend: &B,
  remote: &RemoteKvStore,
  now_wall_ms: u64,
  deadline: DeadlineMs,
  now_ms: u64,
) -> Result<Option<(u64, HlcTs)>> {
  if !all_shards_have_epoch(remote, now_ms) {
    return Ok(None);
  }
  let Some(ts) = scan_gc_lease_floor(backend, now_wall_ms, deadline)
    .await
    .map_err(|err| Error::Server(format!("SYS_GC_LEASE floor read failed: {err}")))?
  else {
    return Ok(None);
  };
  let ceiling = tso_to_hlc_u64(ts);
  Ok((ts > 0 && ceiling > HlcTs::ZERO).then_some((ts, ceiling)))
}

/// Runs one remote safe-point reporting round without a local `ShardMgr`.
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
  let (deadline, now_ms, budget) = prepare_remote_round(remote)?;
  if !has_remote_live_shard(remote, now_ms) {
    return Ok(QuerySafepointReport::default());
  }
  let Some((lease_floor_ts, ceiling)) =
    scan_remote_ceiling(backend, remote, now_wall_ms, deadline, now_ms).await?
  else {
    return Ok(QuerySafepointReport::default());
  };
  let accepted_shard_cnt = push_remote_safe_reports(
    remote,
    (ceiling, oldest_active_ts),
    now_ms,
    budget,
    coverage_cache,
  )
  .await;
  Ok(QuerySafepointReport {
    lease_floor_ts,
    reported_bound: oldest_active_ts.map_or(ceiling, |ts| ts.min(ceiling)),
    accepted_shard_cnt,
  })
}

async fn run_query_safepoint_loop<B: KvStore + 'static>(
  backend: B,
  remote: RemoteKvStore,
  poll_ms: u64,
  stop: Shutdown,
) {
  let poll = Duration::from_millis(poll_ms);
  let mut coverage_cache = HashMap::new();
  while !stop.hit() {
    match try_wall_clock_ms() {
      Ok(now_wall_ms) => {
        let round =
          drive_query_safepoint_round(&backend, &remote, now_wall_ms, None, &mut coverage_cache);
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

/// Spawns the periodic remote safe-point reporting loop for a standalone query gateway.
pub fn spawn_query_safepoint_loop<B>(
  cfg: &DaemonCfg,
  backend: B,
  remote: RemoteKvStore,
  stop: &Shutdown,
) -> Result<ListenerHandle>
where
  B: KvStore + 'static,
{
  let poll_ms = cfg.node.compact_poll_ms.max(MIN_REMOTE_SAFEPOINT_POLL_MS);
  let stop_wait = stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    run_query_safepoint_loop(backend, remote, poll_ms, stop_wait).await;
    Ok(())
  })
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
pub(super) type SafepointFollowerChan = (
  MAsyncTx<mpmc::Ring<(u64, u64)>>,
  MAsyncRx<mpmc::Ring<(u64, u64)>>,
);

/// Node-local leader/follower role for deduplicating cluster-wide safe-point scans
/// over bounded `hio_chan` channels without shared locks.
pub(super) enum SafepointNodeRole {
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

struct SafepointRemoteCtx<B> {
  backend: B,
  remote: RemoteKvStore,
  role: SafepointNodeRole,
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
    match scan_remote_ceiling(&ctx.backend, &ctx.remote, now_wall_ms, deadline, now_ms).await {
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
          let _ = push_remote_safe_reports(
            &ctx.remote,
            (ceiling, None),
            now_ms,
            budget,
            &mut ctx.coverage_cache,
          )
          .await;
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
pub(super) fn spawn_safepoint_loop_with_remote<O, D, C, B>(
  cfg: &DaemonCfg,
  mgr: Rc<ShardMgr<O, D, C>>,
  backend: B,
  remote: RemoteKvStore,
  role: SafepointNodeRole,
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
    backend,
    remote,
    role,
    coverage_cache: HashMap::new(),
  };
  let stop_wait = stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    run_safepoint_loop_with_remote(mgr, ctx, poll_ms, stop_wait).await;
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn safe-point coordinator: {err}")))
}
