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
/// Bounded RPC deadline of one coordination round.
const ROUND_TIMEOUT_MS: u64 = 5_000;
/// Validity of the member reports submitted by the local node.
const REPORT_TTL_MS: u64 = 30_000;
/// Fallback initial coverage roster version before the first owner response populates the cache.
const DEFAULT_COVERAGE_VER: u64 = 1;
/// Maximum terminal 2PC records reclaimed per shard per maintenance round.
const TXN_CLEANUP_BATCH_LIMIT: u32 = 256;

fn round_deadline() -> Result<DeadlineMs> {
  let budget = TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(ROUND_TIMEOUT_MS)),
    None,
    None,
  );
  Ok(
    budget
      .effective_deadline_checked()
      .map_err(|err| Error::Server(format!("safe-point round deadline unavailable: {err}")))?
      .unwrap_or(DeadlineMs(u64::MAX)),
  )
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
  let lease_li = mgr.held_shard_li();
  if lease_li.is_empty() {
    return Ok(SafepointRoundReport::default());
  }
  let deadline = round_deadline()?;
  let Some(lease_floor_ts) = scan_gc_lease_floor(backend, now_wall_ms, deadline)
    .await
    .map_err(|err| Error::Server(format!("SYS_GC_LEASE floor read failed: {err}")))?
  else {
    return Ok(SafepointRoundReport::default());
  };
  let ceiling = tso_to_hlc_u64(lease_floor_ts);
  if ceiling == HlcTs::ZERO {
    return Ok(SafepointRoundReport::default());
  }
  let mut report = SafepointRoundReport {
    lease_floor_ts,
    advanced_shard_cnt: 0,
  };
  for lease in lease_li {
    let roster = match mgr.active_coverage_roster(lease.shard_id, lease.epoch) {
      Ok(Some(roster)) => roster,
      Ok(None) => continue,
      Err(err) => {
        log::debug!(
          "anydbd: safe-point roster unavailable shard={}: {err}",
          lease.shard_id.0
        );
        continue;
      }
    };
    let (coverage_ver, member_li) = roster;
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
        log::debug!(
          "anydbd: local safe-point report failed shard={} epoch={}: {err}",
          lease.shard_id.0,
          lease.epoch.0
        );
      }
    }
    let mut report_li = match mgr.collect_fresh_member_reports(lease.shard_id, lease.epoch) {
      Ok(report_li) => report_li,
      Err(err) => {
        log::debug!(
          "anydbd: safe-point reports unavailable shard={} epoch={}: {err}",
          lease.shard_id.0,
          lease.epoch.0
        );
        continue;
      }
    };
    for member_report in &mut report_li {
      if member_report.safe_upper_ts > ceiling {
        member_report.safe_upper_ts = ceiling;
      }
    }
    if report_li.len() != member_li.len() {
      continue;
    }
    match mgr
      .advance_read_floor(lease.shard_id, lease.epoch, coverage_ver, &report_li)
      .await
    {
      Ok(proof) => {
        if proof.floor > HlcTs::ZERO {
          report.advanced_shard_cnt = report.advanced_shard_cnt.saturating_add(1);
        }
      }
      Err(err) => {
        log::debug!(
          "anydbd: safe-point floor advance failed shard={} epoch={}: {err}",
          lease.shard_id.0,
          lease.epoch.0
        );
      }
    }
  }
  Ok(report)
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
      Err(err) => {
        log::warn!("anydbd: safe-point wall clock unavailable: {err}");
      }
    }
    match select(stop.wait(), sleep(poll)).await {
      Either::Left(()) => break,
      Either::Right(()) => {}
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
  for sid in 0..remote.client.shard_count() {
    if let Ok(target) = remote.client.route_shard(ShardId(u64::from(sid)), now_ms)
      && !target.is_local
      && target.owner != self_node
      && target.shard_epoch.is_some()
      && remote.client.has_live_peer(target.owner)
    {
      return true;
    }
  }
  false
}

fn all_shards_have_epoch(remote: &RemoteKvStore, now_ms: u64) -> bool {
  let cnt = remote.client.shard_count();
  if cnt == 0 {
    return false;
  }
  for sid in 0..cnt {
    let assigned = remote
      .client
      .route_shard(ShardId(u64::from(sid)), now_ms)
      .is_ok_and(|target| target.shard_epoch.is_some());
    if !assigned {
      return false;
    }
  }
  true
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

/// Pushes this node's clamped safe-point observation to remote shard owners.
///
/// Only shards owned by a live remote peer with a known epoch receive a report; locally owned
/// shards are updated directly by [`drive_safepoint_round`]. Any routing or RPC failure fails
/// closed for that shard and never fabricates another node's report.
async fn push_remote_safe_reports(
  remote: &RemoteKvStore,
  ceiling: HlcTs,
  now_ms: u64,
  budget: CallBudget,
  coverage_cache: &mut HashMap<(ShardId, Epoch), u64>,
) {
  let self_node = remote.client.self_node();
  let self_member = KvCoverageMember {
    node_id: self_node.0,
    core_id: 0,
    keyspace_id: 0,
  };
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
    let key = (shard, epoch);
    let initial_ver = coverage_cache
      .get(&key)
      .copied()
      .unwrap_or(DEFAULT_COVERAGE_VER);
    let mut req = KvMemberSafeReportReq {
      wire_ver: 0,
      shard_id: shard.0,
      epoch: Some(epoch.0),
      member: self_member,
      coverage_ver: initial_ver,
      has_oldest_active: false,
      oldest_active_ms: 0,
      oldest_active_log: 0,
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
          break;
        }
        Ok(resp) if resp.coverage_ver > 0 && resp.coverage_ver != req.coverage_ver => {
          let sent_ver = req.coverage_ver;
          cache_coverage_ver(coverage_cache, shard, epoch, resp.coverage_ver);
          if attempt == 0 && !budget.is_expired() {
            req.coverage_ver = resp.coverage_ver;
            continue;
          }
          log::debug!(
            "anydbd: remote safe-point report coverage mismatch shard={} owner={} epoch={} sent={} active={}",
            shard.0,
            target.owner.0,
            epoch.0,
            sent_ver,
            resp.coverage_ver
          );
          break;
        }
        Ok(_) => {
          log::debug!(
            "anydbd: remote safe-point report rejected shard={} owner={} epoch={} coverage_ver={}",
            shard.0,
            target.owner.0,
            epoch.0,
            req.coverage_ver
          );
          break;
        }
        Err(err) => {
          if matches!(err, KvRpcErr::StaleEpoch { .. } | KvRpcErr::NotHeld(_)) {
            coverage_cache.remove(&key);
          }
          log::debug!(
            "anydbd: remote safe-point report failed shard={} owner={} epoch={}: {err}",
            shard.0,
            target.owner.0,
            epoch.0
          );
          break;
        }
      }
    }
  }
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
    let floor = match mgr.authorized_gc_floor(lease.shard_id, lease.epoch) {
      Ok(Some(proof)) if proof.floor > HlcTs::ZERO => proof.floor,
      Ok(_) => continue,
      Err(err) => {
        log::debug!(
          "anydbd: cleanup floor check failed shard={} epoch={}: {err}",
          lease.shard_id.0,
          lease.epoch.0
        );
        continue;
      }
    };
    if let Err(err) = remote
      .coord
      .cleanup_txns_on_shard(lease.shard_id, floor, None, TXN_CLEANUP_BATCH_LIMIT, budget)
      .await
    {
      log::debug!(
        "anydbd: txn cleanup failed shard={} epoch={}: {err}",
        lease.shard_id.0,
        lease.epoch.0
      );
    }
  }
}

async fn drive_safepoint_maintenance_round<O, D, C, B>(
  mgr: &ShardMgr<O, D, C>,
  backend: &B,
  remote: &RemoteKvStore,
  now_wall_ms: u64,
  coverage_cache: &mut HashMap<(ShardId, Epoch), u64>,
) where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
  B: KvStore,
{
  let deadline = match round_deadline() {
    Ok(dl) => dl,
    Err(err) => {
      log::warn!("anydbd: {err}");
      return;
    }
  };
  let now_ms = match remote.refresh_now() {
    Ok(now) => now,
    Err(err) => {
      log::debug!("anydbd: safe-point monotonic clock unavailable: {err}");
      return;
    }
  };
  let budget = match remote.client.call_budget(Some(deadline)) {
    Ok(budget) => budget,
    Err(err) => {
      log::debug!("anydbd: safe-point call budget unavailable: {err}");
      return;
    }
  };
  // Avoid fanning out SYS_GC_LEASE scans while any shard lacks an epoch, which would
  // trigger AcquireOnDemand on unallocated shards during cluster startup.
  if all_shards_have_epoch(remote, now_ms) {
    let round_res = drive_safepoint_round(mgr, backend, now_wall_ms).await;
    let lease_floor_ts = match round_res {
      Ok(report) => Some(report.lease_floor_ts),
      Err(err) => {
        log::warn!("anydbd: safe-point coordinator failed: {err}");
        None
      }
    };
    if let Some(floor_ts) = lease_floor_ts
      && has_remote_live_shard(remote, now_ms)
    {
      let effective_floor_ts = if floor_ts > 0 {
        Some(floor_ts)
      } else if mgr.held_shard_li().is_empty() {
        match scan_gc_lease_floor(backend, now_wall_ms, deadline).await {
          Ok(ts) => ts,
          Err(err) => {
            log::debug!("anydbd: remote safe-point lease floor read failed: {err}");
            None
          }
        }
      } else {
        None
      };
      if let Some(ts) = effective_floor_ts {
        let ceiling = tso_to_hlc_u64(ts);
        if ceiling > HlcTs::ZERO {
          push_remote_safe_reports(remote, ceiling, now_ms, budget, coverage_cache).await;
        }
      }
    }
  }
  cleanup_held_shards(mgr, remote, budget).await;
}

async fn run_safepoint_loop_with_remote<O, D, C, B>(
  mgr: Rc<ShardMgr<O, D, C>>,
  backend: B,
  remote: RemoteKvStore,
  poll_ms: u64,
  stop: Shutdown,
) where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
  B: KvStore + 'static,
{
  let poll = Duration::from_millis(poll_ms);
  let mut coverage_cache: HashMap<(ShardId, Epoch), u64> = HashMap::new();
  loop {
    match try_wall_clock_ms() {
      Ok(now_wall_ms) => {
        drive_safepoint_maintenance_round(
          &mgr,
          &backend,
          &remote,
          now_wall_ms,
          &mut coverage_cache,
        )
        .await;
      }
      Err(err) => {
        log::warn!("anydbd: safe-point wall clock unavailable: {err}");
      }
    }
    match select(stop.wait(), sleep(poll)).await {
      Either::Left(()) => break,
      Either::Right(()) => {}
    }
  }
}

/// Spawns the per-core safe-point coordinator with remote reporting and 2PC txn cleanup.
pub(super) fn spawn_safepoint_loop_with_remote<O, D, C, B>(
  cfg: &DaemonCfg,
  mgr: Rc<ShardMgr<O, D, C>>,
  backend: B,
  remote: RemoteKvStore,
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
    run_safepoint_loop_with_remote(mgr, backend, remote, poll_ms, stop_wait).await;
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn safe-point coordinator: {err}")))
}
