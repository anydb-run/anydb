//! Periodic safe-point coordinator intersecting SQL history barriers with shard read floors.
//!
//! SQL/DDL barriers and watermarks live in `SYS_GC_LEASE`, while shard read protection tracks
//! member safe-point reports and bounded reader leases. This coordinator computes the minimum
//! live bound from `SYS_GC_LEASE` (or a bounded ten-minute retention window when `!roles.sql`
//! and `SYS_GC_LEASE` is `Unconfigured`), clamps every real member report to that bound, and
//! advances each locally held shard floor through the verified roster proof. Any read failure,
//! missing member report, or declared-but-unwatermarked (`Blocked`) keyspace leaves the read
//! floor untouched so history is never reclaimed ahead of protection.
//!
//! PG `advance_gc` and `SYS_GC_TASK` draining stay with the SQL GC lease holder's maintenance
//! loop, so this coordinator never competes for the GC lease and only publishes read-side floor
//! proofs.

mod remote;

use core::time::Duration;
use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_kv_shard::{MemberSafeReport, ShardMgr};
use anydb_net::Shutdown;
use anydb_spi_cache::BlockCache;
use anydb_spi_kv::{GcLeaseFloorState, KvStore, scan_gc_lease_floor_state};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{DeadlineMs, HlcTs, compose_tso_u64, tso_to_hlc_u64};
use hio_exec::{Either, cold_pin, select, sleep, try_spawn_local_in, try_wall_clock_ms};
pub use remote::{
  QuerySafepointReport, drive_query_safepoint_round, drive_query_safepoint_round_with_mode,
  spawn_query_safepoint_loop, spawn_query_safepoint_loop_with_mode,
};
pub(super) use remote::{SafepointNodeRole, SafepointRemoteSpec, spawn_safepoint_loop_with_remote};

use super::super::{bootstrap::ListenerHandle, sched::BACKGROUND_GROUP};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
};

/// Minimum interval between safe-point coordination rounds.
const MIN_POLL_MS: u64 = 10;
/// Bounded RPC deadline of one coordination round.
const ROUND_TIMEOUT_MS: u64 = 5_000;
/// Validity of the member reports submitted by the local node.
const REPORT_TTL_MS: u64 = 60_000;
/// Bounded MVCC history retention window (10 minutes) used only when `!roles.sql`
/// and `SYS_GC_LEASE` reports `GcLeaseFloorState::Unconfigured`.
pub const PURE_KV_GC_LIFE_TIME_MS: u64 = 600_000;

/// Policy governing how `GcLeaseFloorState::Unconfigured` is handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SafepointFloorMode {
  /// SQL/PG role enabled: `GcLeaseFloorState::Unconfigured` fails closed (`None`).
  SqlRequired,
  /// Pure-KV role (`!roles.sql`): `GcLeaseFloorState::Unconfigured` falls back to
  /// `now_wall_ms - PURE_KV_GC_LIFE_TIME_MS`, while `Blocked` still fails closed.
  PureKvFallback,
}

impl SafepointFloorMode {
  /// Resolves the safe-point floor mode from whether the SQL role is active.
  #[must_use]
  pub const fn from_sql_enabled(sql_enabled: bool) -> Self {
    if sql_enabled {
      Self::SqlRequired
    } else {
      Self::PureKvFallback
    }
  }
}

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

async fn resolve_gc_lease_floor<B: KvStore>(
  backend: &B,
  mode: SafepointFloorMode,
  now_wall_ms: u64,
  deadline: DeadlineMs,
) -> Result<Option<u64>> {
  match scan_gc_lease_floor_state(backend, now_wall_ms, deadline)
    .await
    .map_err(|err| Error::Server(format!("SYS_GC_LEASE floor read failed: {err}")))?
  {
    GcLeaseFloorState::Floor(ts) => {
      let ceiling = tso_to_hlc_u64(ts);
      Ok((ts > 0 && ceiling > HlcTs::ZERO).then_some(ts))
    }
    GcLeaseFloorState::Blocked => Ok(None),
    GcLeaseFloorState::Unconfigured => match mode {
      SafepointFloorMode::SqlRequired => Ok(None),
      SafepointFloorMode::PureKvFallback => {
        let floor_ms = now_wall_ms.saturating_sub(PURE_KV_GC_LIFE_TIME_MS);
        if floor_ms == 0 {
          return Ok(None);
        }
        let ts = compose_tso_u64(floor_ms, 0)
          .map_err(|err| Error::Server(format!("pure-KV safe-point floor overflow: {err}")))?;
        Ok(Some(ts))
      }
    },
  }
}

/// Outcome of one safe-point coordination round.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SafepointRoundReport {
  /// Minimum live allowed floor loaded from `SYS_GC_LEASE` or pure-KV fallback, or zero when fail-closed.
  pub lease_floor_ts: u64,
  /// Held shards whose read floor advanced under the clamped member reports.
  pub advanced_shard_cnt: usize,
}

/// Runs one coordination round over every shard held by `mgr`, failing closed on
/// `GcLeaseFloorState::Unconfigured`.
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
  drive_safepoint_round_with_mode(mgr, backend, SafepointFloorMode::SqlRequired, now_wall_ms).await
}

/// Runs one coordination round over every shard held by `mgr` under an explicit
/// `SafepointFloorMode`.
pub async fn drive_safepoint_round_with_mode<O, D, C, B>(
  mgr: &ShardMgr<O, D, C>,
  backend: &B,
  mode: SafepointFloorMode,
  now_wall_ms: u64,
) -> Result<SafepointRoundReport>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
  B: KvStore,
{
  drive_safepoint_round_with_step(mgr, backend, mode, now_wall_ms, 0).await
}

async fn drive_safepoint_round_with_step<O, D, C, B>(
  mgr: &ShardMgr<O, D, C>,
  backend: &B,
  mode: SafepointFloorMode,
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
  let Some(lease_floor_ts) = resolve_gc_lease_floor(backend, mode, now_wall_ms, deadline).await?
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
  mode: SafepointFloorMode,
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
        if let Err(err) = drive_safepoint_round_with_mode(&mgr, &backend, mode, now_wall_ms).await {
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

/// Spawns the per-core periodic safe-point coordinator loop on the background group,
/// failing closed on `GcLeaseFloorState::Unconfigured`.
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
  spawn_safepoint_loop_with_mode(cfg, mgr, backend, SafepointFloorMode::SqlRequired, stop)
}

/// Spawns the per-core periodic safe-point coordinator loop under an explicit
/// `SafepointFloorMode`.
pub fn spawn_safepoint_loop_with_mode<O, D, C, B>(
  cfg: &DaemonCfg,
  mgr: Rc<ShardMgr<O, D, C>>,
  backend: B,
  mode: SafepointFloorMode,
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
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      run_safepoint_loop(mgr, backend, mode, poll_ms, stop_wait).await;
      Ok(())
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn safe-point coordinator: {err}")))
}
