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

use core::{ptr::from_ref, time::Duration};
use std::{cell::RefCell, collections::BTreeMap, rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_kv_shard::{MemberSafeReport, ShardMgr};
use anydb_net::Shutdown;
use anydb_spi_cache::BlockCache;
use anydb_spi_kv::{GcLeaseFloorState, KvStore, scan_gc_lease_floor_state};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs, ShardId, compose_tso_u64, tso_to_hlc_u64};
use hio_ctrl::ExpBackoff;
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
/// Idle poll cap for the local safe-point loop (4x fresher than `REPORT_TTL_MS`).
const IDLE_SAFEPOINT_POLL_MS: u64 = 15_000;
/// Minimum durable floor step in milliseconds for continuous pure-KV wall-clock drift.
const IDLE_FLOOR_STEP_MS: u64 = 60_000;
/// Interval in milliseconds for lightweight in-memory `proof_expire_ms` renewal.
const PROOF_REFRESH_INTERVAL_MS: u64 = 15_000;
/// One-day threshold separating real wall-clock timestamps from synthetic test clocks.
const CLOCK_DOMAIN_MAX_SKEW_MS: u64 = 86_400_000;
/// Bounded capacity of the per-thread idle shard floor tracker.
const MAX_IDLE_TRACKED_SHARDS: usize = 4096;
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ShardEngineStamp {
  epoch: Epoch,
  next_seq: u64,
  durable_wal_seq: u64,
  edit_seq: u64,
  wal_flushed_seq: u64,
  sst_cnt: usize,
  has_tombstones: bool,
  active_memtable_bytes: usize,
}

impl ShardEngineStamp {
  const fn is_empty_clean(&self) -> bool {
    self.next_seq <= 1
      && self.durable_wal_seq == 0
      && self.wal_flushed_seq == 0
      && self.sst_cnt == 0
      && self.active_memtable_bytes == 0
  }
}

#[derive(Debug, Clone, Copy)]
struct ShardFloorTrack {
  stamp: ShardEngineStamp,
  coverage_ver: u64,
  last_floor: HlcTs,
  last_lease_floor_ts: u64,
  last_proof_refresh_ms: u64,
  dirty_until_ms: Option<u64>,
}

thread_local! {
  static IDLE_SHARD_FLOOR_TRACKER: RefCell<BTreeMap<(usize, ShardId), ShardFloorTrack>> =
    const { RefCell::new(BTreeMap::new()) };
}

fn read_shard_engine_stamp<O, D, C>(
  mgr: &ShardMgr<O, D, C>,
  shard_id: ShardId,
) -> Option<ShardEngineStamp>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
{
  let engine = mgr.engine_live(shard_id).ok()?;
  let snap = engine.manifest_snapshot();
  Some(ShardEngineStamp {
    epoch: engine.epoch(),
    next_seq: engine.next_seq(),
    durable_wal_seq: engine.durable_wal_seq(),
    edit_seq: snap.edit_seq,
    wal_flushed_seq: snap.wal_flushed_seq,
    sst_cnt: snap.sst_li.len(),
    has_tombstones: snap.sst_li.iter().any(|s| s.tombstone_cnt > 0),
    active_memtable_bytes: engine.active_memtable_bytes(),
  })
}

fn compute_write_until_ms<O, D, C>(mgr: &ShardMgr<O, D, C>, ceiling: HlcTs) -> u64
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
{
  match mgr.try_current_wall_ms() {
    Ok(wall_ms) if wall_ms.abs_diff(ceiling.physical_ms) <= CLOCK_DOMAIN_MAX_SKEW_MS => {
      wall_ms.saturating_add(1_000)
    }
    _ => ceiling.physical_ms,
  }
}

fn update_idle_floor_tracker(key: (usize, ShardId), track: ShardFloorTrack) {
  IDLE_SHARD_FLOOR_TRACKER.with(|cell| {
    let mut map = cell.borrow_mut();
    if !map.contains_key(&key) && map.len() >= MAX_IDLE_TRACKED_SHARDS {
      map.pop_first();
    }
    map.insert(key, track);
  });
}

fn resolve_idle_shard_ceiling<O, D, C>(
  mgr: &ShardMgr<O, D, C>,
  shard_id: ShardId,
  epoch: Epoch,
  coverage_ver: u64,
  (ceiling, lease_floor_ts, min_floor_step_ms): (HlcTs, u64, u64),
) -> Option<(HlcTs, bool, Option<ShardFloorTrack>)>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
{
  let prev_floor = mgr.read_floor(shard_id, epoch).ok()?;
  let stamp = read_shard_engine_stamp(mgr, shard_id);
  let mgr_addr = from_ref(mgr) as usize;
  let now_ms = mgr.try_current_now_ms().unwrap_or(0);
  let has_auth_proof = mgr
    .authorized_gc_floor(shard_id, epoch)
    .ok()
    .flatten()
    .is_some();

  if prev_floor == HlcTs::ZERO {
    let dirty_until_ms = stamp
      .filter(|st| !st.is_empty_clean())
      .map(|_| compute_write_until_ms(mgr, ceiling));
    let next_track = stamp.map(|st| ShardFloorTrack {
      stamp: st,
      coverage_ver,
      last_floor: ceiling,
      last_lease_floor_ts: lease_floor_ts,
      last_proof_refresh_ms: now_ms,
      dirty_until_ms,
    });
    return Some((ceiling, false, next_track));
  }

  let prev_track = IDLE_SHARD_FLOOR_TRACKER
    .with(|cell| cell.borrow().get(&(mgr_addr, shard_id)).copied())
    .filter(|t| t.stamp.epoch == epoch && t.last_floor == prev_floor);

  let Some(cur_stamp) = stamp else {
    let step_ms = if min_floor_step_ms >= 1_000 {
      min_floor_step_ms.saturating_add((shard_id.0 % 30).saturating_mul(1_000))
    } else {
      min_floor_step_ms
    };
    let shard_ceiling = if ceiling.physical_ms < prev_floor.physical_ms.saturating_add(step_ms) {
      prev_floor
    } else {
      ceiling
    };
    return Some((shard_ceiling, false, None));
  };

  let mut dirty_until_ms = match prev_track {
    None => {
      if cur_stamp.is_empty_clean() {
        None
      } else {
        Some(ceiling.physical_ms)
      }
    }
    Some(prev) => {
      let mut dirty = prev.dirty_until_ms;
      if dirty.is_some_and(|until| prev_floor.physical_ms >= until)
        && !cur_stamp.has_tombstones
        && cur_stamp.active_memtable_bytes == 0
      {
        dirty = None;
      }
      if prev.stamp != cur_stamp || cur_stamp.active_memtable_bytes > 0 {
        let write_until = compute_write_until_ms(mgr, ceiling);
        dirty = Some(dirty.map_or(write_until, |until| until.max(write_until)));
      }
      dirty
    }
  };

  let cov_changed = prev_track.is_some_and(|t| t.coverage_ver != coverage_ver);
  let lease_advanced = prev_track.is_some_and(|t| lease_floor_ts > t.last_lease_floor_ts);
  let step_ms = if min_floor_step_ms >= 1_000 {
    min_floor_step_ms.saturating_add((shard_id.0 % 30).saturating_mul(1_000))
  } else {
    min_floor_step_ms
  };

  let shard_ceiling = if dirty_until_ms.is_none() && !cur_stamp.has_tombstones && !cov_changed {
    prev_floor
  } else if (cur_stamp.has_tombstones && lease_advanced)
    || ceiling.physical_ms >= prev_floor.physical_ms.saturating_add(step_ms)
  {
    ceiling
  } else {
    prev_floor
  };

  let skip_in_mem_refresh = shard_ceiling == prev_floor
    && has_auth_proof
    && prev_track.is_some_and(|t| {
      t.coverage_ver == coverage_ver
        && now_ms >= t.last_proof_refresh_ms
        && now_ms.saturating_sub(t.last_proof_refresh_ms) < PROOF_REFRESH_INTERVAL_MS
    });

  let refresh_ms = if skip_in_mem_refresh {
    prev_track.map_or(now_ms, |t| t.last_proof_refresh_ms)
  } else {
    now_ms
  };

  let next_track = ShardFloorTrack {
    stamp: cur_stamp,
    coverage_ver,
    last_floor: shard_ceiling,
    last_lease_floor_ts: lease_floor_ts,
    last_proof_refresh_ms: refresh_ms,
    dirty_until_ms,
  };
  Some((shard_ceiling, skip_in_mem_refresh, Some(next_track)))
}

/// Runs one coordination round over every shard held by `mgr` with an explicit
/// durable floor advancement step in milliseconds.
pub async fn drive_safepoint_round_with_step<O, D, C, B>(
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
  let mgr_addr = from_ref(mgr) as usize;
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
    let (shard_ceiling, skip_in_mem_refresh, next_track) = if min_floor_step_ms > 0 {
      let Some(res) = resolve_idle_shard_ceiling(
        mgr,
        lease.shard_id,
        lease.epoch,
        coverage_ver,
        (ceiling, lease_floor_ts, min_floor_step_ms),
      ) else {
        log::debug!("anydbd: safe-point read floor unavailable shard={sid} epoch={ep}");
        continue;
      };
      res
    } else {
      (ceiling, false, None)
    };
    if skip_in_mem_refresh {
      report.advanced_shard_cnt = report.advanced_shard_cnt.saturating_add(1);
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
        safe_upper_ts: shard_ceiling,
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
        if let Some(mut track) = next_track {
          track.last_floor = proof.floor;
          // Only retire `dirty_until_ms` once the committed floor (not just the ceiling)
          // actually surpasses `until`, so active historical reader pins retain dirty state.
          if track
            .dirty_until_ms
            .is_some_and(|until| proof.floor.physical_ms >= until)
            && !track.stamp.has_tombstones
            && track.stamp.active_memtable_bytes == 0
          {
            track.dirty_until_ms = None;
          }
          update_idle_floor_tracker((mgr_addr, lease.shard_id), track);
        }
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
  let poll_dur = Duration::from_millis(poll_ms);
  let idle_max_dur = Duration::from_millis(poll_ms.max(IDLE_SAFEPOINT_POLL_MS));
  let mut backoff = ExpBackoff::from_duration(poll_dur, idle_max_dur).state();
  let min_floor_step_ms = match mode {
    SafepointFloorMode::SqlRequired => 1,
    SafepointFloorMode::PureKvFallback => IDLE_FLOOR_STEP_MS,
  };
  let mut prev_floors: BTreeMap<ShardId, (Epoch, HlcTs)> = BTreeMap::new();
  loop {
    let mut floor_progressed = false;
    match try_wall_clock_ms() {
      Ok(now_wall_ms) => {
        if let Err(err) =
          drive_safepoint_round_with_step(&mgr, &backend, mode, now_wall_ms, min_floor_step_ms)
            .await
        {
          log::warn!("anydbd: safe-point coordinator failed: {err}");
        } else {
          let held_li = mgr.held_shard_li();
          prev_floors.retain(|sid, _| held_li.iter().any(|l| l.shard_id == *sid));
          for lease in held_li {
            if let Ok(floor) = mgr.read_floor(lease.shard_id, lease.epoch) {
              let cur = (lease.epoch, floor);
              if prev_floors.insert(lease.shard_id, cur) != Some(cur) {
                floor_progressed = true;
              }
            }
          }
        }
      }
      Err(err) => log::warn!("anydbd: safe-point wall clock unavailable: {err}"),
    }
    let wait_dur = if floor_progressed {
      backoff.reset();
      poll_dur
    } else {
      backoff.next_equal_jitter()
    };
    if matches!(select(stop.wait(), sleep(wait_dur)).await, Either::Left(())) {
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
