//! Shard-host production coordinator driving `CompactionScheduler`, manifest commit, and `GcWatermark` updates (`R2L7_05`).
mod sst_meta;
#[cfg(all(
  feature = "role-compact",
  any(feature = "role-sql", feature = "role-s3")
))]
mod usage;

use core::{cmp::Reverse, fmt::Display, future::Future, time::Duration};
use std::{
  collections::{BTreeMap, BTreeSet, BinaryHeap},
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_kv_compact_sched::{
  CompactionPlanner, CompactionScheduler, LevelSnapshot, SchedPolicy, TierPolicy,
};
use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts, map_obj_err};
use anydb_kv_format::FilterKeyDomain;
use anydb_kv_lsm::{LsmEngine, LsmErr};
use anydb_kv_shard::ShardMgr;
use anydb_net::Shutdown;
use anydb_spi_cache::BlockCache;
use anydb_spi_compact::{
  CompactErr, CompactResult, CompactScheduler, CompactionJob, CompactionJobState, GcWatermark,
  PublishedManifestProof,
};
use anydb_spi_obj::{DeleteCond, ListPageReq, ObjKey, ObjStore};
use anydb_spi_type::{Epoch, ShardId, hlc_to_tso_u64};
use hio_ctrl::ExpBackoff;
use hio_exec::{Either, cold_pin, select, sleep, try_spawn_local_in, try_wall_clock_ms};

use self::sst_meta::{
  cleanup_committed_output_stats, ensure_compaction_sst_floor, inspect_output_sst_meta,
  level_snapshot_from_manifest, sweep_stale_output_stats,
};
#[cfg(all(
  feature = "role-compact",
  any(feature = "role-sql", feature = "role-s3")
))]
pub use self::usage::{
  BottommostUsageReconcileCtx, drive_held_shard_compaction_once_with_usage,
  reconcile_committed_bottommost_usage, spawn_shard_compact_loop_with_usage,
};
use super::super::{bootstrap::ListenerHandle, sched::BACKGROUND_GROUP};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::{DEFAULT_COMPACT_BOTTOMMOST_LEVEL, DEFAULT_COMPACT_LEASE_TIMEOUT_MS},
};
const MIN_COORDINATOR_POLL_MS: u64 = 10;
const ACTIVE_POLL_CAP_MS: u64 = 5_000;
const IDLE_POLL_CAP_MS: u64 = 30_000;
const COMPACTIONS_GC_MIN_AGE_MS: u64 = 300_000;
const USAGE_REPORT_RETAIN_CNT: usize = 2;
const USAGE_LIST_LIMIT: usize = 256;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardCompactPolicy {
  pub poll_ms: u64,
  pub lease_timeout_ms: u64,
  pub sched: SchedPolicy,
  pub tier: TierPolicy,
}
impl ShardCompactPolicy {
  pub fn from_cfg(cfg: &DaemonCfg) -> Self {
    let compact = cfg.dir_services.compact.as_ref();
    let poll_ms = compact.map_or(cfg.node.compact_poll_ms, |c| c.poll_ms);
    let lease_timeout_ms = compact.map_or(DEFAULT_COMPACT_LEASE_TIMEOUT_MS, |c| c.lease_timeout_ms);
    let max_level = compact.map_or(DEFAULT_COMPACT_BOTTOMMOST_LEVEL, |c| c.bottommost_level);
    Self {
      poll_ms: poll_ms.max(MIN_COORDINATOR_POLL_MS),
      lease_timeout_ms: lease_timeout_ms.max(1),
      sched: SchedPolicy {
        max_level: max_level.max(1),
        ..SchedPolicy::default()
      },
      tier: TierPolicy::default(),
    }
  }

  /// Clamps `max_output_bytes` against `obj.max_stream_obj_bytes()` when present (`0` = unbounded).
  #[must_use]
  pub fn clamp_max_output_bytes<O: ObjStore>(&self, obj: &O, max_output_bytes: u64) -> u64 {
    match obj.max_stream_obj_bytes() {
      Some(cap) if max_output_bytes == 0 || max_output_bytes > cap => cap,
      _ => max_output_bytes,
    }
  }
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompactRoundReport {
  pub reclaimed_jobs: usize,
  pub committed_jobs: usize,
  pub reconciled_reports: usize,
  pub scheduled_job: bool,
  pub watermark_advanced: bool,
}
pub fn scope_for_shard(shard_id: ShardId) -> String {
  shard_id.0.to_string()
}
fn now_wall_ms() -> u64 {
  try_wall_clock_ms().unwrap_or_else(|_| {
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |dur| u64::try_from(dur.as_millis()).unwrap_or(u64::MAX))
  })
}
fn map_compact_err(shard_id: ShardId, stage: &str, err: CompactErr) -> Error {
  Error::Server(format!(
    "shard compaction {stage} failed shard={}: {err}",
    shard_id.0
  ))
}
fn parse_usage_job_id(prefix: &str, key: &str) -> Option<u64> {
  key
    .strip_prefix(prefix)?
    .strip_suffix(".ausg")?
    .parse()
    .ok()
}
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct UsageReportEntry {
  job_id: u64,
  key: ObjKey,
  version: u64,
}
async fn delete_usage_report<O: ObjStore>(
  store: &CompactionsStore<O>,
  key: &ObjKey,
  version: u64,
) -> CompactResult<usize> {
  let cond = DeleteCond::if_version(version).with_fence(store.fence_scope(), store.epoch());
  Ok(usize::from(
    store.inner().delete(key, cond).await.map_err(map_obj_err)?,
  ))
}
pub async fn sweep_expired_usage_reports<O: ObjStore>(
  store: &CompactionsStore<O>,
  active_job_li: &[CompactionJob],
  retain_cnt: usize,
) -> CompactResult<usize> {
  let prefix = format!("compactions/{}/usage/", store.scope());
  let mut active: Vec<u64> = active_job_li.iter().map(|job| job.id.get()).collect();
  active.sort_unstable();
  active.dedup();
  let mut req = ListPageReq::prefix(&prefix, USAGE_LIST_LIMIT);
  let mut retained: BinaryHeap<Reverse<UsageReportEntry>> = BinaryHeap::with_capacity(retain_cnt);
  let mut deleted = 0_usize;
  loop {
    let page = store.inner().list_page(&req).await.map_err(map_obj_err)?;
    if !page.valid_for(&req) {
      return Err(CompactErr::CorruptFormat);
    }
    for item in page.item_li {
      let Some(job_id) = parse_usage_job_id(&prefix, item.key.as_str()) else {
        continue;
      };
      if active.binary_search(&job_id).is_ok() {
        continue;
      }
      let entry = UsageReportEntry {
        job_id,
        key: item.key,
        version: item.version,
      };
      if retain_cnt == 0 {
        deleted =
          deleted.saturating_add(delete_usage_report(store, &entry.key, entry.version).await?);
      } else if retained.len() < retain_cnt {
        retained.push(Reverse(entry));
      } else if retained
        .peek()
        .is_some_and(|min| entry.job_id > min.0.job_id)
      {
        if let Some(Reverse(evicted)) = retained.pop() {
          deleted = deleted
            .saturating_add(delete_usage_report(store, &evicted.key, evicted.version).await?);
        }
        retained.push(Reverse(entry));
      } else {
        deleted =
          deleted.saturating_add(delete_usage_report(store, &entry.key, entry.version).await?);
      }
    }
    if !page.truncated {
      break;
    }
    req.start_after = page.next_cursor;
  }
  Ok(deleted)
}
async fn publish_compacted_job_to_engine<O, D, C>(
  obj: &O,
  scope: &str,
  engine: &LsmEngine<O, D, C>,
  job: anydb_spi_compact::CompactionJob,
  base_ver: u64,
) -> CompactResult<PublishedManifestProof>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
{
  let snap = engine.manifest_snapshot();
  let live = |id: u64| snap.sst_li.iter().any(|s| s.sst_id == id);
  let already_live = !job.input_sst_li.is_empty()
    && job.output_sst_li.iter().all(|id| live(id.0))
    && job.input_sst_li.iter().all(|id| !live(id.0));
  let mut published_manifest_ver = snap.edit_seq;
  if !already_live {
    let mut output_meta_li = Vec::with_capacity(job.output_sst_li.len());
    for &out_id in &job.output_sst_li {
      output_meta_li.push(
        inspect_output_sst_meta(obj, scope, out_id, job.target_level, engine.key_domain()).await?,
      );
    }
    let input_ids: Vec<u64> = job.input_sst_li.iter().map(|id| id.0).collect();
    match engine.publish_compaction(&input_ids, output_meta_li).await {
      Ok(_) => {}
      Err(LsmErr::ManifestConflict { version }) => {
        return Err(CompactErr::ManifestVersionMismatch {
          expected: version,
          actual: base_ver,
        });
      }
      Err(err) => return Err(CompactErr::Unavailable(err.to_string().into())),
    }
    published_manifest_ver = engine.manifest_snapshot().edit_seq;
  }
  Ok(PublishedManifestProof {
    shard: job.shard,
    job_id: job.id,
    job_epoch: job.epoch,
    base_manifest_ver: base_ver,
    published_manifest_ver,
    output_sst_li: job.output_sst_li,
  })
}
pub async fn drive_shard_compaction_once<O, D, C>(
  obj: &O,
  shard_id: ShardId,
  engine: &LsmEngine<O, D, C>,
  policy: ShardCompactPolicy,
  now_ms: u64,
) -> Result<CompactRoundReport>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
{
  drive_shard_compaction_once_with_gc_floor(obj, shard_id, engine, policy, now_ms, None).await
}
#[derive(Clone, Copy)]
pub(super) struct CompactRoundCtx {
  pub(super) policy: ShardCompactPolicy,
  pub(super) now_ms: u64,
  pub(super) authorized_gc_floor: Option<u64>,
  pub(super) allow_gc_sweep: bool,
}
pub async fn drive_shard_compaction_once_with_gc_floor<O, D, C>(
  obj: &O,
  shard_id: ShardId,
  engine: &LsmEngine<O, D, C>,
  policy: ShardCompactPolicy,
  now_ms: u64,
  authorized_gc_floor: Option<u64>,
) -> Result<CompactRoundReport>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
{
  let ctx = CompactRoundCtx {
    policy,
    now_ms,
    authorized_gc_floor,
    allow_gc_sweep: true,
  };
  drive_shard_compaction_once_inner(obj, shard_id, engine, ctx)
    .await
    .map(|(report, ..)| report)
}
async fn schedule_tiered_with_max_output<O: ObjStore>(
  store: &CompactionsStore<O>,
  domain: FilterKeyDomain,
  snap: &LevelSnapshot,
  ctx: CompactRoundCtx,
  max_output_bytes: u64,
) -> CompactResult<Option<CompactionJob>> {
  if snap
    .sst_li
    .iter()
    .any(|s| domain.cmp_keys(&s.min_key, &s.max_key).is_gt())
  {
    return Err(CompactErr::InvalidInput(
      "SST metadata has min_key > max_key".into(),
    ));
  }
  let state = store.load_state().await?;
  let mut in_flight = BTreeSet::new();
  for job in &state.job_li {
    if matches!(
      job.state,
      CompactionJobState::Submitted | CompactionJobState::Running | CompactionJobState::Compacted
    ) {
      for &id in &job.input_sst_li {
        in_flight.insert(id);
      }
    }
  }
  let mut planner = CompactionPlanner::new(ctx.policy.sched, domain);
  planner.set_gc_safe_point(ctx.authorized_gc_floor);
  let Some((plan, tier_spec)) =
    planner.plan_tiered_with_in_flight(snap, &ctx.policy.tier, &in_flight)
  else {
    return Ok(None);
  };
  let job = store
    .plan_job_at_safe_point(
      PlanJobOpts {
        shard: store.shard(),
        input_sst_li: plan.input_sst_li,
        target_level: plan.target_level,
        fence: state.manifest_fence,
        tier_spec: Some(tier_spec),
        key_range: CompactionRange::full(),
        max_output_bytes,
        can_drop_tombstones: plan.can_drop_tombstones,
        input_level_li: plan.input_level_li,
        now_ms: ctx.now_ms,
      },
      plan.gc_safe_point_ts,
    )
    .await?;
  Ok(Some(job))
}

async fn drive_shard_compaction_once_inner<O, D, C>(
  obj: &O,
  shard_id: ShardId,
  engine: &LsmEngine<O, D, C>,
  ctx: CompactRoundCtx,
) -> Result<(CompactRoundReport, Vec<CompactionJob>, bool, bool)>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
{
  let CompactRoundCtx {
    policy,
    now_ms,
    authorized_gc_floor,
    allow_gc_sweep,
  } = ctx;
  let manifest = engine.manifest_snapshot();
  let cur_manifest_ver = manifest.edit_seq;
  let scope = scope_for_shard(shard_id);
  let cerr = |stage: &str, err| map_compact_err(shard_id, stage, err);
  let mut store = CompactionsStore::new(obj.clone(), scope.as_str())
    .with_shard(shard_id)
    .with_epoch(Epoch(1))
    .with_manifest_fence(cur_manifest_ver, 0);
  store
    .sync_epoch()
    .await
    .map_err(|e| cerr("sync_epoch", e))?;
  let pre_state = store
    .load_latest()
    .await
    .map_err(|e| cerr("load_latest", e))?;
  let has_job = |want: CompactionJobState| pre_state.job_li.iter().any(|job| job.state == want);
  let has_running = has_job(CompactionJobState::Running);
  let has_compacted = has_job(CompactionJobState::Compacted);
  let sched = CompactionScheduler::new(store, policy.sched, engine.key_domain());
  let sched = match authorized_gc_floor.filter(|&ts| ts > 0) {
    Some(safe_point) => sched.with_gc_safe_point(safe_point),
    None => sched,
  };
  let mut report = CompactRoundReport::default();
  if has_running {
    let reclaimed = sched
      .reclaim_expired(now_ms, policy.lease_timeout_ms)
      .await
      .map_err(|e| cerr("reclaim_expired", e))?;
    report.reclaimed_jobs = reclaimed.len();
  }
  let mut committed = Vec::new();
  if has_compacted {
    let scope_ref = scope.as_str();
    committed = sched
      .commit_ready(
        |job, base_ver| publish_compacted_job_to_engine(obj, scope_ref, engine, job, base_ver),
        now_ms,
      )
      .await
      .map_err(|e| cerr("commit_ready", e))?;
    report.committed_jobs = committed.len();
    if !committed.is_empty() {
      cleanup_committed_output_stats(sched.store(), &committed)
        .await
        .map_err(|e| cerr("cleanup_output_stats", e))?;
    }
  }
  let post_state = if report.reclaimed_jobs > 0 || report.committed_jobs > 0 {
    sched
      .store()
      .load_latest()
      .await
      .map_err(|e| cerr("reload_state", e))?
  } else {
    pre_state
  };
  let mut post_snap = engine.manifest_snapshot();
  let replay_start = post_snap.wal_replay_start_seq();
  let has_active_ckpt = post_snap
    .min_active_checkpoint_manifest_seq(now_ms)
    .is_some();
  if !has_active_ckpt && post_snap.wal_flushed_seq > 0 && replay_start > post_snap.low_watermark_seq
  {
    match engine.advance_low_watermark(replay_start).await {
      Ok(advanced_wm) if advanced_wm > post_snap.low_watermark_seq => {
        post_snap = engine.manifest_snapshot();
        report.watermark_advanced = true;
      }
      Ok(_) => {}
      Err(err) => {
        log::debug!(
          "anydbd: shard wal low watermark advance failed shard={}: {err}",
          shard_id.0
        );
      }
    }
  }
  let mut gc_swept = false;
  if post_state.version > 0 {
    let safe_manifest_floor = post_snap
      .min_active_checkpoint_manifest_seq(now_ms)
      .map_or(post_snap.edit_seq, |cp_seq| cp_seq.min(post_snap.edit_seq));
    let next_wm = GcWatermark {
      min_wal_seq: post_state
        .watermark
        .min_wal_seq
        .max(post_snap.low_watermark_seq),
      min_manifest_ver: post_state
        .watermark
        .min_manifest_ver
        .max(safe_manifest_floor),
    };
    if next_wm != post_state.watermark {
      sched
        .store()
        .update_gc_watermark(next_wm)
        .await
        .map_err(|e| cerr("update_gc_watermark", e))?;
      report.watermark_advanced = true;
    }
    // Sweep when progress happened or the per-shard GC interval elapsed, keeping
    // list scans bounded even while `TERMINAL_AUDIT_WINDOW` retains terminal jobs.
    let round_progressed = report.reclaimed_jobs > 0 || report.committed_jobs > 0;
    if allow_gc_sweep || round_progressed {
      let _ = sched
        .store()
        .sweep_compactions_gc(now_ms, COMPACTIONS_GC_MIN_AGE_MS)
        .await
        .map_err(|e| cerr("sweep_compactions_gc", e))?;
      let _ =
        sweep_expired_usage_reports(sched.store(), &post_state.job_li, USAGE_REPORT_RETAIN_CNT)
          .await
          .map_err(|e| cerr("sweep_usage_reports", e))?;
      sweep_stale_output_stats(sched.store(), &post_state.job_li)
        .await
        .map_err(|e| cerr("sweep_output_stats", e))?;
      gc_swept = true;
    }
  }
  if !post_snap.sst_li.is_empty()
    && (post_state.version > 0
      || post_snap.sst_li.len() >= policy.sched.l0_trigger_cnt
      || post_snap.sst_li.iter().any(|s| s.tombstone_cnt > 0))
  {
    ensure_compaction_sst_floor(sched.store(), post_snap.next_sst_id)
      .await
      .map_err(|e| cerr("ensure_sst_floor", e))?;
    // A concurrent flush may reserve a fresh SST ID batch after `post_snap` was captured.
    let stable_next = engine.stable_next_sst_id().await;
    if stable_next > post_snap.next_sst_id {
      ensure_compaction_sst_floor(sched.store(), stable_next)
        .await
        .map_err(|e| cerr("ensure_sst_floor", e))?;
    }
    let max_output_bytes = policy.clamp_max_output_bytes(obj, 0);
    let level_snap = level_snapshot_from_manifest(&post_snap);
    let scheduled = if max_output_bytes == 0 {
      sched
        .maybe_schedule_tiered(&level_snap, &policy.tier, now_ms)
        .await
        .map_err(|e| cerr("maybe_schedule_tiered", e))?
    } else {
      schedule_tiered_with_max_output(
        sched.store(),
        engine.key_domain(),
        &level_snap,
        ctx,
        max_output_bytes,
      )
      .await
      .map_err(|e| cerr("maybe_schedule_tiered", e))?
    };
    report.scheduled_job = scheduled.is_some();
  }
  let has_active_jobs = post_state.job_li.iter().any(|j| {
    matches!(
      j.state,
      CompactionJobState::Submitted | CompactionJobState::Running | CompactionJobState::Compacted
    )
  }) || report.scheduled_job;
  Ok((report, committed, has_active_jobs, gc_swept))
}
pub fn authorized_gc_safe_point<O, D, C>(
  mgr: &ShardMgr<O, D, C>,
  shard_id: ShardId,
  epoch: Epoch,
) -> Option<u64>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
{
  let proof = match mgr.authorized_gc_floor(shard_id, epoch) {
    Ok(Some(proof)) => proof,
    Ok(None) => return None,
    Err(err) => {
      log::debug!(
        "anydbd: authorized gc floor check failed shard={} epoch={}: {err}",
        shard_id.0,
        epoch.0
      );
      return None;
    }
  };
  if proof.shard != shard_id || proof.epoch != epoch {
    return None;
  }
  match hlc_to_tso_u64(proof.floor) {
    Ok(ts) if ts > 0 => Some(ts),
    Ok(_) => None,
    Err(err) => {
      log::warn!(
        "anydbd: authorized gc floor HLC conversion failed shard={} epoch={}: {err}",
        shard_id.0,
        epoch.0
      );
      None
    }
  }
}
fn held_shard_compaction_ctx<O, D, C>(
  mgr: &ShardMgr<O, D, C>,
  shard_id: ShardId,
) -> Option<(LsmEngine<O, D, C>, Option<u64>)>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
{
  let lease = mgr.lease(shard_id)?;
  let engine = match mgr.engine_live(shard_id) {
    Ok(engine) => engine,
    Err(err) => {
      log::debug!(
        "anydbd: held shard compaction engine unavailable shard={} epoch={}: {err}",
        shard_id.0,
        lease.epoch.0
      );
      return None;
    }
  };
  (engine.epoch() == lease.epoch)
    .then(|| (engine, authorized_gc_safe_point(mgr, shard_id, lease.epoch)))
}
async fn drive_held_shard_compaction_round<O, D, C>(
  obj: &O,
  mgr: &ShardMgr<O, D, C>,
  shard_id: ShardId,
  policy: ShardCompactPolicy,
  now_ms: u64,
  allow_gc_sweep: bool,
) -> Result<Option<(CompactRoundReport, bool, bool)>>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
{
  let Some((engine, authorized_floor)) = held_shard_compaction_ctx(mgr, shard_id) else {
    return Ok(None);
  };
  let ctx = CompactRoundCtx {
    policy,
    now_ms,
    authorized_gc_floor: authorized_floor,
    allow_gc_sweep,
  };
  drive_shard_compaction_once_inner(obj, shard_id, &engine, ctx)
    .await
    .map(|(report, _, active_jobs, gc_swept)| Some((report, active_jobs, gc_swept)))
}
pub async fn drive_held_shard_compaction_once<O, D, C>(
  obj: &O,
  mgr: &ShardMgr<O, D, C>,
  shard_id: ShardId,
  policy: ShardCompactPolicy,
  now_ms: u64,
) -> Result<Option<CompactRoundReport>>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
{
  drive_held_shard_compaction_round(obj, mgr, shard_id, policy, now_ms, true)
    .await
    .map(|opt| opt.map(|(report, ..)| report))
}
fn spawn_coordinator_err<E: Display>(err: E) -> Error {
  Error::Server(format!(
    "failed to spawn shard compaction coordinator: {err}"
  ))
}
type IdleShardFingerprint = (Epoch, u64, u64, u64, usize, u64, Option<u64>);

fn shard_idle_fingerprint<O, D, C>(
  mgr: &ShardMgr<O, D, C>,
  shard_id: ShardId,
  has_persisted_state: bool,
) -> Option<IdleShardFingerprint>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
{
  let (engine, authorized_floor) = held_shard_compaction_ctx(mgr, shard_id)?;
  let snap = engine.manifest_snapshot();
  let tombstone_cnt_sum: u64 = snap.sst_li.iter().map(|s| s.tombstone_cnt).sum();
  let effective_floor = if !snap.sst_li.is_empty() || has_persisted_state {
    authorized_floor
  } else {
    authorized_floor.map(|_| 1)
  };
  Some((
    engine.epoch(),
    snap.edit_seq,
    snap.low_watermark_seq,
    snap.wal_flushed_seq,
    snap.sst_li.len(),
    tombstone_cnt_sum,
    effective_floor,
  ))
}
async fn run_shard_compact_poller<O, D, C, F, Fut>(
  mgr: Rc<ShardMgr<O, D, C>>,
  policy: ShardCompactPolicy,
  stop: Shutdown,
  mut drive_round: F,
) where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
  F: FnMut(ShardId, u64, bool) -> Fut,
  Fut: Future<Output = Result<Option<(CompactRoundReport, bool, bool)>>>,
{
  let poll_dur = Duration::from_millis(policy.poll_ms);
  let active_max_dur = Duration::from_millis(policy.poll_ms.max(ACTIVE_POLL_CAP_MS));
  let idle_max_dur = Duration::from_millis(policy.poll_ms.max(IDLE_POLL_CAP_MS));
  let mut idle_backoff = ExpBackoff::from_duration(poll_dur, idle_max_dur).state();
  let mut idle_shards: BTreeMap<ShardId, (IdleShardFingerprint, bool, Option<u64>)> =
    BTreeMap::new();
  let mut last_gc_sweep_ms: BTreeMap<ShardId, u64> = BTreeMap::new();
  loop {
    let held_li = mgr.held_shard_li();
    idle_shards.retain(|shard_id, _| held_li.iter().any(|lease| lease.shard_id == *shard_id));
    last_gc_sweep_ms.retain(|shard_id, _| held_li.iter().any(|lease| lease.shard_id == *shard_id));
    let now_ms = now_wall_ms();
    let mut any_progressed = false;
    let mut any_active = false;
    for lease in held_li {
      if stop.hit() {
        break;
      }
      let prev_entry = idle_shards.get(&lease.shard_id).copied();
      let prev_has_state = prev_entry.is_some_and(|(_, has_st, _)| has_st);
      let fp_before = shard_idle_fingerprint(&mgr, lease.shard_id, prev_has_state);
      if let (Some(fp), Some((prev_fp, _, sweep_due))) = (fp_before, prev_entry)
        && fp == prev_fp
        && sweep_due.is_none_or(|due| now_ms < due)
      {
        continue;
      }
      let allow_gc_sweep = last_gc_sweep_ms
        .get(&lease.shard_id)
        .is_none_or(|&prev| now_ms.saturating_sub(prev) >= COMPACTIONS_GC_MIN_AGE_MS);
      match drive_round(lease.shard_id, now_ms, allow_gc_sweep).await {
        Ok(Some((report, active_jobs, gc_swept))) => {
          if gc_swept {
            last_gc_sweep_ms.insert(lease.shard_id, now_ms);
          }
          any_active |= active_jobs;
          let progressed = report.reclaimed_jobs > 0
            || report.committed_jobs > 0
            || report.reconciled_reports > 0
            || report.scheduled_job
            || report.watermark_advanced;
          let has_state = gc_swept || last_gc_sweep_ms.contains_key(&lease.shard_id);
          if progressed {
            idle_shards.remove(&lease.shard_id);
            any_progressed = true;
          } else if active_jobs {
            // Active jobs without progress must keep polling, but stay on bounded backoff.
            idle_shards.remove(&lease.shard_id);
          } else if let Some(fp_after) = shard_idle_fingerprint(&mgr, lease.shard_id, has_state) {
            let next_sweep = if has_state && !allow_gc_sweep {
              last_gc_sweep_ms
                .get(&lease.shard_id)
                .map(|&prev| prev.saturating_add(COMPACTIONS_GC_MIN_AGE_MS))
            } else {
              None
            };
            idle_shards.insert(lease.shard_id, (fp_after, has_state, next_sweep));
          }
        }
        Ok(None) => {
          idle_shards.remove(&lease.shard_id);
        }
        Err(err) => {
          idle_shards.remove(&lease.shard_id);
          log::warn!(
            "anydbd: shard compaction coordinator failed shard={}: {err}",
            lease.shard_id.0
          );
        }
      }
    }
    let wait_dur = if any_progressed {
      idle_backoff.reset();
      poll_dur
    } else if any_active {
      idle_backoff.next_equal_jitter().min(active_max_dur)
    } else {
      idle_backoff.next_equal_jitter()
    };
    match select(stop.wait(), sleep(wait_dur)).await {
      Either::Left(()) => break,
      Either::Right(()) => {}
    }
  }
}
pub fn spawn_shard_compact_loop<O, D, C>(
  cfg: &DaemonCfg,
  obj: O,
  mgr: Rc<ShardMgr<O, D, C>>,
  stop: &Shutdown,
) -> Result<ListenerHandle>
where
  O: ObjStore + Clone + 'static,
  D: 'static,
  C: BlockCache + Clone + 'static,
{
  let policy = ShardCompactPolicy::from_cfg(cfg);
  let (stop_wait, drive_mgr) = (stop.clone(), Rc::clone(&mgr));
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      run_shard_compact_poller(mgr, policy, stop_wait, move |shard_id, now_ms, allow_gc| {
        let (obj, mgr) = (obj.clone(), Rc::clone(&drive_mgr));
        async move {
          drive_held_shard_compaction_round(&obj, &mgr, shard_id, policy, now_ms, allow_gc).await
        }
      })
      .await;
      Ok(())
    }),
  )
  .map_err(spawn_coordinator_err)
}
