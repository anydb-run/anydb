//! Shard-host production coordinator driving `CompactionScheduler`, manifest commit, and `GcWatermark` updates (`R2L7_05`).

use core::time::Duration;
use std::{
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_kv_compact_sched::{
  CompactionScheduler, LevelSnapshot, SchedPolicy, SstMeta as SchedSstMeta, TierPolicy,
};
use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_format::{
  BlockHandle, DataBlock, EntryKind, FOOTER_LEN, Manifest, SstFooter, SstIndexRef,
  SstMeta as FormatSstMeta, sst_obj_key,
};
use anydb_kv_lsm::{LsmEngine, LsmErr};
use anydb_kv_shard::ShardMgr;
use anydb_net::Shutdown;
use anydb_spi_cache::BlockCache;
use anydb_spi_compact::{
  CompactErr, CompactResult, CompactScheduler, CompactionJobState, GcWatermark,
  PublishedManifestProof, SstId,
};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore};
use anydb_spi_type::{Epoch, ShardId};
use hio::{
  Either, select,
  time::{sleep, try_wall_clock_ms},
  try_spawn_local_in,
};

use super::super::{bootstrap::ListenerHandle, sched::BACKGROUND_GROUP};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::{DEFAULT_COMPACT_BOTTOMMOST_LEVEL, DEFAULT_COMPACT_LEASE_TIMEOUT_MS},
};

const MIN_COORDINATOR_POLL_MS: u64 = 10;

/// Resolved coordinator compaction policy for shards held by this node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardCompactPolicy {
  /// Poll cadence between coordinator sweeps over locally held shards.
  pub poll_ms: u64,
  /// Lease expiration threshold used to reclaim stalled worker jobs.
  pub lease_timeout_ms: u64,
  /// Compaction trigger and level-size thresholds.
  pub sched: SchedPolicy,
  /// Per-tier output block size, compression codec, and static filter settings.
  pub tier: TierPolicy,
}

impl ShardCompactPolicy {
  /// Derives coordinator policy from `DaemonCfg`, reusing `compact.nt` when configured.
  #[must_use]
  pub fn from_cfg(cfg: &DaemonCfg) -> Self {
    let (poll_ms, lease_timeout_ms, max_level) = match cfg.dir_services.compact.as_ref() {
      Some(compact) => (
        compact.poll_ms,
        compact.lease_timeout_ms,
        compact.bottommost_level,
      ),
      None => (
        cfg.node.compact_poll_ms,
        DEFAULT_COMPACT_LEASE_TIMEOUT_MS,
        DEFAULT_COMPACT_BOTTOMMOST_LEVEL,
      ),
    };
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
}

/// Summary of one coordinator pass over a single shard's `.compactions` and Manifest state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompactRoundReport {
  /// Number of expired `Running` worker leases reclaimed back to `Submitted`.
  pub reclaimed_jobs: usize,
  /// Number of finished `Compacted` jobs published to the shard Manifest and marked `Committed`.
  pub committed_jobs: usize,
  /// Whether `CompactionScheduler` submitted a new job during this round.
  pub scheduled_job: bool,
  /// Whether `GcWatermark` moved forward on `.compactions`.
  pub watermark_advanced: bool,
}

/// Formats the canonical object-storage compaction scope shared by coordinator, workers, and `SafeGc`.
#[inline]
#[must_use]
pub fn scope_for_shard(shard_id: ShardId) -> String {
  shard_id.0.to_string()
}

#[inline]
fn now_wall_ms() -> u64 {
  match try_wall_clock_ms() {
    Ok(ms) => ms,
    Err(_) => match SystemTime::now().duration_since(UNIX_EPOCH) {
      Ok(dur) => u64::try_from(dur.as_millis()).unwrap_or(u64::MAX),
      Err(_) => 0,
    },
  }
}

fn collect_leaf_handles(
  raw: &[u8],
  top_idx: SstIndexRef<'_>,
  limit_end: usize,
) -> CompactResult<Vec<BlockHandle>> {
  let mut handles = Vec::new();
  if top_idx.is_partitioned() {
    let mut top_cur = top_idx.cursor();
    while top_cur.valid() {
      let (_, part_handle) = top_cur.entry().map_err(|_| CompactErr::CorruptFormat)?;
      let part_start = usize::try_from(part_handle.off).map_err(|_| CompactErr::CorruptFormat)?;
      let part_end = part_start
        .checked_add(part_handle.len as usize)
        .ok_or(CompactErr::CorruptFormat)?;
      if part_end > limit_end {
        return Err(CompactErr::CorruptFormat);
      }
      let leaf_idx = SstIndexRef::decode_checked(&raw[part_start..part_end])
        .map_err(|_| CompactErr::CorruptFormat)?;
      let mut leaf_cur = leaf_idx.cursor();
      while leaf_cur.valid() {
        let (_, handle) = leaf_cur.entry().map_err(|_| CompactErr::CorruptFormat)?;
        handles.push(handle);
        if !leaf_cur.advance() {
          break;
        }
      }
      if !top_cur.advance() {
        break;
      }
    }
    return Ok(handles);
  }

  let mut cur = top_idx.cursor();
  while cur.valid() {
    let (_, handle) = cur.entry().map_err(|_| CompactErr::CorruptFormat)?;
    handles.push(handle);
    if !cur.advance() {
      break;
    }
  }
  Ok(handles)
}

async fn inspect_output_sst_meta<O: ObjStore>(
  obj: &O,
  scope: &str,
  out_id: SstId,
  target_level: u8,
) -> CompactResult<FormatSstMeta> {
  let key_str = sst_obj_key(scope, out_id.0);
  let key = ObjKey::parse(&key_str)
    .map_err(|err| CompactErr::InvalidInput(format!("invalid output sst key: {err}").into()))?;
  let obj_data = match obj.get(&key).await {
    Ok(data) => data,
    Err(ObjErr::NotFound) => {
      return Err(CompactErr::Unavailable(
        format!("compacted output sst {key} missing from object store").into(),
      ));
    }
    Err(err) => return Err(CompactErr::Unavailable(err.to_string().into())),
  };
  let raw = obj_data.data.as_slice();
  if raw.len() < FOOTER_LEN {
    return Err(CompactErr::CorruptFormat);
  }
  let body_limit = raw.len() - FOOTER_LEN;
  let footer = SstFooter::decode(&raw[body_limit..]).map_err(|_| CompactErr::CorruptFormat)?;
  let idx_start = usize::try_from(footer.index_off).map_err(|_| CompactErr::CorruptFormat)?;
  let idx_end = idx_start
    .checked_add(footer.index_len as usize)
    .ok_or(CompactErr::CorruptFormat)?;
  if idx_end > body_limit {
    return Err(CompactErr::CorruptFormat);
  }
  let top_idx =
    SstIndexRef::decode_checked(&raw[idx_start..idx_end]).map_err(|_| CompactErr::CorruptFormat)?;
  let handles = collect_leaf_handles(raw, top_idx, body_limit)?;

  let mut min_key: Option<Vec<u8>> = None;
  let mut max_key = Vec::new();
  let mut tombstone_cnt = 0_u64;
  for handle in handles {
    let blk_start = usize::try_from(handle.off).map_err(|_| CompactErr::CorruptFormat)?;
    let blk_end = blk_start
      .checked_add(handle.len as usize)
      .ok_or(CompactErr::CorruptFormat)?;
    if blk_end > body_limit {
      return Err(CompactErr::CorruptFormat);
    }
    let block =
      DataBlock::decode(&raw[blk_start..blk_end]).map_err(|_| CompactErr::CorruptFormat)?;
    let mut cur = block.cursor();
    while cur.valid() {
      let (entry_key, kind, _) = cur.entry().map_err(|_| CompactErr::CorruptFormat)?;
      if min_key.is_none() {
        min_key = Some(entry_key.to_vec());
      }
      max_key.clear();
      max_key.extend_from_slice(entry_key);
      if kind == EntryKind::Delete {
        tombstone_cnt = tombstone_cnt.saturating_add(1);
      }
      if !cur.advance() {
        break;
      }
    }
  }

  let min_key_bytes = min_key.unwrap_or_default();
  let mut meta = FormatSstMeta::new(
    out_id.0,
    target_level,
    min_key_bytes,
    max_key,
    raw.len() as u64,
    footer.entry_cnt,
  );
  meta.min_ts = footer.min_ts;
  meta.max_ts = footer.max_ts;
  meta.tombstone_cnt = tombstone_cnt;
  Ok(meta)
}

fn level_snapshot_from_manifest(manifest: &Manifest) -> LevelSnapshot {
  let mut sst_li = Vec::with_capacity(manifest.sst_li.len());
  for sst in &manifest.sst_li {
    sst_li.push(SchedSstMeta {
      id: SstId(sst.sst_id),
      level: sst.level,
      size_byte: sst.size_byte,
      entry_cnt: sst.entry_cnt,
      tombstone_cnt: sst.tombstone_cnt,
      min_key: sst.min_key.clone(),
      max_key: sst.max_key.clone(),
    });
  }
  LevelSnapshot { sst_li }
}

fn map_compact_err(shard_id: ShardId, stage: &str, err: CompactErr) -> Error {
  Error::Server(format!(
    "shard compaction {stage} failed shard={}: {err}",
    shard_id.0
  ))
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
  let already_live = !job.output_sst_li.is_empty()
    && job
      .output_sst_li
      .iter()
      .all(|out_id| snap.sst_li.iter().any(|s| s.sst_id == out_id.0))
    && job
      .input_sst_li
      .iter()
      .all(|in_id| !snap.sst_li.iter().any(|s| s.sst_id == in_id.0));
  if already_live {
    let cur_ver = engine
      .manifest_obj_ver()
      .unwrap_or(snap.edit_seq)
      .max(base_ver.saturating_add(1));
    return Ok(PublishedManifestProof {
      shard: job.shard,
      job_id: job.id,
      job_epoch: job.epoch,
      base_manifest_ver: base_ver,
      published_manifest_ver: cur_ver,
      output_sst_li: job.output_sst_li,
    });
  }

  let mut output_meta_li = Vec::with_capacity(job.output_sst_li.len());
  for &out_id in &job.output_sst_li {
    let meta = inspect_output_sst_meta(obj, scope, out_id, job.target_level).await?;
    output_meta_li.push(meta);
  }
  let input_ids: Vec<u64> = job.input_sst_li.iter().map(|id| id.0).collect();
  let published_ver = match engine.publish_compaction(&input_ids, output_meta_li).await {
    Ok(ver) => ver,
    Err(LsmErr::ManifestConflict { version }) => {
      return Err(CompactErr::ManifestVersionMismatch {
        expected: version,
        actual: base_ver,
      });
    }
    Err(err) => return Err(CompactErr::Unavailable(err.to_string().into())),
  };
  Ok(PublishedManifestProof {
    shard: job.shard,
    job_id: job.id,
    job_epoch: job.epoch,
    base_manifest_ver: base_ver,
    published_manifest_ver: published_ver,
    output_sst_li: job.output_sst_li,
  })
}

/// Runs one non-blocking coordinator cycle for a single held shard:
/// reclaim stalled leases -> publish finished jobs + commit `.compactions` ->
/// advance `GcWatermark` -> schedule next tiered compaction if needed.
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
  let manifest = engine.manifest_snapshot();
  let cur_manifest_ver = match engine.manifest_obj_ver() {
    Some(ver) => ver,
    None => manifest.edit_seq,
  };
  let scope = scope_for_shard(shard_id);
  let mut store = CompactionsStore::new(obj.clone(), scope.as_str())
    .with_shard(shard_id)
    .with_epoch(Epoch(1))
    .with_manifest_fence(cur_manifest_ver, 0);
  store
    .sync_epoch()
    .await
    .map_err(|err| map_compact_err(shard_id, "sync_epoch", err))?;

  let pre_state = store
    .load_latest()
    .await
    .map_err(|err| map_compact_err(shard_id, "load_latest", err))?;
  let has_running = pre_state
    .job_li
    .iter()
    .any(|job| job.state == CompactionJobState::Running);
  let has_compacted = pre_state
    .job_li
    .iter()
    .any(|job| job.state == CompactionJobState::Compacted);

  let sched = CompactionScheduler::new(store, policy.sched);
  let mut report = CompactRoundReport::default();

  if has_running {
    let reclaimed = sched
      .reclaim_expired(now_ms, policy.lease_timeout_ms)
      .await
      .map_err(|err| map_compact_err(shard_id, "reclaim_expired", err))?;
    report.reclaimed_jobs = reclaimed.len();
  }

  if has_compacted {
    let scope_ref = scope.as_str();
    let committed = sched
      .commit_ready(
        |job, base_ver| publish_compacted_job_to_engine(obj, scope_ref, engine, job, base_ver),
        now_ms,
      )
      .await
      .map_err(|err| map_compact_err(shard_id, "commit_ready", err))?;
    report.committed_jobs = committed.len();
  }

  let post_state = sched
    .store()
    .load_latest()
    .await
    .map_err(|err| map_compact_err(shard_id, "reload_state", err))?;
  let post_snap = engine.manifest_snapshot();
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
        .map_err(|err| map_compact_err(shard_id, "update_gc_watermark", err))?;
      report.watermark_advanced = true;
    }
  }

  if !post_snap.sst_li.is_empty() {
    let level_snap = level_snapshot_from_manifest(&post_snap);
    let scheduled = sched
      .maybe_schedule_tiered(&level_snap, &policy.tier, now_ms)
      .await
      .map_err(|err| map_compact_err(shard_id, "maybe_schedule_tiered", err))?;
    report.scheduled_job = scheduled.is_some();
  }

  Ok(report)
}

/// Spawns the per-core shard compaction coordinator loop on `BACKGROUND_GROUP`.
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
  let stop_wait = stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let poll_dur = Duration::from_millis(policy.poll_ms);
    loop {
      let held_li = mgr.held_shard_li();
      let now_ms = now_wall_ms();
      for lease in held_li {
        if stop_wait.hit() {
          break;
        }
        let Ok(engine) = mgr.engine_live(lease.shard_id) else {
          continue;
        };
        if let Err(err) =
          drive_shard_compaction_once(&obj, lease.shard_id, &engine, policy, now_ms).await
        {
          log::warn!(
            "anydbd: shard compaction coordinator failed shard={}: {err}",
            lease.shard_id.0
          );
        }
      }
      match select(stop_wait.wait(), sleep(poll_dur)).await {
        Either::Left(()) => break,
        Either::Right(()) => {}
      }
    }
    Ok(())
  })
  .map_err(|err| {
    Error::Server(format!(
      "failed to spawn shard compaction coordinator: {err}"
    ))
  })
}
