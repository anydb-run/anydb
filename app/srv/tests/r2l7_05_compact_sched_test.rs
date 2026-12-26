#![cfg(all(feature = "role-kv", feature = "role-compact"))]

use core::{cell::Cell, error::Error};
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_kv_compact_sched::{SchedPolicy, TierPolicy};
use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  CompactionWorker, ScopeGcTracker, WorkerCfg, WorkerOutcome, sst_obj_key, sweep_discovered_scopes,
};
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockLoader, CacheHint, CacheResult, CacheStat,
};
use anydb_spi_compact::{CompactScheduler, CompactionJobState, SstId};
use anydb_spi_obj::{ObjErr, ObjStore};
use anydb_spi_type::{Epoch, ShardId};
use anydb_srv::{
  config::{build_cfg_from_dir_with_mask, configure_cmd},
  role::{CompiledRoleMask, DEFAULT_COMPACT_BOTTOMMOST_LEVEL, DEFAULT_COMPACT_LEASE_TIMEOUT_MS},
  server::node_kv::{ShardCompactPolicy, drive_shard_compaction_once, scope_for_shard},
};
use clap_args::clap::Command;
use hio::Runtime;
use hio_buf::AlignedBuf;

type TestResult = Result<(), Box<dyn Error>>;

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

#[derive(Clone, Default)]
struct PassThroughCache;

impl BlockCache for PassThroughCache {
  type Block = Rc<[u8]>;

  async fn get(&self, _key: BlockKey) -> CacheResult<Option<Self::Block>> {
    Ok(None)
  }

  async fn get_or_load<L: BlockLoader>(
    &self,
    key: BlockKey,
    loader: &L,
    _hint: CacheHint,
  ) -> CacheResult<Self::Block> {
    let buf = loader.load(key).await?;
    Ok(Rc::from(buf.as_ref()))
  }

  fn put(&self, _key: BlockKey, _data: AlignedBuf, _hint: CacheHint) -> CacheResult<AdmitDecision> {
    Ok(AdmitDecision::Reject)
  }

  fn invalidate(&self, _key: BlockKey) -> CacheResult<bool> {
    Ok(false)
  }

  fn stat(&self) -> CacheStat {
    CacheStat::default()
  }
}

fn unique_dir(tag: &str) -> Result<PathBuf, Box<dyn Error>> {
  let seq = DIR_SEQ.with(|c| {
    let next = c.get() + 1;
    c.set(next);
    next
  });
  let nonce = match SystemTime::now().duration_since(UNIX_EPOCH) {
    Ok(dur) => dur.as_nanos(),
    Err(_) => 0,
  };
  let dir = env::temp_dir().join(format!(
    "anydb-r2l7-05-{tag}-{}-{seq}-{nonce}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

fn write_nt(dir: &Path, name: &str, body: &str) -> TestResult {
  fs::write(dir.join(name), body)?;
  Ok(())
}

async fn sst_exists(obj: &MemObjStore, scope: &str, sst_id: SstId) -> Result<bool, Box<dyn Error>> {
  let key = sst_obj_key(scope, sst_id)?;
  match obj.head(&key).await {
    Ok(_) => Ok(true),
    Err(ObjErr::NotFound) => Ok(false),
    Err(err) => Err(Box::new(err)),
  }
}

fn test_policy() -> ShardCompactPolicy {
  ShardCompactPolicy {
    poll_ms: 50,
    lease_timeout_ms: 500,
    sched: SchedPolicy {
      l0_trigger_cnt: 3,
      max_level: 1,
      ..SchedPolicy::default()
    },
    tier: TierPolicy::default(),
  }
}

#[test]
fn r2l7_05_end_to_end_flush_sched_worker_commit_and_safegc() -> TestResult {
  Runtime::new()?.block_on(async {
    let obj = MemObjStore::new();
    let shard_id = ShardId(7);
    let scope = scope_for_shard(shard_id);
    let engine: LsmEngine<_, hio::PlatDriver, _> = LsmEngine::open_with_cache(
      LsmCfg::new(shard_id.0, Epoch(1)),
      obj.clone(),
      PassThroughCache,
    )
    .await?;

    // Flush three overlapping L0 SSTs so tiered compaction triggers at l0_trigger_cnt=3.
    engine.put(b"k1".to_vec(), b"v1-old".to_vec()).await?;
    engine.put(b"k2".to_vec(), b"v2-keep".to_vec()).await?;
    engine.put(b"k3".to_vec(), b"v3-del".to_vec()).await?;
    let sst1 = engine
      .flush()
      .await?
      .ok_or("expected first flushed L0 SST")?;

    engine.put(b"k1".to_vec(), b"v1-mid".to_vec()).await?;
    engine.delete(b"k3".to_vec()).await?;
    let sst2 = engine
      .flush()
      .await?
      .ok_or("expected second flushed L0 SST")?;

    engine.put(b"k1".to_vec(), b"v1-new".to_vec()).await?;
    engine.put(b"k4".to_vec(), b"v4-new".to_vec()).await?;
    let sst3 = engine
      .flush()
      .await?
      .ok_or("expected third flushed L0 SST")?;

    let input_ids = [SstId(sst1.sst_id), SstId(sst2.sst_id), SstId(sst3.sst_id)];
    let policy = test_policy();
    let now_ms = 1_000_000_u64;

    // 1. Coordinator schedules compaction job via CompactionScheduler.
    let sched_report = drive_shard_compaction_once(&obj, shard_id, &engine, policy, now_ms).await?;
    if !sched_report.scheduled_job || sched_report.committed_jobs != 0 {
      return Err(format!("unexpected initial coordinator report: {sched_report:?}").into());
    }

    let coord_store = CompactionsStore::new(obj.clone(), scope.as_str())
      .with_shard(shard_id)
      .with_epoch(Epoch(1));
    let after_sched = coord_store.load_latest().await?;
    if after_sched.job_li.len() != 1 || after_sched.job_li[0].state != CompactionJobState::Submitted
    {
      return Err(format!("expected 1 submitted job, got {:?}", after_sched.job_li).into());
    }

    // 2. Worker executes merge and marks job Compacted with new L1 output SST.
    let mut worker = CompactionWorker::new(
      coord_store.clone(),
      WorkerCfg {
        worker_id: Box::from("worker-r2l7-05"),
        bottommost_level: 1,
        next_output_sst_id: 1,
      },
    );
    let out_id = match worker.run_once(now_ms + 10).await? {
      WorkerOutcome::Compacted { output_sst_id, .. } => output_sst_id,
      WorkerOutcome::Idle => return Err("expected worker to compact scheduled job".into()),
    };

    // 3. Coordinator publishes VersionEdit to LsmEngine, commits job, and advances GcWatermark.
    let commit_report =
      drive_shard_compaction_once(&obj, shard_id, &engine, policy, now_ms + 20).await?;
    if commit_report.committed_jobs != 1 || !commit_report.watermark_advanced {
      return Err(format!("expected commit + watermark advance, got {commit_report:?}").into());
    }

    let snap = engine.manifest_snapshot();
    if snap.sst_li.len() != 1 {
      return Err(format!("expected 1 live compacted L1 SST, got {:?}", snap.sst_li).into());
    }
    let live_sst = &snap.sst_li[0];
    if live_sst.sst_id != out_id.0
      || live_sst.level != 1
      || live_sst.min_key != b"k1"
      || live_sst.max_key != b"k4"
    {
      return Err(format!("unexpected compacted SST metadata: {live_sst:?}").into());
    }

    // Verify merged reads through LsmEngine reflect latest values and folded tombstone.
    if engine.get(b"k1").await?.as_deref() != Some(b"v1-new".as_slice()) {
      return Err("expected compacted k1 == v1-new".into());
    }
    if engine.get(b"k2").await?.as_deref() != Some(b"v2-keep".as_slice()) {
      return Err("expected compacted k2 == v2-keep".into());
    }
    if engine.get(b"k3").await?.is_some() {
      return Err("expected bottommost tombstone k3 to be dropped".into());
    }
    if engine.get(b"k4").await?.as_deref() != Some(b"v4-new".as_slice()) {
      return Err("expected compacted k4 == v4-new".into());
    }

    // 4. SafeGc sweeps discovered scope and deletes obsolete L0 SSTs past grace window.
    let mut tracker = ScopeGcTracker::default();
    let grace_ms = 50;
    let first_sweep = sweep_discovered_scopes(&obj, now_ms + 30, grace_ms, &mut tracker).await?;
    if first_sweep.deleted_cnt != 0 {
      return Err("first SafeGc pass must record grace timestamp without deleting".into());
    }
    let second_sweep = sweep_discovered_scopes(&obj, now_ms + 100, grace_ms, &mut tracker).await?;
    if second_sweep.deleted_cnt != input_ids.len() {
      return Err(
        format!(
          "expected SafeGc to delete {} obsolete L0 SSTs, deleted {}",
          input_ids.len(),
          second_sweep.deleted_cnt
        )
        .into(),
      );
    }

    for l0_id in input_ids {
      if sst_exists(&obj, &scope, l0_id).await? {
        return Err(format!("obsolete L0 SST {l0_id:?} was not deleted by SafeGc").into());
      }
    }
    if !sst_exists(&obj, &scope, out_id).await? {
      return Err(format!("live compacted L1 SST {out_id:?} was deleted by SafeGc").into());
    }
    Ok(())
  })
}

#[test]
fn r2l7_05_coordinator_reclaims_expired_worker_lease() -> TestResult {
  Runtime::new()?.block_on(async {
    let obj = MemObjStore::new();
    let shard_id = ShardId(11);
    let scope = scope_for_shard(shard_id);
    let engine: LsmEngine<_, hio::PlatDriver, _> = LsmEngine::open_with_cache(
      LsmCfg::new(shard_id.0, Epoch(1)),
      obj.clone(),
      PassThroughCache,
    )
    .await?;

    for idx in 0..3_u8 {
      engine.put(vec![b'a', idx], vec![b'v', idx]).await?;
      let _ = engine.flush().await?;
    }

    let policy = test_policy();
    let t0 = 2_000_000_u64;
    let sched_report = drive_shard_compaction_once(&obj, shard_id, &engine, policy, t0).await?;
    if !sched_report.scheduled_job {
      return Err("expected job submission".into());
    }

    let store = CompactionsStore::new(obj.clone(), scope.as_str())
      .with_shard(shard_id)
      .with_epoch(Epoch(1));
    let claimed = store
      .claim_job("stalled-worker", t0 + 10)
      .await?
      .ok_or("expected claimed job")?;
    if claimed.state != CompactionJobState::Running {
      return Err("expected Running job after claim".into());
    }

    let reclaim_report = drive_shard_compaction_once(
      &obj,
      shard_id,
      &engine,
      policy,
      t0 + 10 + policy.lease_timeout_ms + 10,
    )
    .await?;
    if reclaim_report.reclaimed_jobs != 1 {
      return Err(format!("expected 1 reclaimed job, got {reclaim_report:?}").into());
    }
    let state = store.load_latest().await?;
    if state.job_li[0].state != CompactionJobState::Submitted
      || state.job_li[0].epoch <= claimed.epoch
    {
      return Err(format!("reclaimed job did not reset cleanly: {:?}", state.job_li[0]).into());
    }
    Ok(())
  })
}

#[test]
fn r2l7_05_shard_compact_policy_reads_compact_nt_and_defaults() -> TestResult {
  let dir_custom = unique_dir("policy-custom")?;
  let data_custom = dir_custom.join("data");
  let uds_custom = dir_custom.join("uds");
  fs::create_dir_all(&data_custom)?;
  fs::create_dir_all(&uds_custom)?;
  write_nt(
    &dir_custom,
    "node.nt",
    &format!(
      "node_id: 1\n\
       worker_core_cnt: 1\n\
       consensus_enabled: false\n\
       data_dir: {}\n\
       uds_dir: {}\n",
      data_custom.display(),
      uds_custom.display()
    ),
  )?;
  write_nt(&dir_custom, "obj.nt", "enabled: true\n")?;
  write_nt(
    &dir_custom,
    "compact.nt",
    "poll_ms: 45\n\
     heartbeat_ms: 90\n\
     lease_timeout_ms: 450\n\
     gc_grace_ms: 1200\n\
     max_job_cnt: 3\n\
     bottommost_level: 5\n",
  )?;

  let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let cfg_custom =
    build_cfg_from_dir_with_mask(&matches, &dir_custom, CompiledRoleMask::current())?;
  let pol_custom = ShardCompactPolicy::from_cfg(&cfg_custom);
  if pol_custom.poll_ms != 45
    || pol_custom.lease_timeout_ms != 450
    || pol_custom.sched.max_level != 5
  {
    return Err(format!("custom compact.nt not applied: {pol_custom:?}").into());
  }

  let dir_default = unique_dir("policy-default")?;
  let data_def = dir_default.join("data");
  let uds_def = dir_default.join("uds");
  fs::create_dir_all(&data_def)?;
  fs::create_dir_all(&uds_def)?;
  write_nt(
    &dir_default,
    "node.nt",
    &format!(
      "node_id: 2\n\
       worker_core_cnt: 1\n\
       consensus_enabled: false\n\
       data_dir: {}\n\
       uds_dir: {}\n",
      data_def.display(),
      uds_def.display()
    ),
  )?;
  write_nt(&dir_default, "obj.nt", "enabled: true\n")?;
  let cfg_default =
    build_cfg_from_dir_with_mask(&matches, &dir_default, CompiledRoleMask::current())?;
  let pol_default = ShardCompactPolicy::from_cfg(&cfg_default);
  if pol_default.lease_timeout_ms != DEFAULT_COMPACT_LEASE_TIMEOUT_MS
    || pol_default.sched.max_level != DEFAULT_COMPACT_BOTTOMMOST_LEVEL
  {
    return Err(format!("default compact policy mismatch: {pol_default:?}").into());
  }

  let _ = fs::remove_dir_all(&dir_custom);
  let _ = fs::remove_dir_all(&dir_default);
  Ok(())
}
