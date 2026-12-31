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
use anydb_kv_compact_spi::{CompactionsStore, JobTierSpec};
use anydb_kv_compact_worker::{
  CompactionWorker, ScopeGcTracker, WorkerCfg, WorkerOutcome, sst_obj_key,
  sweep_discovered_scopes_round,
};
use anydb_kv_format::{
  CodecKind, DataBlock, FOOTER_LEN, FilterKind, FilterPolicy, SstFilterRef, SstFooter, SstIndexRef,
  peek_block_codec,
};
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_kv_txn::{encode_mvcc_key, encode_mvcc_put_owned};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockLoader, CacheHint, CachePayload, CacheResult, CacheStat,
};
use anydb_spi_compact::{CompactScheduler, CompactionJobState, SstId};
use anydb_spi_obj::{ObjErr, ObjStore};
use anydb_spi_type::{Epoch, ShardId, TSO_LOGICAL_BIT};
use anydb_srv::{
  config::{build_cfg_from_dir_with_mask, configure_cmd},
  role::{CompiledRoleMask, DEFAULT_COMPACT_BOTTOMMOST_LEVEL, DEFAULT_COMPACT_LEASE_TIMEOUT_MS},
  server::node_kv::{ShardCompactPolicy, drive_shard_compaction_once, scope_for_shard},
};
use clap_args::clap::Command;
use hio::Runtime;
use hio_buf::AlignedBuf;
use hlc_clock::HlcTs;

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
    match loader.load_payload(key).await? {
      CachePayload::Slice(slice) => Ok(slice),
      CachePayload::Aligned(buf) => Ok(Rc::from(buf.as_slice())),
    }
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

async fn sst_exists(obj: &impl ObjStore, sc: &str, id: SstId) -> Result<bool, Box<dyn Error>> {
  let key = sst_obj_key(sc, id)?;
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
  Runtime::new()?.block_on(Box::pin(async {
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
    let sst1 = engine.flush().await?.ok_or("missing sst1")?;

    engine.put(b"k1".to_vec(), b"v1-mid".to_vec()).await?;
    engine.delete(b"k3".to_vec()).await?;
    let sst2 = engine.flush().await?.ok_or("missing sst2")?;

    engine.put(b"k1".to_vec(), b"v1-new".to_vec()).await?;
    engine.put(b"k4".to_vec(), b"v4-new".to_vec()).await?;
    let sst3 = engine.flush().await?.ok_or("missing sst3")?;

    let input_ids = [SstId(sst1.sst_id), SstId(sst2.sst_id), SstId(sst3.sst_id)];
    let policy = test_policy();
    let now_ms = 1_000_000_u64;

    // 1. Coordinator schedules compaction job via CompactionScheduler.
    let sched_report = drive_shard_compaction_once(&obj, shard_id, &engine, policy, now_ms).await?;
    assert!(
      sched_report.scheduled_job && sched_report.committed_jobs == 0,
      "unexpected initial coordinator report: {sched_report:?}"
    );

    let coord_store = CompactionsStore::new(obj.clone(), scope.as_str())
      .with_shard(shard_id)
      .with_epoch(Epoch(1));
    let after_sched = coord_store.load_latest().await?;
    assert!(
      after_sched.job_li.len() == 1 && after_sched.job_li[0].state == CompactionJobState::Submitted,
      "expected 1 submitted job, got {:?}",
      after_sched.job_li
    );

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
    assert!(
      commit_report.committed_jobs == 1 && commit_report.watermark_advanced,
      "expected commit + watermark advance, got {commit_report:?}"
    );

    let snap = engine.manifest_snapshot();
    assert_eq!(snap.sst_li.len(), 1);
    let live_sst = &snap.sst_li[0];
    assert!(
      live_sst.sst_id == out_id.0
        && live_sst.level == 1
        && live_sst.min_key == b"k1"
        && live_sst.max_key == b"k4",
      "unexpected compacted SST metadata: {live_sst:?}"
    );

    assert!(engine.get(b"k1").await?.as_deref() == Some(b"v1-new".as_slice()));
    assert!(engine.get(b"k2").await?.as_deref() == Some(b"v2-keep".as_slice()));
    assert!(engine.get(b"k3").await?.is_none());
    assert!(engine.get(b"k4").await?.as_deref() == Some(b"v4-new".as_slice()));

    // 4. SafeGc sweeps discovered scope and deletes obsolete L0 SSTs past grace window.
    let mut tracker = ScopeGcTracker::default();
    let grace_ms = 50;
    let first_sweep = sweep_discovered_scopes_round(&obj, now_ms + 30, grace_ms, &mut tracker)
      .await?
      .batch;
    assert_eq!(first_sweep.deleted_cnt, 0);
    let second_sweep = sweep_discovered_scopes_round(&obj, now_ms + 100, grace_ms, &mut tracker)
      .await?
      .batch;
    assert_eq!(second_sweep.deleted_cnt, input_ids.len());
    for l0_id in input_ids {
      assert!(!sst_exists(&obj, &scope, l0_id).await?);
    }
    assert!(sst_exists(&obj, &scope, out_id).await?);
    Ok(())
  }))
}

#[test]
fn r2l7_05_coordinator_reclaims_expired_worker_lease() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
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
    assert!(sched_report.scheduled_job);

    let store = CompactionsStore::new(obj.clone(), scope.as_str())
      .with_shard(shard_id)
      .with_epoch(Epoch(1));
    let claimed = store
      .claim_job("stalled-worker", t0 + 10)
      .await?
      .ok_or("expected claimed job")?;
    assert_eq!(claimed.state, CompactionJobState::Running);

    let reclaim_report = drive_shard_compaction_once(
      &obj,
      shard_id,
      &engine,
      policy,
      t0 + 10 + policy.lease_timeout_ms + 10,
    )
    .await?;
    assert_eq!(reclaim_report.reclaimed_jobs, 1);
    let state = store.load_latest().await?;
    assert!(
      state.job_li[0].state == CompactionJobState::Submitted
        && state.job_li[0].epoch > claimed.epoch
    );
    Ok(())
  }))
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
      "node_id: 1\nworker_core_cnt: 1\nconsensus_enabled: false\ndata_dir: {}\nuds_dir: {}\n",
      data_custom.display(),
      uds_custom.display()
    ),
  )?;
  write_nt(&dir_custom, "obj.nt", "enabled: true\n")?;
  write_nt(
    &dir_custom,
    "compact.nt",
    "poll_ms: 45\nheartbeat_ms: 90\nlease_timeout_ms: 450\ngc_grace_ms: 1200\nmax_job_cnt: 3\nbottommost_level: 5\n",
  )?;

  let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let cfg_custom =
    build_cfg_from_dir_with_mask(&matches, &dir_custom, CompiledRoleMask::current())?;
  let p = ShardCompactPolicy::from_cfg(&cfg_custom);
  assert_eq!(
    (p.poll_ms, p.lease_timeout_ms, p.sched.max_level),
    (45, 450, 5)
  );

  let dir_default = unique_dir("policy-default")?;
  let (data_def, uds_def) = (dir_default.join("data"), dir_default.join("uds"));
  fs::create_dir_all(&data_def)?;
  fs::create_dir_all(&uds_def)?;
  write_nt(
    &dir_default,
    "node.nt",
    &format!(
      "node_id: 2\nworker_core_cnt: 1\nconsensus_enabled: false\ndata_dir: {}\nuds_dir: {}\n",
      data_def.display(),
      uds_def.display()
    ),
  )?;
  write_nt(&dir_default, "obj.nt", "enabled: true\n")?;
  let cfg_default =
    build_cfg_from_dir_with_mask(&matches, &dir_default, CompiledRoleMask::current())?;
  let d = ShardCompactPolicy::from_cfg(&cfg_default);
  assert_eq!(d.lease_timeout_ms, DEFAULT_COMPACT_LEASE_TIMEOUT_MS);
  assert_eq!(d.sched.max_level, DEFAULT_COMPACT_BOTTOMMOST_LEVEL);

  let _ = fs::remove_dir_all(&dir_custom);
  let _ = fs::remove_dir_all(&dir_default);
  Ok(())
}

#[test]
fn ul1_16_shard_round_preserves_mvcc_versions_without_a_shard_wide_safe_point() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let shard_id = ShardId(16);
    let engine: LsmEngine<_, hio::PlatDriver, _> = LsmEngine::open_with_cache(
      LsmCfg::mvcc(shard_id.0, Epoch(1)),
      obj.clone(),
      PassThroughCache,
    )
    .await?;
    let mut versions = Vec::new();
    for ms in [80_u64, 400, 700] {
      let key = encode_mvcc_key(b"shared", HlcTs::new(ms, 0));
      let value = encode_mvcc_put_owned(ms.to_be_bytes().to_vec(), 0);
      engine.put(key.clone(), value.clone()).await?;
      engine.flush().await?.ok_or("missing input SST")?;
      versions.push((key, value));
    }
    let store = CompactionsStore::new(obj.clone(), scope_for_shard(shard_id)).with_shard(shard_id);
    // A stale scope watermark of 500 would discard the version visible at snapshot 100.
    store
      .publish_mvcc_safe_point(500_u64 << TSO_LOGICAL_BIT)
      .await?;
    let policy = test_policy();
    let report = drive_shard_compaction_once(&obj, shard_id, &engine, policy, 1_000).await?;
    assert!(report.scheduled_job);
    let rec = store.load_record().await?;
    assert_eq!(rec.job_ext_li.len(), 1);
    assert!(rec.job_ext_li[0].can_drop_tombstones);
    assert_eq!(rec.job_ext_li[0].mvcc_gc, None);

    let mut worker = CompactionWorker::new(
      store,
      WorkerCfg {
        worker_id: "ul1-16".into(),
        bottommost_level: 1,
        next_output_sst_id: 1,
      },
    );
    let WorkerOutcome::Compacted { entry_cnt, .. } = worker.run_once(1_010).await? else {
      return Err("expected a compacted L1 SST".into());
    };
    assert_eq!(entry_cnt, 3);
    let report = drive_shard_compaction_once(&obj, shard_id, &engine, policy, 1_020).await?;
    assert_eq!(report.committed_jobs, 1);
    let snap = engine.manifest_snapshot();
    assert_eq!(snap.sst_li.len(), 1);
    assert_eq!(snap.sst_li[0].level, 1);
    for (key, value) in versions {
      assert_eq!(engine.get(&key).await?, Some(value));
    }
    Ok(())
  }))
}

type TierEngine = LsmEngine<MemObjStore, hio::PlatDriver, PassThroughCache>;

/// Structural snapshot of a compacted output SST used to assert tier parameter propagation.
struct SstShape {
  filter_kind: FilterKind,
  block_codecs: Vec<CodecKind>,
  interior_raw_bytes: Vec<usize>,
}

fn inspect_sst_shape(raw: &[u8]) -> Result<SstShape, Box<dyn Error>> {
  let footer_start = raw
    .len()
    .checked_sub(FOOTER_LEN)
    .ok_or("sst shorter than footer")?;
  let footer = SstFooter::decode(&raw[footer_start..])?;
  let filter_start = usize::try_from(footer.filter_off)?;
  let filter_end = filter_start
    .checked_add(footer.filter_len as usize)
    .ok_or("filter range overflow")?;
  let filter_kind = SstFilterRef::decode(&raw[filter_start..filter_end])?.kind();
  let index_start = usize::try_from(footer.index_off)?;
  let index_end = index_start
    .checked_add(footer.index_len as usize)
    .ok_or("index range overflow")?;
  let top_index = SstIndexRef::decode_checked(&raw[index_start..index_end])?;
  let mut handle_li = Vec::new();
  let mut cur = top_index.cursor();
  while cur.valid() {
    let (_, handle) = cur.entry()?;
    if top_index.is_partitioned() {
      let leaf_start = usize::try_from(handle.off)?;
      let leaf_end = leaf_start
        .checked_add(handle.len as usize)
        .ok_or("leaf index range overflow")?;
      let leaf_index = SstIndexRef::decode_checked(&raw[leaf_start..leaf_end])?;
      let mut leaf_cur = leaf_index.cursor();
      while leaf_cur.valid() {
        let (_, leaf_handle) = leaf_cur.entry()?;
        handle_li.push(leaf_handle);
        if !leaf_cur.advance() {
          break;
        }
      }
    } else {
      handle_li.push(handle);
    }
    if !cur.advance() {
      break;
    }
  }
  let mut block_codecs = Vec::with_capacity(handle_li.len());
  let mut raw_bytes_li = Vec::with_capacity(handle_li.len());
  for handle in &handle_li {
    let start = usize::try_from(handle.off)?;
    let end = start
      .checked_add(handle.len as usize)
      .ok_or("block range overflow")?;
    let blk = &raw[start..end];
    block_codecs.push(peek_block_codec(blk)?);
    let block = DataBlock::decode(blk)?;
    let raw_bytes: usize = block
      .entry_li()?
      .iter()
      .map(|row| row.key.len() + row.val.len())
      .sum();
    raw_bytes_li.push(raw_bytes);
  }
  let interior_len = raw_bytes_li.len().saturating_sub(1);
  Ok(SstShape {
    filter_kind,
    block_codecs,
    interior_raw_bytes: raw_bytes_li[..interior_len].to_vec(),
  })
}

async fn seed_tier_payload(engine: &TierEngine) -> TestResult {
  let payload = "tier-policy-payload-".repeat(130);
  for idx in 0..160_u32 {
    let key = format!("tier:{idx:05}").into_bytes();
    let mut val = format!("v{idx:03}-").into_bytes();
    val.extend_from_slice(payload.as_bytes());
    engine.put(key, val).await?;
  }
  if engine.flush().await?.is_none() {
    return Err("expected flushed L0 SST".into());
  }
  Ok(())
}

async fn submitted_job_tier_spec(
  store: &CompactionsStore<MemObjStore>,
) -> Result<(u8, JobTierSpec), Box<dyn Error>> {
  let latest = store.load_latest().await?;
  let job = latest
    .job_li
    .iter()
    .find(|job| job.state == CompactionJobState::Submitted)
    .ok_or("missing submitted compaction job")?;
  let rec = store.load_record().await?;
  let ext = rec
    .job_ext_li
    .iter()
    .find(|meta| meta.job_id == job.id)
    .ok_or("missing compaction job ext metadata")?;
  let spec = ext
    .tier_spec
    .ok_or("missing tier spec in compaction job ext metadata")?;
  Ok((job.target_level, spec))
}

/// Runs an L0->L1 warmup round followed by an L1->L2 round and returns the cold output shape.
async fn run_cold_tier_scenario(
  shard_id: ShardId,
  cold_block_byte: u32,
) -> Result<SstShape, Box<dyn Error>> {
  let obj = MemObjStore::new();
  let scope = scope_for_shard(shard_id);
  let engine: TierEngine = LsmEngine::open_with_cache(
    LsmCfg::new(shard_id.0, Epoch(1)),
    obj.clone(),
    PassThroughCache,
  )
  .await?;
  seed_tier_payload(&engine).await?;
  let store = CompactionsStore::new(obj.clone(), scope.as_str())
    .with_shard(shard_id)
    .with_epoch(Epoch(1));
  let tier = TierPolicy::default().with_cold_block_byte(cold_block_byte);

  let warmup_policy = ShardCompactPolicy {
    poll_ms: 50,
    lease_timeout_ms: 500,
    sched: SchedPolicy {
      l0_trigger_cnt: 1,
      max_level: 2,
      ..SchedPolicy::default()
    },
    tier,
  };
  let report = drive_shard_compaction_once(&obj, shard_id, &engine, warmup_policy, 1_000).await?;
  assert!(
    report.scheduled_job,
    "expected L0->L1 warmup job: {report:?}"
  );
  let (warmup_level, warmup_spec) = submitted_job_tier_spec(&store).await?;
  assert_eq!(warmup_level, 1);
  assert_eq!(warmup_spec, tier.resolve(1));
  let mut warmup_worker = CompactionWorker::new(
    store.clone(),
    WorkerCfg {
      worker_id: Box::from("tier-policy-warmup"),
      bottommost_level: 2,
      next_output_sst_id: 10,
    },
  );
  if let WorkerOutcome::Idle = warmup_worker.run_once(1_010).await? {
    return Err("expected warmup compaction output".into());
  }
  let report = drive_shard_compaction_once(&obj, shard_id, &engine, warmup_policy, 1_020).await?;
  assert_eq!(report.committed_jobs, 1);

  let cold_policy = ShardCompactPolicy {
    poll_ms: 50,
    lease_timeout_ms: 500,
    sched: SchedPolicy {
      l0_trigger_cnt: 64,
      level_base_byte: 1,
      max_level: 3,
      ..SchedPolicy::default()
    },
    tier,
  };
  let report = drive_shard_compaction_once(&obj, shard_id, &engine, cold_policy, 2_000).await?;
  assert!(report.scheduled_job, "expected L1->L2 cold job: {report:?}");
  let (cold_level, cold_spec) = submitted_job_tier_spec(&store).await?;
  assert_eq!(cold_level, 2);
  assert_eq!(cold_spec, tier.resolve(2));
  assert_eq!(cold_spec.block_size_byte, cold_block_byte);
  assert_eq!(cold_spec.compression, CodecKind::MzstdFrame);
  assert_eq!(cold_spec.filter, FilterPolicy::Ribbon { result_bits: 8 });
  assert_eq!(cold_spec.range_digest_max_len, 16);

  let mut cold_worker = CompactionWorker::new(
    store.clone(),
    WorkerCfg {
      worker_id: Box::from("tier-policy-cold"),
      bottommost_level: 3,
      next_output_sst_id: 20,
    },
  );
  let out_id = match cold_worker.run_once(2_010).await? {
    WorkerOutcome::Compacted { output_sst_id, .. } => output_sst_id,
    WorkerOutcome::Idle => return Err("expected cold compaction output".into()),
  };
  let report = drive_shard_compaction_once(&obj, shard_id, &engine, cold_policy, 2_020).await?;
  assert_eq!(report.committed_jobs, 1);
  let snap = engine.manifest_snapshot();
  assert_eq!(snap.sst_li.len(), 1);
  assert_eq!(snap.sst_li[0].level, 2);

  let out_key = sst_obj_key(&scope, out_id)?;
  let raw = obj.get(&out_key).await?.data;
  let shape = inspect_sst_shape(&raw)?;
  assert_eq!(shape.filter_kind, FilterKind::Ribbon);
  assert!(
    !shape.block_codecs.is_empty(),
    "cold output SST must contain data blocks"
  );
  assert!(
    shape
      .block_codecs
      .iter()
      .all(|codec| *codec == CodecKind::MzstdFrame),
    "cold tier blocks must use mzstd: {:?}",
    shape.block_codecs
  );
  assert!(
    !shape.interior_raw_bytes.is_empty(),
    "expected at least two data blocks for tier block-size measurement"
  );
  Ok(shape)
}

/// Runs a single L0->L1 round with compression and filters explicitly disabled.
async fn run_disabled_tier_scenario(shard_id: ShardId) -> Result<SstShape, Box<dyn Error>> {
  let obj = MemObjStore::new();
  let scope = scope_for_shard(shard_id);
  let engine: TierEngine = LsmEngine::open_with_cache(
    LsmCfg::new(shard_id.0, Epoch(1)),
    obj.clone(),
    PassThroughCache,
  )
  .await?;
  seed_tier_payload(&engine).await?;
  let store = CompactionsStore::new(obj.clone(), scope.as_str())
    .with_shard(shard_id)
    .with_epoch(Epoch(1));
  let tier = TierPolicy::disabled(32 * 1024);
  let policy = ShardCompactPolicy {
    poll_ms: 50,
    lease_timeout_ms: 500,
    sched: SchedPolicy {
      l0_trigger_cnt: 1,
      max_level: 1,
      ..SchedPolicy::default()
    },
    tier,
  };
  let report = drive_shard_compaction_once(&obj, shard_id, &engine, policy, 3_000).await?;
  assert!(
    report.scheduled_job,
    "expected disabled-compression job: {report:?}"
  );
  let (target_level, spec) = submitted_job_tier_spec(&store).await?;
  assert_eq!(target_level, 1);
  assert_eq!(spec, tier.resolve(1));
  assert_eq!(spec.block_size_byte, 32 * 1024);
  assert_eq!(spec.compression, CodecKind::Raw);
  assert_eq!(spec.filter, FilterPolicy::Omit);
  assert_eq!(spec.range_digest_max_len, 0);

  let mut worker = CompactionWorker::new(
    store.clone(),
    WorkerCfg {
      worker_id: Box::from("tier-policy-disabled"),
      bottommost_level: 1,
      next_output_sst_id: 30,
    },
  );
  let out_id = match worker.run_once(3_010).await? {
    WorkerOutcome::Compacted { output_sst_id, .. } => output_sst_id,
    WorkerOutcome::Idle => return Err("expected disabled-compression output".into()),
  };
  let out_key = sst_obj_key(&scope, out_id)?;
  let raw = obj.get(&out_key).await?.data;
  let shape = inspect_sst_shape(&raw)?;
  assert_eq!(shape.filter_kind, FilterKind::Empty);
  assert!(
    !shape.block_codecs.is_empty(),
    "disabled-compression output SST must contain data blocks"
  );
  assert!(
    shape
      .block_codecs
      .iter()
      .all(|codec| *codec == CodecKind::Raw),
    "disabled compression must emit raw blocks: {:?}",
    shape.block_codecs
  );
  Ok(shape)
}

#[test]
fn r2l7_05_shard_compact_policy_forwards_cold_block_and_disabled_compression_tiers() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let shape32 = run_cold_tier_scenario(ShardId(51), 32 * 1024).await?;
    let shape64 = run_cold_tier_scenario(ShardId(52), 64 * 1024).await?;
    let max_32 = shape32
      .interior_raw_bytes
      .iter()
      .copied()
      .max()
      .ok_or("missing 32 KiB interior block")?;
    let min_64 = shape64
      .interior_raw_bytes
      .iter()
      .copied()
      .min()
      .ok_or("missing 64 KiB interior block")?;
    assert!(
      max_32.saturating_add(8 * 1024) < min_64,
      "64 KiB cold blocks must hold much more payload than 32 KiB blocks: {max_32} vs {min_64}"
    );
    let disabled = run_disabled_tier_scenario(ShardId(53)).await?;
    assert_eq!(disabled.filter_kind, FilterKind::Empty);
    Ok(())
  }))
}

#[cfg(all(feature = "role-obj", feature = "role-consensus"))]
#[path = "r2l7_05_compact_sched_test/real_service.rs"]
mod real_service;

#[path = "r2l7_05_compact_sched_test/checkpoint_and_sst_floor.rs"]
mod checkpoint_and_sst_floor;

#[path = "r2l7_05_compact_sched_test/usage_reconcile.rs"]
mod usage_reconcile;

#[path = "r2l7_05_compact_sched_test/commit_usage_metrics.rs"]
mod commit_usage_metrics;

#[path = "r2l7_05_compact_sched_test/gv1_47.rs"]
mod gv1_47;

#[path = "r2l7_05_compact_sched_test/gv3_41.rs"]
mod gv3_41;

#[path = "r2l7_05_compact_sched_test/sy1_11_tombstone_accounting.rs"]
mod sy1_11_tombstone_accounting;
