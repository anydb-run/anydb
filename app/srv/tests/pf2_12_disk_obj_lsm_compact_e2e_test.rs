//! PF2_12 T5 E2E regression tests: direct `DiskObjStore` (1 MiB small-segment and 16 MiB
//! default-segment) through `LocalDiskObj`, `ShardMgr`, `ShardCompactPolicy`,
//! `CompactionScheduler`, and `CompactionWorker`, followed by reopen and full key verification.

#![cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-compact"))]

use core::{cell::Cell, error::Error as StdError, time::Duration};
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_kv_compact_sched::{CompactionScheduler, SchedPolicy, TierPolicy};
use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  CompactionWorker, ScopeGcTracker, WorkerCfg, WorkerOutcome, sst_obj_key,
  sweep_discovered_scopes_round,
};
use anydb_kv_format::{FilterKeyDomain, SstMeta, WalOp};
use anydb_kv_lsm::LsmEngine;
use anydb_kv_shard::{HotCfg, LeaseAuthority, RemoteLeaseClient, ShardAuthView, ShardMgr};
use anydb_kv_txn::{
  decode_mvcc_key, decode_mvcc_val, encode_mvcc_key, encode_mvcc_put_owned, encode_mvcc_val_owned,
};
use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy};
use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockLoader, CacheHint, CachePayload, CacheResult, CacheStat,
};
use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi};
use anydb_spi_compact::{CompactScheduler, CompactionJobState, SstId};
use anydb_spi_kv::WriteOp;
use anydb_spi_obj::{ChecksumAlg, ObjErr, ObjStore};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use anydb_srv::server::{
  node_kv::{ShardCompactPolicy, drive_held_shard_compaction_once, scope_for_shard},
  obj_adapter::LocalDiskObj,
};
use hio::{PlatDriver, Runtime, time::sleep};
use hio_buf::AlignedBuf;
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;
type DiskShardMgr = ShardMgr<LocalDiskObj, PlatDriver, PassThroughCache>;
type DiskLsmEngine = LsmEngine<LocalDiskObj, PlatDriver, PassThroughCache>;
type GrantRes = DriverResult<LeaseGrant>;

const ONE_MIB_SEG_BYTES: u64 = 1024 * 1024;
const ONE_MIB_STREAM_CAP: u64 = 982_785;
const DEFAULT_16M_STREAM_CAP: u64 = 16_710_945;
const SCHED_DEFAULT_MAX_OUTPUT: u64 = 8 * 1024 * 1024;
const LEASE_TTL_MS: u64 = 60_000;
const MGR_CLOCK_MS: u64 = 1_000;
const WAVE1_TS_MS: u64 = 1_000;
const WAVE2_TS_MS: u64 = 2_000;
const WRITE_BATCH_LEN: usize = 16;

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

struct TempDiskDir(PathBuf);

impl TempDiskDir {
  fn new(tag: &str) -> TestResult<Self> {
    let seq = DIR_SEQ.with(|c| {
      let next = c.get().saturating_add(1);
      c.set(next);
      next
    });
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let dir = env::temp_dir().join(format!(
      "anydb-pf2-12-e2e-{tag}-{}-{seq}-{nanos}",
      process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir)?;
    Ok(Self(dir))
  }
}

impl Drop for TempDiskDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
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
  fn put(&self, _k: BlockKey, _d: AlignedBuf, _h: CacheHint) -> CacheResult<AdmitDecision> {
    Ok(AdmitDecision::Reject)
  }
  fn invalidate(&self, _key: BlockKey) -> CacheResult<bool> {
    Ok(false)
  }
  fn stat(&self) -> CacheStat {
    CacheStat::default()
  }
}

#[derive(Clone)]
struct HeldLeaseAuthority {
  clock_ms: Rc<Cell<u64>>,
  fenced_epoch: Rc<Cell<Epoch>>,
  serviceable: Rc<Cell<Option<LeaseGrant>>>,
  seq: Rc<Cell<u64>>,
}

impl HeldLeaseAuthority {
  fn new(clock_ms: Rc<Cell<u64>>, fenced_epoch: Rc<Cell<Epoch>>) -> Self {
    Self {
      clock_ms,
      fenced_epoch,
      serviceable: Rc::new(Cell::new(None)),
      seq: Rc::new(Cell::new(0)),
    }
  }

  fn stale_epoch(&self, epoch: Epoch) -> DriverErr {
    DriverErr::StaleEpoch {
      expected: self.fenced_epoch.get(),
      actual: epoch,
    }
  }

  fn grant(&self, shard: ShardId, owner: NodeId, epoch: Epoch, ttl_ms: u64) -> LeaseGrant {
    LeaseGrant {
      shard,
      owner,
      epoch,
      expire_ms: DeadlineMs(self.clock_ms.get().saturating_add(ttl_ms)),
    }
  }
}

impl LeaseAuthority for HeldLeaseAuthority {
  async fn begin_handoff(&mut self, shard: ShardId, owner: NodeId) -> GrantRes {
    let epoch = Epoch(self.fenced_epoch.get().0.saturating_add(1));
    self.fenced_epoch.set(epoch);
    self.serviceable.set(None);
    self.seq.set(0);
    let mut grant = self.grant(shard, owner, epoch, 0);
    grant.expire_ms = DeadlineMs(0);
    Ok(grant)
  }

  async fn publish(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    ttl_ms: u64,
  ) -> GrantRes {
    if self.fenced_epoch.get() != epoch {
      return Err(self.stale_epoch(epoch));
    }
    self.seq.set(self.seq.get().saturating_add(1));
    let grant = self.grant(shard, owner, epoch, ttl_ms);
    self.serviceable.set(Some(grant));
    Ok(grant)
  }

  async fn renew(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    prev_gen: u64,
    ttl_ms: u64,
  ) -> GrantRes {
    if self.fenced_epoch.get() != epoch || self.seq.get() != prev_gen {
      return Err(self.stale_epoch(epoch));
    }
    self.seq.set(self.seq.get().saturating_add(1));
    let grant = self.grant(shard, owner, epoch, ttl_ms);
    self.serviceable.set(Some(grant));
    Ok(grant)
  }

  async fn revoke(
    &mut self,
    _s: ShardId,
    _o: NodeId,
    epoch: Epoch,
    prev_gen: u64,
  ) -> DriverResult<()> {
    if self.fenced_epoch.get() != epoch || self.seq.get() != prev_gen {
      return Err(self.stale_epoch(epoch));
    }
    self.serviceable.set(None);
    Ok(())
  }

  async fn sync_view(&self, _shard: ShardId) -> DriverResult<Option<(ShardAuthView, u64)>> {
    let fenced_epoch = self.fenced_epoch.get();
    if fenced_epoch.0 == 0 {
      return Ok(None);
    }
    Ok(Some((
      ShardAuthView {
        fenced_epoch,
        serviceable: self.serviceable.get(),
      },
      self.seq.get(),
    )))
  }
}

#[derive(Clone, Copy)]
struct DatasetSpec {
  val_len: usize,
  wave1_cnt: usize,
  overwrite_cnt: usize,
  delete_cnt: usize,
  wave2_new_cnt: usize,
  base_seed: u64,
  overwrite_seed: u64,
}

impl DatasetSpec {
  fn total_user_keys(self) -> usize {
    self.wave1_cnt + self.wave2_new_cnt
  }

  fn total_mvcc_entries(self) -> usize {
    self.wave1_cnt + self.overwrite_cnt + self.delete_cnt + self.wave2_new_cnt
  }
}

#[derive(Clone, Copy)]
struct ScenarioCfg {
  tag: &'static str,
  seg_bytes: Option<u64>,
  expected_cap: u64,
  expected_sched_cap: u64,
  shard_id: ShardId,
  memtable_max_byte: usize,
  block_size_byte: usize,
  l0_trigger_cnt: usize,
  min_wave1_sst_cnt: usize,
  min_l0_sst_cnt: usize,
  min_l1_sst_cnt: usize,
  min_first_sst_bytes: u64,
  spec: DatasetSpec,
}

fn random_incompressible(seed: u64, len: usize) -> Vec<u8> {
  let mut state = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
  let mut out = Vec::with_capacity(len);
  while out.len() < len {
    state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    let take = (len - out.len()).min(8);
    out.extend_from_slice(&z.to_le_bytes()[..take]);
  }
  out
}

fn user_key(idx: usize) -> Vec<u8> {
  format!("k-{idx:05}").into_bytes()
}

fn mvcc_put_val(seed: u64, val_len: usize) -> Vec<u8> {
  encode_mvcc_put_owned(random_incompressible(seed, val_len), 0)
}

fn make_put_op(idx: usize, ts_ms: u64, seed: u64, val_len: usize) -> WalOp {
  WalOp::put(
    encode_mvcc_key(&user_key(idx), HlcTs::new(ts_ms, 0)),
    mvcc_put_val(seed, val_len),
  )
}

fn make_delete_op(idx: usize, ts_ms: u64) -> WalOp {
  WalOp::put(
    encode_mvcc_key(&user_key(idx), HlcTs::new(ts_ms, 0)),
    encode_mvcc_val_owned(WriteOp::Delete, 0),
  )
}

async fn open_local_disk_obj(root: &Path, seg_bytes: Option<u64>) -> TestResult<LocalDiskObj> {
  let disk_cfg = DiskCfg {
    root: root.to_path_buf(),
    block_byte: 64 * 1024,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };
  let disk = match seg_bytes {
    Some(seg) => DiskObjStore::open_with_raw_probe(disk_cfg, None, seg).await?,
    None => DiskObjStore::open_dir(disk_cfg).await?,
  };
  Ok(LocalDiskObj::new(disk))
}

async fn open_held_shard(
  obj: &LocalDiskObj,
  shard_id: ShardId,
  fenced_epoch: Rc<Cell<Epoch>>,
  memtable_max_byte: usize,
  block_size_byte: usize,
) -> TestResult<(Rc<DiskShardMgr>, Epoch)> {
  let clock = Rc::new(Cell::new(MGR_CLOCK_MS));
  let mgr = Rc::new(
    ShardMgr::new_with_cache(
      NodeId(1),
      LEASE_TTL_MS,
      obj.clone(),
      PassThroughCache,
      HotCfg::default(),
    )?
    .with_clock_ms(Rc::clone(&clock))
    .with_lsm_limits(memtable_max_byte, block_size_byte),
  );
  let auth = HeldLeaseAuthority::new(clock, fenced_epoch);
  let mut client = RemoteLeaseClient::new(Rc::clone(&mgr), auth);
  let grant = client.acquire(shard_id).await?;
  Ok((mgr, grant.epoch))
}

async fn write_batched_puts(
  engine: &DiskLsmEngine,
  start_idx: usize,
  count: usize,
  ts_ms: u64,
  seed_base: u64,
  val_len: usize,
) -> TestResult {
  let end_idx = start_idx + count;
  let mut cur = start_idx;
  let mut batches_since_wal_flush = 0_usize;
  while cur < end_idx {
    let take = (end_idx - cur).min(WRITE_BATCH_LEN);
    let mut ops = Vec::with_capacity(take);
    for idx in cur..(cur + take) {
      ops.push(make_put_op(
        idx,
        ts_ms,
        seed_base.wrapping_add(idx as u64),
        val_len,
      ));
    }
    engine.write_batch(ops, None).await?;
    cur += take;
    batches_since_wal_flush += 1;
    if batches_since_wal_flush >= 8 {
      let _ = engine.flush_wal().await?;
      batches_since_wal_flush = 0;
    }
  }
  let _ = engine.flush_wal().await?;
  Ok(())
}

async fn write_wave2_mutations(engine: &DiskLsmEngine, spec: DatasetSpec) -> TestResult {
  write_batched_puts(
    engine,
    0,
    spec.overwrite_cnt,
    WAVE2_TS_MS,
    spec.overwrite_seed,
    spec.val_len,
  )
  .await?;
  let del_ops: Vec<_> = (spec.overwrite_cnt..(spec.overwrite_cnt + spec.delete_cnt))
    .map(|idx| make_delete_op(idx, WAVE2_TS_MS))
    .collect();
  if !del_ops.is_empty() {
    engine.write_batch(del_ops, None).await?;
  }
  write_batched_puts(
    engine,
    spec.wave1_cnt,
    spec.wave2_new_cnt,
    WAVE2_TS_MS,
    spec.base_seed,
    spec.val_len,
  )
  .await
}

fn assert_manifest_ssts(sst_li: &[SstMeta], level: u8, cap: u64) {
  for sst in sst_li {
    assert!(
      sst.level == level && sst.size_byte <= cap,
      "SST {} level={} size={} exceeded cap={cap}",
      sst.sst_id,
      sst.level,
      sst.size_byte
    );
  }
}

async fn sst_exists(obj: &LocalDiskObj, scope: &str, id: SstId) -> TestResult<bool> {
  match obj.head(&sst_obj_key(scope, id)?).await {
    Ok(_) => Ok(true),
    Err(ObjErr::NotFound) => Ok(false),
    Err(err) => Err(Box::new(err)),
  }
}

async fn run_compaction_and_gc(
  obj: &LocalDiskObj,
  mgr: &DiskShardMgr,
  shard_id: ShardId,
  policy: ShardCompactPolicy,
  cap: u64,
  staging_dir: &Path,
) -> TestResult<Vec<SstId>> {
  let scope = scope_for_shard(shard_id);
  let now_ms = 5_000_000_u64;
  let epoch = mgr.lease(shard_id).ok_or("missing held shard lease")?.epoch;

  let sched_report = drive_held_shard_compaction_once(obj, mgr, shard_id, policy, now_ms)
    .await?
    .ok_or("expected held shard compaction scheduling round")?;
  assert!(sched_report.scheduled_job && sched_report.committed_jobs == 0);

  let coord_store = CompactionsStore::new(obj.clone(), scope.as_str())
    .with_shard(shard_id)
    .with_epoch(epoch);
  let latest = coord_store.load_latest().await?;
  let submitted = latest
    .job_li
    .iter()
    .find(|j| j.state == CompactionJobState::Submitted)
    .ok_or("missing Submitted compaction job")?;
  let input_ids = submitted.input_sst_li.clone();
  let ext = coord_store
    .load_job_ext(submitted.id)
    .await?
    .ok_or("missing compaction job ext")?;
  assert_eq!(ext.max_output_bytes, cap);

  let max_l0_id = input_ids.iter().map(|id| id.0).max().unwrap_or(0);
  let manifest_next = mgr.engine_live(shard_id)?.manifest_snapshot().next_sst_id;
  let rec_next = coord_store.load_record().await?.next_sst_id;
  let next_output_sst_id = rec_next.max(manifest_next).max(max_l0_id.saturating_add(1));

  let mut worker = CompactionWorker::new(
    coord_store.clone(),
    WorkerCfg {
      worker_id: Box::from("pf2-12-e2e-worker"),
      bottommost_level: policy.sched.max_level,
      next_output_sst_id,
    },
  )
  .with_staging_dir(staging_dir.to_path_buf());
  let WorkerOutcome::Compacted { job_id, .. } = worker.run_once(now_ms + 10).await? else {
    return Err("expected CompactionWorker to execute scheduled job".into());
  };
  assert_eq!(job_id, submitted.id);

  let compacted_state = coord_store.load_latest().await?;
  let compacted_job = compacted_state
    .job_li
    .iter()
    .find(|j| j.id == job_id)
    .ok_or("missing Compacted job")?;
  assert_eq!(compacted_job.state, CompactionJobState::Compacted);
  let output_ids = compacted_job.output_sst_li.clone();
  for &id in &output_ids {
    let meta = obj.head(&sst_obj_key(&scope, id)?).await?;
    assert!(meta.size_byte <= cap);
  }

  let commit_report = drive_held_shard_compaction_once(obj, mgr, shard_id, policy, now_ms + 20)
    .await?
    .ok_or("expected held shard compaction commit round")?;
  assert!(commit_report.committed_jobs == 1 && commit_report.watermark_advanced);

  let mut tracker = ScopeGcTracker::default();
  let grace_ms = 50_u64;
  let before = sweep_discovered_scopes_round(obj, now_ms + 30, grace_ms, &mut tracker).await?;
  assert_eq!(before.batch.deleted_cnt, 0);
  let after = sweep_discovered_scopes_round(obj, now_ms + 100, grace_ms, &mut tracker).await?;
  assert_eq!(after.batch.deleted_cnt, input_ids.len());
  for &l0_id in &input_ids {
    assert!(!sst_exists(obj, &scope, l0_id).await?);
  }
  for &l1_id in &output_ids {
    assert!(sst_exists(obj, &scope, l1_id).await?);
  }
  Ok(output_ids)
}

fn assert_mvcc_row(
  actual: &(Vec<u8>, Vec<u8>),
  idx: usize,
  ts_ms: u64,
  expected_val: &[u8],
) -> TestResult {
  let expected_key = encode_mvcc_key(&user_key(idx), HlcTs::new(ts_ms, 0));
  if actual.0 != expected_key {
    let decoded = decode_mvcc_key(&actual.0);
    return Err(
      format!(
        "key mismatch at idx={idx} ts={ts_ms}: got {decoded:?}, expected {:?}",
        user_key(idx)
      )
      .into(),
    );
  }
  if actual.1 != expected_val {
    return Err(
      format!(
        "value mismatch at idx={idx} ts={ts_ms}: actual_len={} expected_len={}",
        actual.1.len(),
        expected_val.len()
      )
      .into(),
    );
  }
  Ok(())
}

async fn verify_reopened_dataset(engine: &DiskLsmEngine, spec: DatasetSpec) -> TestResult {
  let rows = engine.scan(b"", b"", false, usize::MAX).await?;
  assert_eq!(rows.len(), spec.total_mvcc_entries());

  let mut cursor = 0_usize;
  for idx in 0..spec.total_user_keys() {
    let base_seed = spec.base_seed.wrapping_add(idx as u64);
    if idx < spec.overwrite_cnt {
      let ow_seed = spec.overwrite_seed.wrapping_add(idx as u64);
      let v2 = mvcc_put_val(ow_seed, spec.val_len);
      assert_mvcc_row(&rows[cursor], idx, WAVE2_TS_MS, &v2)?;
      cursor += 1;
      let v1 = mvcc_put_val(base_seed, spec.val_len);
      assert_mvcc_row(&rows[cursor], idx, WAVE1_TS_MS, &v1)?;
      cursor += 1;
    } else if idx < spec.overwrite_cnt + spec.delete_cnt {
      let del_val = encode_mvcc_val_owned(WriteOp::Delete, 0);
      assert_mvcc_row(&rows[cursor], idx, WAVE2_TS_MS, &del_val)?;
      assert_eq!(decode_mvcc_val(&rows[cursor].1), Some(None));
      cursor += 1;
      let v1 = mvcc_put_val(base_seed, spec.val_len);
      assert_mvcc_row(&rows[cursor], idx, WAVE1_TS_MS, &v1)?;
      cursor += 1;
    } else {
      let ts = if idx < spec.wave1_cnt {
        WAVE1_TS_MS
      } else {
        WAVE2_TS_MS
      };
      let v = mvcc_put_val(base_seed, spec.val_len);
      assert_mvcc_row(&rows[cursor], idx, ts, &v)?;
      cursor += 1;
    }
  }
  assert_eq!(cursor, rows.len());

  // Spot-check point lookups across overwritten, tombstoned, wave-1, and wave-2 keys.
  let ow_key = encode_mvcc_key(&user_key(0), HlcTs::new(WAVE2_TS_MS, 0));
  assert_eq!(
    engine.get(&ow_key).await?,
    Some(mvcc_put_val(spec.overwrite_seed, spec.val_len))
  );
  let del_key = encode_mvcc_key(&user_key(spec.overwrite_cnt), HlcTs::new(WAVE2_TS_MS, 0));
  assert_eq!(
    engine.get(&del_key).await?,
    Some(encode_mvcc_val_owned(WriteOp::Delete, 0))
  );
  let mid_idx = spec.wave1_cnt / 2;
  let mid_key = encode_mvcc_key(&user_key(mid_idx), HlcTs::new(WAVE1_TS_MS, 0));
  assert_eq!(
    engine.get(&mid_key).await?,
    Some(mvcc_put_val(
      spec.base_seed.wrapping_add(mid_idx as u64),
      spec.val_len
    ))
  );
  let last_idx = spec.total_user_keys() - 1;
  let last_key = encode_mvcc_key(&user_key(last_idx), HlcTs::new(WAVE2_TS_MS, 0));
  assert_eq!(
    engine.get(&last_key).await?,
    Some(mvcc_put_val(
      spec.base_seed.wrapping_add(last_idx as u64),
      spec.val_len
    ))
  );
  Ok(())
}

async fn run_e2e_scenario(cfg: ScenarioCfg) -> TestResult {
  let root = TempDiskDir::new(cfg.tag)?;
  let scope = scope_for_shard(cfg.shard_id);
  let fenced_epoch = Rc::new(Cell::new(Epoch(0)));
  let policy = ShardCompactPolicy {
    poll_ms: 50,
    lease_timeout_ms: 500,
    sched: SchedPolicy {
      l0_trigger_cnt: cfg.l0_trigger_cnt,
      max_level: 1,
      ..SchedPolicy::default()
    },
    tier: TierPolicy::default(),
  };

  let expected_l1_ids = {
    let local_obj = open_local_disk_obj(&root.0, cfg.seg_bytes).await?;
    assert_eq!(local_obj.max_stream_obj_bytes(), Some(cfg.expected_cap));
    assert_eq!(
      policy.clamp_max_output_bytes(&local_obj, 0),
      cfg.expected_cap
    );
    assert_eq!(
      policy.clamp_max_output_bytes(&local_obj, cfg.expected_cap.saturating_mul(2)),
      cfg.expected_cap
    );
    assert_eq!(
      policy.clamp_max_output_bytes(&local_obj, 256 * 1024),
      256 * 1024
    );

    let sched = CompactionScheduler::new(
      CompactionsStore::new(local_obj.clone(), scope.as_str()),
      policy.sched,
      FilterKeyDomain::UserKeyPrefix,
    );
    assert_eq!(sched.max_output_bytes(), cfg.expected_sched_cap);

    let (mgr, _epoch) = open_held_shard(
      &local_obj,
      cfg.shard_id,
      Rc::clone(&fenced_epoch),
      cfg.memtable_max_byte,
      cfg.block_size_byte,
    )
    .await?;
    let engine = mgr.engine_live(cfg.shard_id)?;

    write_batched_puts(
      &engine,
      0,
      cfg.spec.wave1_cnt,
      WAVE1_TS_MS,
      cfg.spec.base_seed,
      cfg.spec.val_len,
    )
    .await?;
    let _ = engine.flush().await?.ok_or("expected wave 1 flush")?;
    let wave1_snap = engine.manifest_snapshot();
    assert!(wave1_snap.sst_li.len() >= cfg.min_wave1_sst_cnt);
    assert!(
      wave1_snap
        .sst_li
        .iter()
        .any(|sst| sst.size_byte >= cfg.min_first_sst_bytes)
    );

    write_wave2_mutations(&engine, cfg.spec).await?;
    let _ = engine.flush().await?.ok_or("expected wave 2 flush")?;
    let pre_snap = engine.manifest_snapshot();
    assert!(pre_snap.sst_li.len() >= cfg.min_l0_sst_cnt);
    assert_manifest_ssts(&pre_snap.sst_li, 0, cfg.expected_cap);

    let staging_dir = root.0.join("staging");
    let output_ids = run_compaction_and_gc(
      &local_obj,
      &mgr,
      cfg.shard_id,
      policy,
      cfg.expected_cap,
      &staging_dir,
    )
    .await?;
    assert!(output_ids.len() >= cfg.min_l1_sst_cnt);

    let post_snap = engine.manifest_snapshot();
    assert_eq!(post_snap.sst_li.len(), output_ids.len());
    assert!(
      post_snap
        .sst_li
        .iter()
        .any(|sst| sst.size_byte >= cfg.min_first_sst_bytes)
    );
    assert_manifest_ssts(&post_snap.sst_li, 1, cfg.expected_cap);

    mgr.drain_shard(cfg.shard_id).await?;
    drop(engine);
    drop(mgr);
    drop(local_obj);
    output_ids
  };

  sleep(Duration::from_millis(10)).await;

  // Reopen DiskObjStore and ShardMgr from disk and verify every single MVCC key/value.
  let reopened_obj = open_local_disk_obj(&root.0, cfg.seg_bytes).await?;
  assert_eq!(reopened_obj.max_stream_obj_bytes(), Some(cfg.expected_cap));
  let (reopened_mgr, _reopened_epoch) = open_held_shard(
    &reopened_obj,
    cfg.shard_id,
    fenced_epoch,
    cfg.memtable_max_byte,
    cfg.block_size_byte,
  )
  .await?;
  let reopened_engine = reopened_mgr.engine_live(cfg.shard_id)?;
  let reopened_snap = reopened_engine.manifest_snapshot();
  assert_eq!(reopened_snap.sst_li.len(), expected_l1_ids.len());
  assert_manifest_ssts(&reopened_snap.sst_li, 1, cfg.expected_cap);
  verify_reopened_dataset(&reopened_engine, cfg.spec).await?;
  reopened_mgr.drain_shard(cfg.shard_id).await?;
  Ok(())
}

#[test]
fn pf2_12_e2e_1m_disk_obj_lsm_compact_and_reopen() -> TestResult {
  Runtime::new()?.block_on(Box::pin(run_e2e_scenario(ScenarioCfg {
    tag: "1m-seg",
    seg_bytes: Some(ONE_MIB_SEG_BYTES),
    expected_cap: ONE_MIB_STREAM_CAP,
    expected_sched_cap: ONE_MIB_STREAM_CAP,
    shard_id: ShardId(101),
    memtable_max_byte: 16 * 1024 * 1024,
    block_size_byte: 16 * 1024,
    l0_trigger_cnt: 4,
    min_wave1_sst_cnt: 5,
    min_l0_sst_cnt: 8,
    min_l1_sst_cnt: 6,
    min_first_sst_bytes: 512 * 1024,
    spec: DatasetSpec {
      val_len: 24 * 1024,
      wave1_cnt: 224,
      overwrite_cnt: 16,
      delete_cnt: 8,
      wave2_new_cnt: 48,
      base_seed: 0x1100_0000,
      overwrite_seed: 0x2200_0000,
    },
  })))
}

#[test]
fn pf2_12_e2e_16m_default_disk_obj_cross_segment_lsm_compact_and_reopen() -> TestResult {
  // 608 * 32 KiB = 19.0 MiB (> 16 MiB default segment), forcing single-memtable flush
  // and L0->L1 compaction output splitting across the 16 MiB segment ceiling.
  Runtime::new()?.block_on(Box::pin(run_e2e_scenario(ScenarioCfg {
    tag: "16m-default-seg",
    seg_bytes: None,
    expected_cap: DEFAULT_16M_STREAM_CAP,
    expected_sched_cap: SCHED_DEFAULT_MAX_OUTPUT,
    shard_id: ShardId(202),
    memtable_max_byte: 32 * 1024 * 1024,
    block_size_byte: 64 * 1024,
    l0_trigger_cnt: 2,
    min_wave1_sst_cnt: 2,
    min_l0_sst_cnt: 3,
    min_l1_sst_cnt: 2,
    min_first_sst_bytes: SCHED_DEFAULT_MAX_OUTPUT + 1,
    spec: DatasetSpec {
      val_len: 32 * 1024,
      wave1_cnt: 608,
      overwrite_cnt: 8,
      delete_cnt: 4,
      wave2_new_cnt: 16,
      base_seed: 0x3300_0000,
      overwrite_seed: 0x4400_0000,
    },
  })))
}
