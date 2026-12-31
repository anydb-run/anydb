//! Coordinator coverage for bottommost usage reports, GC sweeps, and stock reconciliation (`M07`).
use anydb_kv_compact_worker::bottommost_usage_key;
use anydb_kv_format::{DataBlock, FOOTER_LEN, SstFooter, SstIndexRef};
use anydb_kv_shard::{
  CoverageMember, CoverageRoster, GcFloorProof, HotCfg, LeaseAuthority, MemberSafeReport,
  ReaderRegReq, RemoteLeaseClient, ShardAuthView, ShardMgr,
};
use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi};
use anydb_spi_compact::{CompactionJob, CompactionJobState};
use anydb_spi_obj::{ListPageReq, PutCond};
use anydb_spi_type::{DeadlineMs, JobId, NodeId, compose_tso_u64};
use anydb_srv::server::node_kv::{
  authorized_gc_safe_point, drive_held_shard_compaction_once,
  drive_shard_compaction_once_with_gc_floor, sweep_expired_usage_reports,
};

use super::*;
type JobExtGc = Option<(Epoch, u64)>;
async fn scheduled_gc_safe_point(
  shard_id: ShardId,
  authorized_floor: Option<u64>,
) -> Result<JobExtGc, Box<dyn Error>> {
  let obj = MemObjStore::new();
  let engine: LsmEngine<_, hio::PlatDriver, _> = LsmEngine::open_with_cache(
    LsmCfg::mvcc(shard_id.0, Epoch(1)),
    obj.clone(),
    PassThroughCache,
  )
  .await?;
  for ms in [80_u64, 400, 700] {
    let key = encode_mvcc_key(b"shared", HlcTs::new(ms, 0));
    let value = encode_mvcc_put_owned(ms.to_be_bytes().to_vec(), 0);
    engine.put(key, value).await?;
    engine.flush().await?.ok_or("missing input SST")?;
  }
  let policy = test_policy();
  let report = match authorized_floor {
    Some(floor) => {
      drive_shard_compaction_once_with_gc_floor(&obj, shard_id, &engine, policy, 1_000, Some(floor))
        .await?
    }
    None => drive_shard_compaction_once(&obj, shard_id, &engine, policy, 1_000).await?,
  };
  assert!(report.scheduled_job);
  let store = CompactionsStore::new(obj.clone(), scope_for_shard(shard_id)).with_shard(shard_id);
  let rec = store.load_record().await?;
  assert_eq!(rec.job_ext_li.len(), 1);
  assert!(rec.job_ext_li[0].can_drop_tombstones);
  Ok(rec.job_ext_li[0].mvcc_gc)
}
#[test]
fn ul1_16_gc_safe_point_stays_unset_by_default_and_propagates_when_authorized() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    assert_eq!(scheduled_gc_safe_point(ShardId(31), None).await?, None);
    assert_eq!(
      scheduled_gc_safe_point(ShardId(32), Some(42_000)).await?,
      Some((Epoch(1), 42_000))
    );
    Ok(())
  }))
}
fn compaction_job(id: u64, state: CompactionJobState) -> Result<CompactionJob, Box<dyn Error>> {
  let job_id = JobId::new(id).ok_or("job id must be non zero")?;
  Ok(CompactionJob {
    id: job_id,
    shard: ShardId(41),
    input_sst_li: Vec::new(),
    output_sst_li: Vec::new(),
    target_level: 1,
    state,
    worker_id: None,
    epoch: Epoch(1),
    manifest_ver: 0,
    published_manifest_ver: None,
    heartbeat_ms: 0,
    err_msg: None,
  })
}
async fn usage_job_ids(obj: &MemObjStore, scope: &str) -> Result<Vec<u64>, Box<dyn Error>> {
  let prefix = format!("compactions/{scope}/usage/");
  let page = obj.list_page(&ListPageReq::prefix(&prefix, 64)).await?;
  let mut out = Vec::new();
  for item in page.item_li {
    let raw = item
      .key
      .as_str()
      .strip_prefix(&prefix)
      .ok_or("usage prefix")?;
    let id = raw.strip_suffix(".ausg").ok_or("usage suffix")?.parse()?;
    out.push(id);
  }
  Ok(out)
}
#[test]
fn sweep_expired_usage_reports_retains_active_and_newest_and_prunes_stale() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let shard_id = ShardId(41);
    let scope = scope_for_shard(shard_id);
    let store = CompactionsStore::new(obj.clone(), scope.clone())
      .with_shard(shard_id)
      .with_epoch(Epoch(1));
    for job_id in 1..=5_u64 {
      let key = bottommost_usage_key(&scope, JobId::new(job_id).ok_or("job id")?)?;
      obj
        .put(&key, b"AUSG-placeholder", PutCond::if_absent())
        .await?;
    }
    assert_eq!(usage_job_ids(&obj, &scope).await?, vec![1, 2, 3, 4, 5]);
    let active_li = [compaction_job(2, CompactionJobState::Submitted)?];
    assert_eq!(sweep_expired_usage_reports(&store, &active_li, 2).await?, 2);
    assert_eq!(usage_job_ids(&obj, &scope).await?, vec![2, 4, 5]);
    assert_eq!(sweep_expired_usage_reports(&store, &active_li, 2).await?, 0);
    let hist_id = ShardId(42);
    let hist_scope = scope_for_shard(hist_id);
    let hist_obj = MemObjStore::new();
    let engine: LsmEngine<_, hio::PlatDriver, _> = LsmEngine::open_with_cache(
      LsmCfg::new(hist_id.0, Epoch(1)),
      hist_obj.clone(),
      PassThroughCache,
    )
    .await?;
    for salt in 0..3_u8 {
      engine.put(vec![b'h', salt], vec![b'v', salt]).await?;
      engine.flush().await?.ok_or("missing input SST")?;
    }
    let hist_store = CompactionsStore::new(hist_obj.clone(), hist_scope.clone())
      .with_shard(hist_id)
      .with_epoch(Epoch(1));
    let first =
      drive_shard_compaction_once(&hist_obj, hist_id, &engine, test_policy(), 1_000).await?;
    assert!(first.scheduled_job);
    hist_store.save_versioned_checkpoint(1_000).await?;
    hist_store.save_versioned_checkpoint(2_000).await?;
    assert_eq!(hist_store.list_versioned_checkpoints().await?.len(), 2);
    let aged =
      drive_shard_compaction_once(&hist_obj, hist_id, &engine, test_policy(), 400_000).await?;
    assert!(!aged.scheduled_job);
    let left = hist_store.list_versioned_checkpoints().await?;
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].1, 2_000);
    Ok(())
  }))
}
#[cfg(feature = "role-sql")]
#[test]
fn reconcile_committed_bottommost_usage_converges_stock_drift() -> TestResult {
  use anydb_base::{OrgId, TimeoutBudget};
  use anydb_kv_compact_worker::{
    CompactionWorker, SpaceEntryKind, WorkerCfg, WorkerOutcome, encode_ord_space_key,
  };
  use anydb_mock_kv::spi::MockKvCluster;
  use anydb_srv::server::node_kv::{
    compact_sched::BottommostUsageReconcileCtx, reconcile_committed_bottommost_usage,
  };
  use hio_sync::AbortSource;
  use usage_reconcile_loop::{ORG_ID, db_summary, seed_drift, usage_store};
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let shard_id = ShardId(43);
    let scope = scope_for_shard(shard_id);
    let engine: LsmEngine<_, hio::PlatDriver, _> = LsmEngine::open_with_cache(
      LsmCfg::new(shard_id.0, Epoch(1)),
      obj.clone(),
      PassThroughCache,
    )
    .await?;
    let key = encode_ord_space_key(1, 10, 100, SpaceEntryKind::Data, b"r:0001");
    let value = vec![b'v'; 2];
    engine.put(key.clone(), value.clone()).await?;
    engine.flush().await?.ok_or("missing input SST")?;
    let policy = ShardCompactPolicy {
      poll_ms: 50,
      lease_timeout_ms: 500,
      sched: SchedPolicy {
        l0_trigger_cnt: 1,
        max_level: 1,
        ..SchedPolicy::default()
      },
      tier: TierPolicy::default(),
    };
    let report = drive_shard_compaction_once(&obj, shard_id, &engine, policy, 1_000).await?;
    assert!(report.scheduled_job);
    let worker_store = CompactionsStore::new(obj.clone(), scope.clone()).with_shard(shard_id);
    let mut worker = CompactionWorker::new(
      worker_store,
      WorkerCfg {
        worker_id: "m07-reconcile".into(),
        bottommost_level: 1,
        next_output_sst_id: 1,
      },
    );
    let WorkerOutcome::Compacted { job_id, .. } = worker.run_once(1_010).await? else {
      return Err("expected one bottommost compacted SST".into());
    };
    let usage_key = bottommost_usage_key(&scope, job_id)?;
    assert!(obj.get(&usage_key).await.is_ok());
    let commit = drive_shard_compaction_once(&obj, shard_id, &engine, policy, 1_020).await?;
    assert_eq!(commit.committed_jobs, 1);
    let state = CompactionsStore::new(obj.clone(), scope.clone())
      .with_shard(shard_id)
      .load_latest()
      .await?;
    let committed_li: Vec<_> = state
      .job_li
      .into_iter()
      .filter(|job| job.state == CompactionJobState::Committed)
      .collect();
    assert!(committed_li.iter().any(|job| job.id == job_id));
    let cluster = MockKvCluster::new();
    let usage_store = usage_store(&cluster)?;
    let (budget, abort_src) = (TimeoutBudget::empty(), AbortSource::new());
    let (abort, org) = (abort_src.token(), OrgId::new(ORG_ID));
    let (seed_hour, as_of_hour) = (30_u64, 40_u64);
    seed_drift(&usage_store, org, seed_hour, budget, &abort).await?;
    let before = db_summary(&usage_store, org, budget, &abort).await?;
    assert_eq!((before.data_byte, before.obj_cnt), (9_999, 7));
    let reconciled = reconcile_committed_bottommost_usage(
      &obj,
      &scope,
      &committed_li,
      as_of_hour,
      BottommostUsageReconcileCtx {
        usage_store: &usage_store,
        budget,
        abort: &abort,
      },
    )
    .await?;
    assert_eq!(reconciled, 1);
    let after = db_summary(&usage_store, org, budget, &abort).await?;
    assert_eq!(after.data_byte, (key.len() + value.len()) as u64);
    assert_eq!((after.meta_byte, after.obj_cnt), (0, 1));
    assert!(matches!(obj.get(&usage_key).await, Err(ObjErr::NotFound)));
    Ok(())
  }))
}
type HeldMgr = ShardMgr<MemObjStore, hio::PlatDriver, PassThroughCache>;
type GrantRes = DriverResult<LeaseGrant>;
const HELD_LEASE_TTL_MS: u64 = 60_000;
const SAFE_REPORT_TTL_MS: u64 = 5_000;
const HELD_MVCC_MS_LI: [u64; 5] = [50, 80, 100, 400, 700];
#[derive(Clone)]
struct HeldLeaseAuthority {
  clock_ms: Rc<Cell<u64>>,
  fenced_epoch: Rc<Cell<Epoch>>,
  serviceable: Rc<Cell<Option<LeaseGrant>>>,
  seq: Rc<Cell<u64>>,
}
impl HeldLeaseAuthority {
  fn new(clock_ms: Rc<Cell<u64>>) -> Self {
    Self {
      clock_ms,
      fenced_epoch: Rc::new(Cell::new(Epoch(0))),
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
  fn lease_grant(&self, shard: ShardId, owner: NodeId, epoch: Epoch, ttl_ms: u64) -> LeaseGrant {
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
    let mut grant = self.lease_grant(shard, owner, epoch, 0);
    grant.expire_ms = DeadlineMs(0);
    Ok(grant)
  }
  async fn publish(&mut self, s: ShardId, o: NodeId, e: Epoch, t: u64) -> GrantRes {
    if self.fenced_epoch.get() != e {
      return Err(self.stale_epoch(e));
    }
    self.seq.set(self.seq.get().saturating_add(1));
    let grant = self.lease_grant(s, o, e, t);
    self.serviceable.set(Some(grant));
    Ok(grant)
  }
  async fn renew(&mut self, s: ShardId, o: NodeId, e: Epoch, g: u64, t: u64) -> GrantRes {
    if self.fenced_epoch.get() != e || self.seq.get() != g {
      return Err(self.stale_epoch(e));
    }
    self.seq.set(self.seq.get().saturating_add(1));
    let grant = self.lease_grant(s, o, e, t);
    self.serviceable.set(Some(grant));
    Ok(grant)
  }
  async fn revoke(&mut self, _s: ShardId, _o: NodeId, e: Epoch, q: u64) -> DriverResult<()> {
    if self.fenced_epoch.get() != e || self.seq.get() != q {
      return Err(self.stale_epoch(e));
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
fn coverage_member(keyspace_id: u32) -> CoverageMember {
  CoverageMember {
    node_id: NodeId(1),
    core_id: 0,
    keyspace_id,
  }
}
fn coverage_roster(coverage_ver: u64, ks1: CoverageMember, ks2: CoverageMember) -> CoverageRoster {
  CoverageRoster {
    coverage_ver,
    member_li: vec![ks1, ks2],
  }
}
fn safe_report_with_barrier(
  member: CoverageMember,
  epoch: Epoch,
  coverage_ver: u64,
  oldest_active_ms: Option<u64>,
  safe_ms: u64,
  observed_at_ms: u64,
) -> MemberSafeReport {
  MemberSafeReport {
    member,
    owner_epoch: epoch,
    coverage_ver,
    oldest_active_ts: oldest_active_ms.map(|ms| HlcTs::new(ms, 0)),
    safe_upper_ts: HlcTs::new(safe_ms, 0),
    observed_at_ms,
    ttl_ms: SAFE_REPORT_TTL_MS,
  }
}
fn safe_report(
  member: CoverageMember,
  epoch: Epoch,
  coverage_ver: u64,
  safe_ms: u64,
  observed_at_ms: u64,
) -> MemberSafeReport {
  safe_report_with_barrier(member, epoch, coverage_ver, None, safe_ms, observed_at_ms)
}
async fn held_shard_manager(
  shard_id: ShardId,
  clock: &Rc<Cell<u64>>,
) -> Result<(MemObjStore, Rc<HeldMgr>, Epoch), Box<dyn Error>> {
  let obj = MemObjStore::new();
  let mgr = Rc::new(
    ShardMgr::new_with_cache(
      NodeId(1),
      HELD_LEASE_TTL_MS,
      obj.clone(),
      PassThroughCache,
      HotCfg::default(),
    )?
    .with_clock_ms(Rc::clone(clock)),
  );
  let auth = HeldLeaseAuthority::new(Rc::clone(clock));
  let mut client = RemoteLeaseClient::new(Rc::clone(&mgr), auth);
  let grant = client.acquire(shard_id).await?;
  Ok((obj, mgr, grant.epoch))
}
async fn seed_mvcc_versions(
  mgr: &HeldMgr,
  shard_id: ShardId,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Box<dyn Error>> {
  let engine = mgr.engine_live(shard_id)?;
  let mut version_li = Vec::with_capacity(HELD_MVCC_MS_LI.len());
  for ms in HELD_MVCC_MS_LI {
    let key = encode_mvcc_key(b"shared", HlcTs::new(ms, 0));
    let value = encode_mvcc_put_owned(ms.to_be_bytes().to_vec(), 0);
    engine.put(key.clone(), value.clone()).await?;
    if engine.flush().await?.is_none() {
      return Err("missing input SST after flush".into());
    }
    version_li.push((key, value));
  }
  Ok(version_li)
}
async fn seed_mvcc_tombstone_versions(
  mgr: &HeldMgr,
  shard_id: ShardId,
) -> Result<(), Box<dyn Error>> {
  let engine = mgr.engine_live(shard_id)?;
  let rows: [(&[u8], u64, Vec<u8>); 9] = [
    (
      &b"shared"[..],
      50,
      encode_mvcc_put_owned(50_u64.to_be_bytes().to_vec(), 0),
    ),
    (
      &b"shared"[..],
      80,
      encode_mvcc_put_owned(80_u64.to_be_bytes().to_vec(), 0),
    ),
    (
      &b"shared"[..],
      100,
      encode_mvcc_put_owned(100_u64.to_be_bytes().to_vec(), 0),
    ),
    (
      &b"shared"[..],
      400,
      encode_mvcc_put_owned(400_u64.to_be_bytes().to_vec(), 0),
    ),
    (
      &b"shared"[..],
      700,
      encode_mvcc_put_owned(700_u64.to_be_bytes().to_vec(), 0),
    ),
    (
      &b"gone"[..],
      50,
      encode_mvcc_put_owned(50_u64.to_be_bytes().to_vec(), 0),
    ),
    (&b"gone"[..], 80, vec![0_u8]),
    (
      &b"late"[..],
      300,
      encode_mvcc_put_owned(300_u64.to_be_bytes().to_vec(), 0),
    ),
    (&b"late"[..], 400, vec![0_u8]),
  ];
  for (user_key, ms, value) in rows {
    let key = encode_mvcc_key(user_key, HlcTs::new(ms, 0));
    engine.put(key, value).await?;
    if engine.flush().await?.is_none() {
      return Err("missing input SST after flush".into());
    }
  }
  Ok(())
}
fn held_compaction_store(
  obj: &MemObjStore,
  shard_id: ShardId,
  epoch: Epoch,
) -> CompactionsStore<MemObjStore> {
  CompactionsStore::new(obj.clone(), scope_for_shard(shard_id))
    .with_shard(shard_id)
    .with_epoch(epoch)
}
async fn run_held_worker(
  obj: &MemObjStore,
  shard_id: ShardId,
  epoch: Epoch,
  now_ms: u64,
  worker_id: &str,
) -> Result<(SstId, usize), Box<dyn Error>> {
  run_held_worker_at(obj, shard_id, epoch, now_ms, worker_id, 1_000).await
}
async fn run_held_worker_at(
  obj: &MemObjStore,
  shard_id: ShardId,
  epoch: Epoch,
  now_ms: u64,
  worker_id: &str,
  next_output_sst_id: u64,
) -> Result<(SstId, usize), Box<dyn Error>> {
  let mut worker = CompactionWorker::new(
    held_compaction_store(obj, shard_id, epoch),
    WorkerCfg {
      worker_id: Box::from(worker_id),
      bottommost_level: 1,
      next_output_sst_id,
    },
  );
  let WorkerOutcome::Compacted {
    output_sst_id,
    entry_cnt,
    ..
  } = worker.run_once(now_ms).await?
  else {
    return Err("expected one scheduled compaction job to finish".into());
  };
  Ok((output_sst_id, entry_cnt))
}
fn gc_test_policy(level_base_byte: u64) -> ShardCompactPolicy {
  ShardCompactPolicy {
    poll_ms: 50,
    lease_timeout_ms: 500,
    sched: SchedPolicy {
      l0_trigger_cnt: 3,
      level_base_byte,
      max_level: 2,
      ..SchedPolicy::default()
    },
    tier: TierPolicy::default(),
  }
}
async fn submitted_gc_binding(
  obj: &MemObjStore,
  shard_id: ShardId,
  epoch: Epoch,
) -> Result<JobExtGc, Box<dyn Error>> {
  let rec = held_compaction_store(obj, shard_id, epoch)
    .load_record()
    .await?;
  let submitted = rec
    .state
    .job_li
    .iter()
    .find(|job| job.state == CompactionJobState::Submitted)
    .ok_or("expected a submitted compaction job")?;
  let ext = rec
    .job_ext_li
    .iter()
    .find(|ext| ext.job_id == submitted.id)
    .ok_or("missing submitted job metadata")?;
  if !ext.can_drop_tombstones {
    return Err("expected bottommost tombstone eligibility".into());
  }
  Ok(ext.mvcc_gc)
}
async fn advance_floor_to(
  mgr: &HeldMgr,
  shard_id: ShardId,
  epoch: Epoch,
  coverage_ver: u64,
  report_li: &[MemberSafeReport],
  expected_ms: u64,
) -> Result<(), Box<dyn Error>> {
  let proof = mgr
    .advance_read_floor(shard_id, epoch, coverage_ver, report_li)
    .await?;
  if proof.floor != HlcTs::new(expected_ms, 0) {
    return Err(format!("expected {expected_ms}ms floor, got {:?}", proof.floor).into());
  }
  Ok(())
}
async fn advance_clamped_floor(
  mgr: &HeldMgr,
  shard_id: ShardId,
  epoch: Epoch,
  coverage_ver: u64,
  members: [CoverageMember; 2],
  now_ms: u64,
) -> Result<GcFloorProof, Box<dyn Error>> {
  let [ks1, ks2] = members;
  let proof = mgr
    .advance_read_floor(
      shard_id,
      epoch,
      coverage_ver,
      &[
        safe_report(ks1, epoch, coverage_ver, 500, now_ms),
        safe_report(ks2, epoch, coverage_ver, 100, now_ms),
      ],
    )
    .await?;
  if proof.floor != HlcTs::new(100, 0) {
    return Err(format!("expected the 100ms member clamp, got {:?}", proof.floor).into());
  }
  Ok(proof)
}
async fn sst_entry_keys(
  obj: &MemObjStore,
  scope: &str,
  sst_id: SstId,
) -> Result<Vec<Vec<u8>>, Box<dyn Error>> {
  let raw = obj.get(&sst_obj_key(scope, sst_id)?).await?.data;
  if raw.len() < FOOTER_LEN {
    return Err("compaction output SST is truncated".into());
  }
  let body_limit = raw.len() - FOOTER_LEN;
  let footer = SstFooter::decode(&raw[body_limit..])?;
  let idx_start = usize::try_from(footer.index_off)?;
  let idx_end = idx_start
    .checked_add(footer.index_len as usize)
    .ok_or("top index range overflow")?;
  let top_idx = SstIndexRef::decode_checked(&raw[idx_start..idx_end])?;
  let mut block_li = Vec::new();
  let mut cur = top_idx.cursor();
  while cur.valid() {
    let (_, handle) = cur.entry()?;
    if top_idx.is_partitioned() {
      let part_start = usize::try_from(handle.off)?;
      let part_end = part_start
        .checked_add(handle.len as usize)
        .ok_or("partition index range overflow")?;
      let leaf_idx = SstIndexRef::decode_checked(&raw[part_start..part_end])?;
      let mut leaf_cur = leaf_idx.cursor();
      while leaf_cur.valid() {
        let (_, leaf_handle) = leaf_cur.entry()?;
        block_li.push(leaf_handle);
        if !leaf_cur.advance() {
          break;
        }
      }
    } else {
      block_li.push(handle);
    }
    if !cur.advance() {
      break;
    }
  }
  let mut key_li = Vec::new();
  for handle in block_li {
    let blk_start = usize::try_from(handle.off)?;
    let blk_end = blk_start
      .checked_add(handle.len as usize)
      .ok_or("data block range overflow")?;
    if blk_end > body_limit {
      return Err("compaction output data block out of bounds".into());
    }
    let block = DataBlock::decode(&raw[blk_start..blk_end])?;
    for entry in block.entry_li()? {
      key_li.push(entry.key);
    }
  }
  Ok(key_li)
}
async fn assert_fail_closed_round(
  obj: &MemObjStore,
  mgr: &HeldMgr,
  shard_id: ShardId,
  epoch: Epoch,
  now_ms: u64,
  version_li: &[(Vec<u8>, Vec<u8>)],
) -> Result<(), Box<dyn Error>> {
  let report = drive_held_shard_compaction_once(obj, mgr, shard_id, test_policy(), now_ms)
    .await?
    .ok_or("expected a coordinator round for the held shard")?;
  assert!(report.scheduled_job);
  let rec = held_compaction_store(obj, shard_id, epoch)
    .load_record()
    .await?;
  assert_eq!(rec.job_ext_li.len(), 1);
  assert_eq!(rec.job_ext_li[0].mvcc_gc, None);
  let (_, entry_cnt) = run_held_worker(obj, shard_id, epoch, now_ms + 10, "ul1-16-closed").await?;
  assert_eq!(entry_cnt, version_li.len());
  let commit = drive_held_shard_compaction_once(obj, mgr, shard_id, test_policy(), now_ms + 20)
    .await?
    .ok_or("expected a commit round for the held shard")?;
  assert_eq!(commit.committed_jobs, 1);
  let engine = mgr.engine_live(shard_id)?;
  assert_eq!(engine.manifest_snapshot().sst_li.len(), 1);
  for (key, value) in version_li {
    assert_eq!(
      engine.get(key.as_slice()).await?,
      Some(value.clone()),
      "MVCC version dropped without an authorized safe point"
    );
  }
  Ok(())
}

#[path = "usage_reconcile_held_gc.rs"]
mod usage_reconcile_held_gc;

#[cfg(feature = "role-sql")]
#[path = "usage_reconcile_loop.rs"]
mod usage_reconcile_loop;
