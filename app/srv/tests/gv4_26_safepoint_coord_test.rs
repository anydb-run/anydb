#![cfg(all(feature = "role-kv", feature = "role-compact"))]

use core::cell::Cell;
use std::{error::Error as StdError, rc::Rc};

use anydb_kv_compact_sched::{SchedPolicy, TierPolicy};
use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{CompactionWorker, WorkerCfg, WorkerOutcome};
use anydb_kv_lsm::LsmEngine;
use anydb_kv_shard::{
  CoverageMember, CoverageRoster, HotCfg, LeaseAuthority, MemberSafeReport, RemoteLeaseClient,
  ShardAuthView, ShardMgr,
};
use anydb_kv_txn::{
  decode_mvcc_key, decode_mvcc_val, encode_mvcc_key, encode_mvcc_put_owned, encode_user_end,
  encode_user_prefix,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockLoader, CacheHint, CachePayload, CacheResult, CacheStat,
};
use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi};
use anydb_spi_kv::{
  GC_LEASE_TAG_BARRIER, GC_LEASE_TAG_LEASE, GC_LEASE_TAG_NODE_GENERATION, GC_LEASE_TAG_WATERMARK,
  KvStore, SYS_GC_LEASE_PREFIX, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TSO_LOGICAL_BIT};
use anydb_srv::server::node_kv::{
  ShardCompactPolicy, authorized_gc_safe_point, drive_held_shard_compaction_once,
  drive_safepoint_round, scope_for_shard,
};
use hio::{PlatDriver, Runtime};
use hio_buf::AlignedBuf;
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;
type HeldMgr = ShardMgr<MemObjStore, PlatDriver, PassThroughCache>;
type GrantRes = DriverResult<LeaseGrant>;

const SHARD: ShardId = ShardId(91);
const LEASE_TTL_MS: u64 = 60_000;
const MGR_CLOCK_MS: u64 = 1_000;
const WALL_NOW_MS: u64 = 2_000_000;
const USER_KEY: &[u8] = b"hot";
const CLOCK_START_MS: u64 = 10_000;
const OVERWRITE_CNT: u64 = 1_000;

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

type TestEngine = LsmEngine<MemObjStore, PlatDriver, PassThroughCache>;

async fn read_as_of(
  engine: &TestEngine,
  user_key: &[u8],
  read_ts: HlcTs,
) -> TestResult<Option<Vec<u8>>> {
  let start = encode_user_prefix(user_key);
  let end = encode_user_end(user_key);
  let rows = engine.scan(&start, &end, false, usize::MAX).await?;
  let mut best = None;
  for (raw_key, raw_val) in rows {
    let Some((decoded_key, ver_ts)) = decode_mvcc_key(&raw_key) else {
      continue;
    };
    if decoded_key.as_slice() == user_key && ver_ts <= read_ts {
      let val = decode_mvcc_val(&raw_val).ok_or("corrupt mvcc value")?;
      best = val.map(<[u8]>::to_vec);
    }
  }
  Ok(best)
}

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
    let grant = self.lease_grant(shard, owner, epoch, ttl_ms);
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
    let grant = self.lease_grant(shard, owner, epoch, ttl_ms);
    self.serviceable.set(Some(grant));
    Ok(grant)
  }

  async fn revoke(
    &mut self,
    _shard: ShardId,
    _owner: NodeId,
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

async fn held_mgr(shard_id: ShardId) -> TestResult<(MemObjStore, Rc<HeldMgr>, Epoch)> {
  let obj = MemObjStore::new();
  let clock = Rc::new(Cell::new(MGR_CLOCK_MS));
  let mgr = Rc::new(
    ShardMgr::new_with_cache(
      NodeId(1),
      LEASE_TTL_MS,
      obj.clone(),
      PassThroughCache,
      HotCfg::default(),
    )?
    .with_clock_ms(Rc::clone(&clock)),
  );
  let auth = HeldLeaseAuthority::new(clock);
  let mut client = RemoteLeaseClient::new(Rc::clone(&mgr), auth);
  let grant = client.acquire(shard_id).await?;
  Ok((obj, mgr, grant.epoch))
}

fn local_member() -> CoverageMember {
  CoverageMember {
    node_id: NodeId(1),
    core_id: 0,
    keyspace_id: 0,
  }
}

async fn install_roster(
  mgr: &HeldMgr,
  shard_id: ShardId,
  epoch: Epoch,
  member_li: Vec<CoverageMember>,
) -> TestResult {
  mgr
    .set_coverage_roster(
      shard_id,
      epoch,
      CoverageRoster {
        coverage_ver: 1,
        member_li,
      },
    )
    .await?;
  Ok(())
}

fn lease_row_key(tag: u8, keyspace_id: u32, tail: &[u8]) -> Vec<u8> {
  let mut key = SYS_GC_LEASE_PREFIX.to_vec();
  key.push(tag);
  key.extend_from_slice(&keyspace_id.to_be_bytes());
  key.extend_from_slice(tail);
  key
}

fn pair_bytes(first: u64, second: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(16);
  out.extend_from_slice(&first.to_be_bytes());
  out.extend_from_slice(&second.to_be_bytes());
  out
}

async fn write_row(kv: &ScopedMemKvStore, key: Vec<u8>, val: Vec<u8>) -> TestResult {
  let fence = kv.shard_fence(&key)?;
  kv.write_batch(
    &[fence],
    &[WriteItem {
      key,
      op: WriteOp::Put(val),
      cond: WriteCond::None,
    }],
    None,
  )
  .await?;
  Ok(())
}

async fn seed_watermark(kv: &ScopedMemKvStore, keyspace_id: u32, gc_safe_point: u64) -> TestResult {
  write_row(
    kv,
    lease_row_key(GC_LEASE_TAG_LEASE, keyspace_id, &[]),
    vec![0_u8; 32],
  )
  .await?;
  write_row(
    kv,
    lease_row_key(GC_LEASE_TAG_WATERMARK, keyspace_id, &[]),
    pair_bytes(gc_safe_point, gc_safe_point),
  )
  .await
}

async fn seed_barrier(
  kv: &ScopedMemKvStore,
  keyspace_id: u32,
  barrier_id: &str,
  safe_point: u64,
  expire_ts_ms: u64,
) -> TestResult {
  write_row(
    kv,
    lease_row_key(GC_LEASE_TAG_BARRIER, keyspace_id, barrier_id.as_bytes()),
    pair_bytes(safe_point, expire_ts_ms),
  )
  .await
}

async fn seed_node_generation(kv: &ScopedMemKvStore, node_id: u64, generation: u64) -> TestResult {
  let mut key = SYS_GC_LEASE_PREFIX.to_vec();
  key.push(GC_LEASE_TAG_NODE_GENERATION);
  key.extend_from_slice(&node_id.to_be_bytes());
  write_row(kv, key, generation.to_be_bytes().to_vec()).await
}

fn compact_policy() -> ShardCompactPolicy {
  ShardCompactPolicy {
    poll_ms: 50,
    lease_timeout_ms: 500,
    sched: SchedPolicy {
      l0_trigger_cnt: 1,
      level_base_byte: 1_000_000,
      max_level: 1,
      ..SchedPolicy::default()
    },
    tier: TierPolicy::default(),
  }
}

async fn compact_once(
  obj: &MemObjStore,
  mgr: &HeldMgr,
  shard_id: ShardId,
  epoch: Epoch,
  now_ms: u64,
) -> TestResult<usize> {
  let report = drive_held_shard_compaction_once(obj, mgr, shard_id, compact_policy(), now_ms)
    .await?
    .ok_or("expected a held shard compaction round")?;
  assert!(report.scheduled_job, "expected a scheduled compaction job");
  let store = CompactionsStore::new(obj.clone(), scope_for_shard(shard_id))
    .with_shard(shard_id)
    .with_epoch(epoch);
  let mut worker = CompactionWorker::new(
    store,
    WorkerCfg {
      worker_id: Box::from("gv4-26-worker"),
      bottommost_level: 1,
      next_output_sst_id: now_ms,
    },
  );
  let WorkerOutcome::Compacted { entry_cnt, .. } = worker.run_once(now_ms + 10).await? else {
    return Err("expected a compacted output SST".into());
  };
  let commit = drive_held_shard_compaction_once(obj, mgr, shard_id, compact_policy(), now_ms + 20)
    .await?
    .ok_or("expected a held shard compaction commit round")?;
  assert_eq!(commit.committed_jobs, 1);
  Ok(entry_cnt)
}

#[test]
fn gv4_26_overwrite_1000_versions_compacts_to_latest_only() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    cluster.store().set_clock(HlcTs::new(WALL_NOW_MS, 0));
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let kv = cluster.scoped(codec.clone());
    let (obj, mgr, epoch) = held_mgr(SHARD).await?;
    install_roster(&mgr, SHARD, epoch, vec![local_member()]).await?;

    let engine = mgr.engine_live(SHARD)?;
    let mut latest_val = Vec::new();
    for idx in 0..OVERWRITE_CNT {
      let ms = CLOCK_START_MS + idx;
      latest_val = format!("v{idx}").into_bytes();
      let key = encode_mvcc_key(USER_KEY, HlcTs::new(ms, 0));
      let value = encode_mvcc_put_owned(latest_val.clone(), 0);
      engine.put(key, value).await?;
    }
    let first_ts = HlcTs::new(CLOCK_START_MS, 0);
    let latest_ts = HlcTs::new(CLOCK_START_MS + OVERWRITE_CNT - 1, 0);
    let prev_ts = HlcTs::new(CLOCK_START_MS + OVERWRITE_CNT - 2, 0);
    if engine.flush().await?.is_none() {
      return Err("expected one flushed overwrite SST".into());
    }
    let floor_ms = CLOCK_START_MS + OVERWRITE_CNT + 60_000;
    let floor_ts = floor_ms << TSO_LOGICAL_BIT;
    seed_watermark(&kv, ks, floor_ts).await?;

    let report = drive_safepoint_round(&mgr, &kv, WALL_NOW_MS).await?;
    assert_eq!(report.lease_floor_ts, floor_ts);
    assert_eq!(report.advanced_shard_cnt, 1);
    assert_eq!(mgr.read_floor(SHARD, epoch)?, HlcTs::new(floor_ms, 0));

    assert_eq!(compact_once(&obj, &mgr, SHARD, epoch, 1_000).await?, 1);
    let snap = engine.manifest_snapshot();
    assert_eq!(snap.sst_li.len(), 1);
    let latest_key = encode_mvcc_key(USER_KEY, latest_ts);
    let latest_expected = encode_mvcc_put_owned(latest_val, 0);
    assert_eq!(engine.get(&latest_key).await?, Some(latest_expected));
    let first_key = encode_mvcc_key(USER_KEY, first_ts);
    let prev_key = encode_mvcc_key(USER_KEY, prev_ts);
    assert_eq!(engine.get(&first_key).await?, None);
    assert_eq!(engine.get(&prev_key).await?, None);
    Ok(())
  }))
}

#[test]
fn gv4_26_barrier_clamps_floor_and_preserves_as_of_history() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    cluster.store().set_clock(HlcTs::new(WALL_NOW_MS, 0));
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let kv = cluster.scoped(codec.clone());
    let (obj, mgr, epoch) = held_mgr(SHARD).await?;
    install_roster(&mgr, SHARD, epoch, vec![local_member()]).await?;

    let engine = mgr.engine_live(SHARD)?;
    for (ms, val) in [
      (1_000_u64, &b"v1000"[..]),
      (2_000, &b"v2000"[..]),
      (3_000, &b"v3000"[..]),
    ] {
      let key = encode_mvcc_key(b"hist", HlcTs::new(ms, 0));
      let value = encode_mvcc_put_owned(val.to_vec(), 0);
      engine.put(key, value).await?;
    }
    if engine.flush().await?.is_none() {
      return Err("expected one flushed history SST".into());
    }

    let barrier_ms = 2_000_u64;
    let barrier_ts = barrier_ms << TSO_LOGICAL_BIT;
    seed_watermark(&kv, ks, 5_000 << TSO_LOGICAL_BIT).await?;
    seed_watermark(&kv, ks + 1, 6_000 << TSO_LOGICAL_BIT).await?;
    seed_barrier(
      &kv,
      ks,
      "flashback",
      barrier_ts,
      WALL_NOW_MS.saturating_add(60_000),
    )
    .await?;
    seed_node_generation(&kv, 1, 9).await?;

    for round in 0..3 {
      let report = drive_safepoint_round(&mgr, &kv, WALL_NOW_MS + round).await?;
      assert_eq!(report.lease_floor_ts, barrier_ts);
      assert_eq!(report.advanced_shard_cnt, 1);
      assert!(report.lease_floor_ts <= barrier_ts);
      let authorized = authorized_gc_safe_point(&mgr, SHARD, epoch)
        .ok_or("expected an authorized GC safe point")?;
      assert!(authorized <= barrier_ts);
    }
    assert_eq!(mgr.read_floor(SHARD, epoch)?, HlcTs::new(barrier_ms, 0));

    assert_eq!(compact_once(&obj, &mgr, SHARD, epoch, 1_000).await?, 2);
    let authorized_after = authorized_gc_safe_point(&mgr, SHARD, epoch)
      .ok_or("expected an authorized GC safe point after compaction")?;
    assert!(authorized_after <= barrier_ts);
    let old_key = encode_mvcc_key(b"hist", HlcTs::new(1_000, 0));
    let kept_key = encode_mvcc_key(b"hist", HlcTs::new(2_000, 0));
    let newer_key = encode_mvcc_key(b"hist", HlcTs::new(3_000, 0));
    assert_eq!(engine.get(&old_key).await?, None);
    assert_eq!(
      engine.get(&kept_key).await?,
      Some(encode_mvcc_put_owned(b"v2000".to_vec(), 0))
    );
    assert_eq!(
      engine.get(&newer_key).await?,
      Some(encode_mvcc_put_owned(b"v3000".to_vec(), 0))
    );
    assert_eq!(
      read_as_of(&engine, b"hist", HlcTs::new(barrier_ms, 0)).await?,
      Some(b"v2000".to_vec())
    );
    Ok(())
  }))
}

#[test]
fn gv4_26_multi_member_roster_requires_remote_report_and_clamps_oldest_active() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    cluster.store().set_clock(HlcTs::new(WALL_NOW_MS, 0));
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let kv = cluster.scoped(codec.clone());
    let shard_id = ShardId(92);
    let (_obj, mgr, epoch) = held_mgr(shard_id).await?;
    let local = local_member();
    let remote = CoverageMember {
      node_id: NodeId(2),
      core_id: 0,
      keyspace_id: 0,
    };
    install_roster(&mgr, shard_id, epoch, vec![local, remote]).await?;
    let ceiling_ms = 5_000_u64;
    seed_watermark(&kv, ks, ceiling_ms << TSO_LOGICAL_BIT).await?;

    let missing = drive_safepoint_round(&mgr, &kv, WALL_NOW_MS).await?;
    assert_eq!(missing.lease_floor_ts, ceiling_ms << TSO_LOGICAL_BIT);
    assert_eq!(missing.advanced_shard_cnt, 0);
    assert_eq!(mgr.read_floor(shard_id, epoch)?, HlcTs::ZERO);
    assert_eq!(authorized_gc_safe_point(&mgr, shard_id, epoch), None);

    let oldest_ms = 1_500_u64;
    mgr
      .submit_member_safe_report(
        shard_id,
        epoch,
        MemberSafeReport {
          member: remote,
          owner_epoch: epoch,
          coverage_ver: 1,
          oldest_active_ts: Some(HlcTs::new(oldest_ms, 0)),
          safe_upper_ts: HlcTs::new(9_000, 0),
          observed_at_ms: 0,
          ttl_ms: 30_000,
        },
      )
      .await?;
    let report = drive_safepoint_round(&mgr, &kv, WALL_NOW_MS).await?;
    assert_eq!(report.lease_floor_ts, ceiling_ms << TSO_LOGICAL_BIT);
    assert_eq!(report.advanced_shard_cnt, 1);
    assert_eq!(mgr.read_floor(shard_id, epoch)?, HlcTs::new(oldest_ms, 0));
    let authorized = authorized_gc_safe_point(&mgr, shard_id, epoch)
      .ok_or("expected an authorized GC safe point")?;
    assert_eq!(authorized, oldest_ms << TSO_LOGICAL_BIT);
    Ok(())
  }))
}
