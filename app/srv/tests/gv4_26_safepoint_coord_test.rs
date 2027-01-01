#![cfg(all(feature = "role-kv", feature = "role-compact"))]

use core::cell::Cell;
use std::{
  env,
  error::Error as StdError,
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_compact_sched::{SchedPolicy, TierPolicy};
use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{CompactionWorker, WorkerCfg, WorkerOutcome};
use anydb_kv_lsm::LsmEngine;
use anydb_kv_rpc::{KvCoverageMember, KvRpcClient, KvRpcServer, ShardKvStore};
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
use anydb_net::Shutdown;
use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockLoader, CacheHint, CachePayload, CacheResult, CacheStat,
};
use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi, NodeRoleMask};
use anydb_spi_kv::{
  GC_LEASE_TAG_BARRIER, GC_LEASE_TAG_LEASE, GC_LEASE_TAG_NODE_GENERATION, GC_LEASE_TAG_WATERMARK,
  KvStore, SYS_GC_LEASE_PREFIX, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId, TSO_LOGICAL_BIT};
use anydb_srv::{
  config::{FileCfg, build_cfg, configure_cmd},
  server::{
    kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore},
    node_kv::{
      ShardCompactPolicy, authorized_gc_safe_point, drive_held_shard_compaction_once,
      drive_safepoint_round,
      safepoint::{drive_query_safepoint_round, spawn_query_safepoint_loop},
      scope_for_shard,
    },
  },
};
use clap_args::clap::Command;
use hio::{
  JoinHandle, PlatDriver, Runtime, current_net_core, spawn_local, time::sleep, try_current_driver,
};
use hio_buf::AlignedBuf;
use hio_cache::RegionCfg;
use hio_exec::{try_now_ms, try_wall_clock_ms};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt};

#[path = "gv4_26_safepoint_coord_test/pure_kv.rs"]
mod pure_kv;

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

fn member_for(node_id: u64) -> CoverageMember {
  CoverageMember {
    node_id: NodeId(node_id),
    core_id: 0,
    keyspace_id: 0,
  }
}

fn mock_kv(name: &str) -> TestResult<(MockKvCluster, u32, ScopedMemKvStore)> {
  let cluster = MockKvCluster::new();
  cluster.store().set_clock(HlcTs::new(WALL_NOW_MS, 0));
  let codec = cluster.register_keyspace(name)?;
  let ks = codec.id().get();
  let kv = cluster.scoped(codec);
  Ok((cluster, ks, kv))
}

async fn install_roster<C: BlockCache + Clone + 'static>(
  mgr: &ShardMgr<MemObjStore, PlatDriver, C>,
  shard_id: ShardId,
  epoch: Epoch,
  coverage_ver: u64,
  member_li: Vec<CoverageMember>,
) -> TestResult {
  mgr
    .set_coverage_roster(
      shard_id,
      epoch,
      CoverageRoster {
        coverage_ver,
        member_li,
      },
    )
    .await?;
  Ok(())
}

fn lease_row_key(tag: u8, ks: u32, tail: &[u8]) -> Vec<u8> {
  [&SYS_GC_LEASE_PREFIX[..], &[tag], &ks.to_be_bytes(), tail].concat()
}

fn pair_bytes(first: u64, second: u64) -> Vec<u8> {
  [&first.to_be_bytes()[..], &second.to_be_bytes()[..]].concat()
}

async fn write_op<B: KvStore>(kv: &B, key: Vec<u8>, op: WriteOp) -> TestResult {
  let fence = kv.shard_fence(&key)?;
  let item = WriteItem {
    key,
    op,
    cond: WriteCond::None,
  };
  kv.write_batch(&[fence], &[item], None).await?;
  Ok(())
}

async fn seed_watermark<B: KvStore>(kv: &B, ks: u32, gc_safe_point: u64) -> TestResult {
  write_op(
    kv,
    lease_row_key(GC_LEASE_TAG_LEASE, ks, &[]),
    WriteOp::Put(vec![0_u8; 32]),
  )
  .await?;
  let val = pair_bytes(gc_safe_point, gc_safe_point);
  write_op(
    kv,
    lease_row_key(GC_LEASE_TAG_WATERMARK, ks, &[]),
    WriteOp::Put(val),
  )
  .await
}

async fn seed_barrier<B: KvStore>(
  kv: &B,
  ks: u32,
  barrier_id: &str,
  safe_point: u64,
  expire_ts_ms: u64,
) -> TestResult {
  let key = lease_row_key(GC_LEASE_TAG_BARRIER, ks, barrier_id.as_bytes());
  write_op(kv, key, WriteOp::Put(pair_bytes(safe_point, expire_ts_ms))).await
}

async fn seed_node_generation<B: KvStore>(kv: &B, node_id: u64, generation: u64) -> TestResult {
  let key = [
    &SYS_GC_LEASE_PREFIX[..],
    &[GC_LEASE_TAG_NODE_GENERATION],
    &node_id.to_be_bytes(),
  ]
  .concat();
  write_op(kv, key, WriteOp::Put(generation.to_be_bytes().to_vec())).await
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

async fn compact_once<C: BlockCache + Clone + 'static>(
  obj: &MemObjStore,
  mgr: &ShardMgr<MemObjStore, PlatDriver, C>,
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
    let (_cluster, ks, kv) = mock_kv("anydb")?;
    let (obj, mgr, epoch) = held_mgr(SHARD).await?;
    install_roster(&mgr, SHARD, epoch, 1, vec![member_for(1)]).await?;

    let engine = mgr.engine_live(SHARD)?;
    let mut latest_val = Vec::new();
    for idx in 0..OVERWRITE_CNT {
      let ms = CLOCK_START_MS + idx;
      latest_val = format!("v{idx}").into_bytes();
      let key = encode_mvcc_key(USER_KEY, HlcTs::new(ms, 0));
      engine
        .put(key, encode_mvcc_put_owned(latest_val.clone(), 0))
        .await?;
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
    assert_eq!(engine.manifest_snapshot().sst_li.len(), 1);
    assert_eq!(
      engine.get(&encode_mvcc_key(USER_KEY, latest_ts)).await?,
      Some(encode_mvcc_put_owned(latest_val, 0))
    );
    assert_eq!(
      engine.get(&encode_mvcc_key(USER_KEY, first_ts)).await?,
      None
    );
    assert_eq!(engine.get(&encode_mvcc_key(USER_KEY, prev_ts)).await?, None);
    Ok(())
  }))
}

#[test]
fn gv4_26_barrier_clamps_floor_and_preserves_as_of_history() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let (_cluster, ks, kv) = mock_kv("anydb")?;
    let (obj, mgr, epoch) = held_mgr(SHARD).await?;
    install_roster(&mgr, SHARD, epoch, 1, vec![member_for(1)]).await?;

    let engine = mgr.engine_live(SHARD)?;
    for (ms, val) in [
      (1_000_u64, &b"v1000"[..]),
      (2_000, &b"v2000"[..]),
      (3_000, &b"v3000"[..]),
    ] {
      engine
        .put(
          encode_mvcc_key(b"hist", HlcTs::new(ms, 0)),
          encode_mvcc_put_owned(val.to_vec(), 0),
        )
        .await?;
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
      let authorized = authorized_gc_safe_point(&mgr, SHARD, epoch)
        .ok_or("expected an authorized GC safe point")?;
      assert!(authorized <= barrier_ts);
    }
    assert_eq!(mgr.read_floor(SHARD, epoch)?, HlcTs::new(barrier_ms, 0));

    assert_eq!(compact_once(&obj, &mgr, SHARD, epoch, 1_000).await?, 2);
    let authorized_after = authorized_gc_safe_point(&mgr, SHARD, epoch)
      .ok_or("expected an authorized GC safe point after compaction")?;
    assert!(authorized_after <= barrier_ts);
    assert_eq!(
      engine
        .get(&encode_mvcc_key(b"hist", HlcTs::new(1_000, 0)))
        .await?,
      None
    );
    assert_eq!(
      engine
        .get(&encode_mvcc_key(b"hist", HlcTs::new(2_000, 0)))
        .await?,
      Some(encode_mvcc_put_owned(b"v2000".to_vec(), 0))
    );
    assert_eq!(
      engine
        .get(&encode_mvcc_key(b"hist", HlcTs::new(3_000, 0)))
        .await?,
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
    let (_cluster, ks, kv) = mock_kv("anydb")?;
    let shard_id = ShardId(92);
    let (_obj, mgr, epoch) = held_mgr(shard_id).await?;
    let (local, remote) = (member_for(1), member_for(2));
    install_roster(&mgr, shard_id, epoch, 1, vec![local, remote]).await?;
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

fn bind_plain_ep(core_id: u8, addr: SocketAddr) -> TestResult<PlainEndpoint<PlatDriver>> {
  Ok(PlainEndpoint::bind(
    current_net_core(),
    addr,
    PlainCfg::new(DcidRoute::new(0, core_id))
      .with_mode(PlainMode::Crc32c)
      .with_max_streams_bidi(10_000),
  )?)
}

struct QueryGatewayRig {
  dir: PathBuf,
  obj: MemObjStore,
  mgr: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  epoch: Epoch,
  query_remote: RemoteKvStore,
  query_backend: NodeKvBackend,
  srv_task: Option<JoinHandle<()>>,
}

impl Drop for QueryGatewayRig {
  fn drop(&mut self) {
    if let Some(task) = self.srv_task.take() {
      task.abort();
    }
    let _ = fs::remove_dir_all(&self.dir);
  }
}

impl QueryGatewayRig {
  async fn start(tag: &str) -> TestResult<Self> {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let dir = env::temp_dir().join(format!("anydb-gv4-26-{tag}-{}-{nanos}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir)?;
    let driver = try_current_driver().ok_or("missing active hio driver")?;
    let mut rcfg = RegionCfg::new(dir.join("cache"), 2, 4 * 1024 * 1024);
    rcfg.direct = false;
    rcfg.fixed_buf_slots = 16;
    let cache = HybridCache::new(512 * 1024, open_region_cache(driver, rcfg).await?);
    let obj = MemObjStore::new();
    let hot = HotCfg::default();
    let mgr = Rc::new(ShardMgr::new(
      NodeId(1),
      LEASE_TTL_MS,
      obj.clone(),
      cache,
      hot,
    )?);
    let clock = Rc::new(Cell::new(try_now_ms()?));
    let mut lease_cli = RemoteLeaseClient::new(Rc::clone(&mgr), HeldLeaseAuthority::new(clock));
    let epoch = lease_cli.acquire(ShardId(0)).await?.epoch;
    let m1 = member_for(1);
    install_roster(&mgr, ShardId(0), epoch, 1, vec![m1]).await?;
    install_roster(&mgr, ShardId(0), epoch, 2, vec![m1, member_for(2)]).await?;

    let loopback = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let ep = bind_plain_ep(2, loopback)?;
    let srv_addr = ep.local_addr()?;
    let srv = KvRpcServer::new(ep, ShardKvStore::try_new(Rc::clone(&mgr))?);
    let srv_task = spawn_local(async move {
      let _ = srv.serve().await;
    });

    let mut topo = TopoView::default();
    let data_ep = single_endpoint_set(srv_addr, NetClass::Private, PlaneMask::ALL)?;
    let query_ep = single_endpoint_set(loopback, NetClass::Private, PlaneMask::ALL)?;
    let (d_role, q_role) = (NodeRoleMask::DATA, NodeRoleMask::QUERY);
    for (id, ep_set, role) in [(1, data_ep, d_role), (2, query_ep, q_role)] {
      let _ = topo.join_member(NodeId(id), 1, ep_set, role, DeadlineMs(1))?;
      let _ = topo.activate_member(NodeId(id), 1, role, DeadlineMs(2))?;
    }
    let reason = OverrideReason::Failover;
    let ov = OwnerOverride {
      owner: NodeId(1),
      epoch,
      expire_ms: None,
      reason,
    };
    let _ = topo.set_shard_override_at_ver(ShardId(0), ov, topo.ver())?;

    let router = ClusterRouter::new(NodeId(2), 1, topo)?;
    let lkv = NodeLocalKv::default();
    let rpc_cli = Rc::new(KvRpcClient::new(router, lkv, Duration::from_secs(3), 2));
    let cli_ep = bind_plain_ep(1, loopback)?;
    rpc_cli.add_peer(NodeId(1), RpcClient::new(cli_ep.connect(srv_addr).await?));
    let cov = KvCoverageMember {
      node_id: 2,
      core_id: 0,
      keyspace_id: 0,
    };
    let query_remote = RemoteKvStore::new(rpc_cli)?.with_coverage_member(cov);
    let query_backend = NodeKvBackend::remote(query_remote.clone());
    Ok(Self {
      dir,
      obj,
      mgr,
      epoch,
      query_remote,
      query_backend,
      srv_task: Some(srv_task),
    })
  }

  async fn step_query_and_advance(
    &self,
    wall_now_ms: u64,
    pin_ms: Option<u64>,
    (want_floor_ms, want_bound_ms): (u64, u64),
    cache: &mut HashMap<(ShardId, Epoch), u64>,
  ) -> TestResult {
    let pin = pin_ms.map(|ms| HlcTs::new(ms, 0));
    let (b, r) = (&self.query_backend, &self.query_remote);
    let q = drive_query_safepoint_round(b, r, wall_now_ms, pin, cache).await?;
    assert_eq!(q.lease_floor_ts, want_floor_ms << TSO_LOGICAL_BIT);
    assert_eq!(q.reported_bound, HlcTs::new(want_bound_ms, 0));
    assert_eq!(q.accepted_shard_cnt, 1);
    let r = drive_safepoint_round(&self.mgr, &self.query_backend, wall_now_ms).await?;
    assert_eq!(r.advanced_shard_cnt, 1);
    let want_ts = want_bound_ms << TSO_LOGICAL_BIT;
    assert_eq!(
      authorized_gc_safe_point(&self.mgr, ShardId(0), self.epoch),
      Some(want_ts)
    );
    Ok(())
  }
}

#[test]
fn gv4_26_query_gateway_roster_advances_and_clamps_safepoint() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let rig = QueryGatewayRig::start("query-round").await?;
    let engine = rig.mgr.engine_live(ShardId(0))?;
    for (ms, val) in [
      (1_000_u64, &b"v1000"[..]),
      (2_000, &b"v2000"[..]),
      (4_000, &b"v4000"[..]),
    ] {
      let key = encode_mvcc_key(USER_KEY, HlcTs::new(ms, 0));
      engine
        .put(key, encode_mvcc_put_owned(val.to_vec(), 0))
        .await?;
    }
    if engine.flush().await?.is_none() {
      return Err("expected flushed MVCC SST".into());
    }

    let wall_now_ms = try_wall_clock_ms()?;
    let mut cache = HashMap::new();
    let (b, r) = (&rig.query_backend, &rig.query_remote);
    let empty = drive_query_safepoint_round(b, r, wall_now_ms, None, &mut cache).await?;
    assert_eq!((empty.lease_floor_ts, empty.accepted_shard_cnt), (0, 0));
    let gc = || authorized_gc_safe_point(&rig.mgr, ShardId(0), rig.epoch);
    assert_eq!(gc(), None);

    let (ks, watermark_ms, barrier_ms, pin_ms) = (1_u32, 5_000_u64, 2_500_u64, 1_500_u64);
    seed_watermark(b, ks, watermark_ms << TSO_LOGICAL_BIT).await?;
    let expire = wall_now_ms.saturating_add(60_000);
    seed_barrier(b, ks, "flashback", barrier_ms << TSO_LOGICAL_BIT, expire).await?;

    let c = &mut cache;
    rig
      .step_query_and_advance(wall_now_ms, Some(pin_ms), (barrier_ms, pin_ms), c)
      .await?;
    assert_eq!(c.get(&(ShardId(0), rig.epoch)), Some(&2));
    rig
      .step_query_and_advance(wall_now_ms, None, (barrier_ms, barrier_ms), c)
      .await?;

    let bkey = lease_row_key(GC_LEASE_TAG_BARRIER, ks, b"flashback");
    write_op(b, bkey, WriteOp::Delete).await?;
    rig
      .step_query_and_advance(wall_now_ms, None, (watermark_ms, watermark_ms), c)
      .await?;
    let compacted = compact_once(&rig.obj, &rig.mgr, ShardId(0), rig.epoch, 1_000).await?;
    assert_eq!(compacted, 1);
    let v4 = Some(encode_mvcc_put_owned(b"v4000".to_vec(), 0));
    for (ms, want) in [(1_000_u64, None), (2_000, None), (4_000, v4)] {
      let k = encode_mvcc_key(USER_KEY, HlcTs::new(ms, 0));
      assert_eq!(engine.get(&k).await?, want);
    }
    Ok(())
  }))
}

#[test]
fn gv4_26_query_safepoint_loop_reports_and_stops_cleanly() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let rig = QueryGatewayRig::start("query-loop").await?;
    let watermark_ms = 5_000_u64;
    seed_watermark(&rig.query_backend, 1, watermark_ms << TSO_LOGICAL_BIT).await?;
    let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
    let cfg = build_cfg(&matches, FileCfg::default())?;
    let stop = Shutdown::new();
    let (b, r) = (rig.query_backend.clone(), rig.query_remote.clone());
    let loop_h = spawn_query_safepoint_loop(&cfg, b, r, &stop)?;

    let wall_now_ms = try_wall_clock_ms()?;
    let want_ts = watermark_ms << TSO_LOGICAL_BIT;
    let mut reached = false;
    for _ in 0..50 {
      let _ = drive_safepoint_round(&rig.mgr, &rig.query_backend, wall_now_ms).await?;
      if authorized_gc_safe_point(&rig.mgr, ShardId(0), rig.epoch) == Some(want_ts) {
        reached = true;
        break;
      }
      sleep(Duration::from_millis(20)).await;
    }
    stop.trigger();
    loop_h.await??;
    assert!(reached, "query safepoint loop must advance shard GC floor");
    Ok(())
  }))
}
