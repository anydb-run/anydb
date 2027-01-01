//! Regression tests for `READ_RESERVE_MS = 400` and background read-ceiling prefetch.
#![recursion_limit = "256"]

#[path = "support/cluster.rs"]
mod cluster;
#[path = "support/dir.rs"]
mod dir;
#[path = "support/net.rs"]
mod net;
#[path = "support/roster.rs"]
mod roster;
#[path = "support/shard.rs"]
mod shard;

use core::{
  cell::Cell,
  error::Error,
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
  time::Duration,
};
use std::{
  fs,
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KV_WIRE_VERSION, KvCoverageMember, KvReaderRegReq, KvRpcClient, KvRpcErr,
  KvRpcServer, KvTxnGetLeasedReq, ShardKvStore,
};
use anydb_kv_shard::{
  CoverageMember, HotCfg, MemberSafeReport, READ_RESERVE_MS, READ_RESERVE_PREFETCH_LEAD_MS,
  ReadGuardState, ShardErr, ShardLeaseClient, ShardMgr,
};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseGrant, LeaseSpi, NodeRoleMask};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, PutMatch, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use hio::{JoinHandle, PlatDriver, buf::io_align, current_net_core, spawn_local, yield_now};
use hio_cache::RegionCfg;
use hio_exec::sleep;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{CallBudget, RpcClient};
use hlc_clock::{DEFAULT_MAX_DRIFT_MS, HlcClock, HlcTs};
use net::loopback;
use roster::install_test_roster;
use shard::make_shard_mgr;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Store = ShardKvStore<PrefetchObjStore, PlatDriver, SharedWallClock>;
type LeaseCli =
  ShardLeaseClient<PrefetchObjStore, PlatDriver, HybridCache<PlatDriver>, AutoPumpDriver>;

const SHARD: ShardId = ShardId(0);
const SHARD_CANCEL: ShardId = ShardId(1);
const READER_TTL_MS: u64 = 5_000;

struct TempDir(PathBuf);

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[derive(Default)]
struct ObjGateState {
  ceiling_puts: Cell<usize>,
  fail_next_ceiling: Cell<bool>,
  hang_next_ceiling: Cell<bool>,
}

#[derive(Clone, Default)]
struct PrefetchObjStore {
  inner: MemObjStore,
  gate: Rc<ObjGateState>,
}

impl ObjStreamStore for PrefetchObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

impl ObjStore for PrefetchObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().ends_with("/read.guard") && !matches!(cond.match_cond, PutMatch::IfAbsent) {
      self.gate.ceiling_puts.set(self.gate.ceiling_puts.get() + 1);
      if self.gate.fail_next_ceiling.replace(false) {
        return Err(ObjErr::Backend("injected ceiling put error".into()));
      }
      if self.gate.hang_next_ceiling.replace(false) {
        poll_fn(|_| Poll::<()>::Pending).await;
      }
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn guard_ceiling_ms(data: &[u8]) -> TestResult<u64> {
  let bytes: [u8; 8] = data.get(32..40).ok_or("read.guard too short")?.try_into()?;
  Ok(u64::from_be_bytes(bytes))
}

struct Rig {
  _dir: TempDir,
  now: Rc<Cell<u64>>,
  clock: Rc<HlcClock<SharedWallClock>>,
  obj: PrefetchObjStore,
  mgr2: Rc<ShardMgr<PrefetchObjStore, PlatDriver>>,
  grant2: LeaseGrant,
  grant_cancel: LeaseGrant,
  client: Rc<KvRpcClient<PlatDriver, Store>>,
  srv_tasks: Vec<JoinHandle<()>>,
}

impl Drop for Rig {
  fn drop(&mut self) {
    for task in self.srv_tasks.drain(..) {
      task.abort();
    }
  }
}

async fn setup_rig(tag: &str) -> TestResult<Rig> {
  setup_rig_with_shards(tag, 1).await
}

async fn setup_rig_with_shards(tag: &str, shard_cnt: u32) -> TestResult<Rig> {
  let dir = TempDir(next_test_dir(tag));
  let now = Rc::new(Cell::new(10_000));
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let obj = PrefetchObjStore::default();
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let drv = |id| -> Result<AutoPumpDriver, Box<dyn Error>> {
    let inner = cluster
      .driver(NodeId(id))
      .ok_or_else(|| format!("missing consensus peer {id}"))?;
    Ok(AutoPumpDriver {
      cluster: cluster.clone(),
      inner,
    })
  };
  let mgr1 = make_shard_mgr(&dir.0, 1, obj.clone(), Rc::clone(&now)).await;
  let mgr2 = make_shard_mgr(&dir.0, 2, obj.clone(), Rc::clone(&now)).await;
  let mut lc2: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr2), drv(2)?);
  let grant2 = lc2.acquire(SHARD).await?;
  let grant_cancel = lc2.acquire(SHARD_CANCEL).await?;
  install_test_roster(&mgr2, SHARD, grant2.epoch, &[1, 2]).await;
  install_test_roster(&mgr2, SHARD_CANCEL, grant_cancel.epoch, &[1, 2]).await;

  let bind = |id| {
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, id)).with_mode(PlainMode::Crc32c),
    )
  };
  let ep2 = bind(11)?;
  let addr2 = ep2.local_addr()?;

  let mut topo = TopoView::default();
  for (id, addr) in [(NodeId(1), loopback()), (NodeId(2), addr2)] {
    topo.join_member(
      id,
      1,
      single_endpoint_set(addr, NetClass::Private, PlaneMask::ALL)?,
      NodeRoleMask::DATA,
      DeadlineMs(id.0),
    )?;
    topo.activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))?;
  }
  for shard in [grant2, grant_cancel] {
    topo.set_shard_override_at_ver(
      shard.shard,
      OwnerOverride {
        owner: NodeId(2),
        epoch: shard.epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      topo.ver(),
    )?;
  }

  let store2 = ShardKvStore::with_clock(Rc::clone(&mgr2), Rc::clone(&clock), Rc::clone(&now));
  let srv2 = KvRpcServer::new(ep2, store2);
  let srv_tasks = vec![spawn_local(async move {
    let _ = srv2.serve().await;
  })];

  let store1 = ShardKvStore::with_clock(Rc::clone(&mgr1), Rc::clone(&clock), Rc::clone(&now));
  let client = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), shard_cnt, topo)?,
    store1,
    Duration::from_secs(2),
    1,
  ));
  let cli_ep = bind(21)?;
  client.add_peer(NodeId(2), RpcClient::new(cli_ep.connect(addr2).await?));

  Ok(Rig {
    _dir: dir,
    now,
    clock,
    obj,
    mgr2,
    grant2,
    grant_cancel,
    client,
    srv_tasks,
  })
}

#[hio::test]
async fn reserve_prefetch_claims_once_and_resets_on_error_and_cancel() -> TestResult {
  assert_eq!(READ_RESERVE_MS, 400);
  assert_eq!(READ_RESERVE_PREFETCH_LEAD_MS, 200);

  let rig = setup_rig("prefetch-unit").await?;
  let epoch = rig.grant2.epoch;
  let guard_key = ObjKey::parse("shard/0/read.guard")?;

  let t0 = rig.now.get();
  let ts0 = HlcTs::new(t0, 1);
  let g0 = rig.mgr2.admit_read(SHARD, epoch, ts0, t0)?;
  rig.mgr2.reserve_read(&g0).await?;
  assert_eq!(rig.obj.gate.ceiling_puts.get(), 1);
  assert_eq!(rig.mgr2.served_through(SHARD, epoch)?, ts0);
  assert_eq!(
    guard_ceiling_ms(&rig.obj.get(&guard_key).await?.data)?,
    t0 + READ_RESERVE_MS
  );

  // LATEST, ZERO, and reads outside the lead window must not claim prefetch.
  let latest = rig
    .mgr2
    .admit_read(SHARD, epoch, HlcTs::new(u64::MAX, u32::MAX), t0)?;
  assert!(!rig.mgr2.try_claim_reserve_prefetch(&latest));
  let zero = rig.mgr2.admit_read(SHARD, epoch, HlcTs::ZERO, t0)?;
  assert!(!rig.mgr2.try_claim_reserve_prefetch(&zero));
  assert!(!rig.mgr2.try_claim_reserve_prefetch(&g0));

  // Advance into the lead window: `try_claim_reserve_prefetch` triggers once.
  let t1 = t0 + READ_RESERVE_MS - READ_RESERVE_PREFETCH_LEAD_MS;
  rig.now.set(t1);
  let ts1 = HlcTs::new(t1, 0);
  let g1 = rig.mgr2.admit_read(SHARD, epoch, ts1, t1)?;
  assert!(rig.mgr2.try_reserve_read_cached(&g1)?);
  assert!(rig.mgr2.try_claim_reserve_prefetch(&g1));
  assert!(!rig.mgr2.try_claim_reserve_prefetch(&g1));

  // `clear_reserve_prefetch_queued` allows re-claiming when spawn is skipped/failed.
  rig.mgr2.clear_reserve_prefetch_queued(&g1);
  assert!(rig.mgr2.try_claim_reserve_prefetch(&g1));

  // Rejecting an over-bound ceiling still clears `reserve_prefetch_queued`.
  let over_bound = rig
    .mgr2
    .prefetch_reserve_read(SHARD, epoch, t1 + READ_RESERVE_MS + 1)
    .await
    .err()
    .ok_or("expected over-bound prefetch rejection")?;
  assert!(matches!(over_bound, ShardErr::ReadProtection { .. }));
  assert!(rig.mgr2.try_claim_reserve_prefetch(&g1));

  // `prefetch_reserve_read` extends `reserved` cleanly without touching `served_through`.
  rig
    .mgr2
    .prefetch_reserve_read(SHARD, epoch, t1 + READ_RESERVE_MS)
    .await?;
  assert_eq!(rig.obj.gate.ceiling_puts.get(), 2);
  assert_eq!(
    guard_ceiling_ms(&rig.obj.get(&guard_key).await?.data)?,
    t1 + READ_RESERVE_MS
  );
  assert_eq!(rig.mgr2.served_through(SHARD, epoch)?, ts1);

  // Storage error during prefetch clears `reserve_prefetch_queued`.
  let t2 = t1 + READ_RESERVE_MS - READ_RESERVE_PREFETCH_LEAD_MS + 10;
  rig.now.set(t2);
  let g2 = rig.mgr2.admit_read(SHARD, epoch, HlcTs::new(t2, 0), t2)?;
  assert!(rig.mgr2.try_reserve_read_cached(&g2)?);
  assert!(rig.mgr2.try_claim_reserve_prefetch(&g2));
  rig.obj.gate.fail_next_ceiling.set(true);
  let err = rig
    .mgr2
    .prefetch_reserve_read(SHARD, epoch, t2 + READ_RESERVE_MS)
    .await
    .err()
    .ok_or("expected prefetch failure")?;
  assert!(matches!(err, ShardErr::ReadProtection { .. }));
  assert_eq!(rig.obj.gate.ceiling_puts.get(), 3);
  assert!(rig.mgr2.try_claim_reserve_prefetch(&g2));

  // Cancellation mid-flight during prefetch also clears `reserve_prefetch_queued`.
  let cancel_epoch = rig.grant_cancel.epoch;
  rig.now.set(t1);
  let gc0 = rig
    .mgr2
    .admit_read(SHARD_CANCEL, cancel_epoch, HlcTs::new(t1, 1), t1)?;
  rig.mgr2.reserve_read(&gc0).await?;
  rig.now.set(t2);
  let gc1 = rig
    .mgr2
    .admit_read(SHARD_CANCEL, cancel_epoch, HlcTs::new(t2, 0), t2)?;
  assert!(rig.mgr2.try_reserve_read_cached(&gc1)?);
  assert!(rig.mgr2.try_claim_reserve_prefetch(&gc1));
  rig.obj.gate.hang_next_ceiling.set(true);
  {
    let mut pending = pin!(rig.mgr2.prefetch_reserve_read(
      SHARD_CANCEL,
      cancel_epoch,
      t2 + READ_RESERVE_MS,
    ));
    poll_fn(|cx| {
      assert!(pending.as_mut().poll(cx).is_pending());
      Poll::Ready(())
    })
    .await;
  }
  assert!(rig.mgr2.try_claim_reserve_prefetch(&gc1));
  rig.mgr2.clear_reserve_prefetch_queued(&gc1);
  Ok(())
}

#[hio::test]
async fn prepare_snapshot_guard_prefetches_ceiling_in_background() -> TestResult {
  let rig = setup_rig("prefetch-rpc").await?;
  let snap1 = rig.clock.now()?;
  rig.now.set(rig.now.get() + 20);
  rig
    .client
    .put(b"k".to_vec(), b"v1".to_vec(), rig.now.get())
    .await?;

  let target = rig.client.route_shard(SHARD, rig.now.get())?;
  let budget = CallBudget::from_timeout(Duration::from_secs(2));
  let member = KvCoverageMember {
    node_id: 1,
    core_id: 0,
    keyspace_id: 0,
  };
  let lease1 = rig
    .client
    .reader_register_shard_with_budget(
      target,
      KvReaderRegReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: SHARD.0,
        epoch: Some(rig.grant2.epoch.0),
        reader_id: 1,
        member,
        read_ms: snap1.physical_ms,
        read_log: snap1.logical,
        ttl_ms: READER_TTL_MS,
      },
      budget,
      rig.now.get(),
    )
    .await?;
  assert_eq!(rig.obj.gate.ceiling_puts.get(), 1);

  // Advance near the end of `snap1 + READ_RESERVE_MS` so a cached leased read triggers prefetch.
  let t_lead = snap1.physical_ms + READ_RESERVE_MS - READ_RESERVE_PREFETCH_LEAD_MS + 50;
  rig.now.set(t_lead);
  let snap2 = HlcTs::new(t_lead, 0);
  let lease2 = rig
    .client
    .reader_register_shard_with_budget(
      target,
      KvReaderRegReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: SHARD.0,
        epoch: Some(rig.grant2.epoch.0),
        reader_id: 2,
        member,
        read_ms: snap2.physical_ms,
        read_log: snap2.logical,
        ttl_ms: READER_TTL_MS,
      },
      budget,
      rig.now.get(),
    )
    .await?;
  let got = rig
    .client
    .txn_get_leased_with_budget(
      target,
      KvTxnGetLeasedReq {
        wire_ver: KV_WIRE_VERSION,
        lease: lease2,
        key: b"k".to_vec(),
      },
      budget,
    )
    .await?;
  assert!(got.found);
  assert_eq!(got.val, b"v1");

  // Yield so the detached background prefetch completes its durable ceiling write.
  for _ in 0..8 {
    if rig.obj.gate.ceiling_puts.get() >= 2 {
      break;
    }
    yield_now().await;
  }
  assert_eq!(rig.obj.gate.ceiling_puts.get(), 2);
  assert_eq!(rig.mgr2.served_through(SHARD, rig.grant2.epoch)?, snap2);

  // A later read past `snap1 + READ_RESERVE_MS` now hits the prefetched ceiling with 0 extra puts.
  let snap3 = HlcTs::new(snap1.physical_ms + READ_RESERVE_MS + 10, 0);
  rig.now.set(snap3.physical_ms);
  let lease3 = rig
    .client
    .reader_register_shard_with_budget(
      target,
      KvReaderRegReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: SHARD.0,
        epoch: Some(rig.grant2.epoch.0),
        reader_id: 3,
        member,
        read_ms: snap3.physical_ms,
        read_log: snap3.logical,
        ttl_ms: READER_TTL_MS,
      },
      budget,
      rig.now.get(),
    )
    .await?;
  let got1 = rig
    .client
    .txn_get_leased_with_budget(
      target,
      KvTxnGetLeasedReq {
        wire_ver: KV_WIRE_VERSION,
        lease: lease1,
        key: b"k".to_vec(),
      },
      budget,
    )
    .await?;
  assert!(!got1.found);
  let got3 = rig
    .client
    .txn_get_leased_with_budget(
      target,
      KvTxnGetLeasedReq {
        wire_ver: KV_WIRE_VERSION,
        lease: lease3,
        key: b"k".to_vec(),
      },
      budget,
    )
    .await?;
  assert!(got3.found);
  assert_eq!(rig.obj.gate.ceiling_puts.get(), 2);
  assert_eq!(
    rig.mgr2.read_guard_state(SHARD, rig.grant2.epoch),
    Some(ReadGuardState::Ready)
  );
  Ok(())
}

#[hio::test]
async fn batch_get_unpinned_fast_reads_multi_shard_snapshot_without_lease() -> TestResult {
  let rig = setup_rig_with_shards("unpinned-fast-batch", 2).await?;
  let find_key = |shard: ShardId| -> TestResult<Vec<u8>> {
    for i in 0..256_u32 {
      let key = format!("uf:{i:03}").into_bytes();
      if rig.client.route_key(&key, rig.now.get())?.shard == shard {
        return Ok(key);
      }
    }
    Err(format!("missing key for shard {shard}").into())
  };
  let k0 = find_key(SHARD)?;
  let k1 = find_key(SHARD_CANCEL)?;

  rig
    .client
    .put(k0.clone(), b"s0-v1".to_vec(), rig.now.get())
    .await?;
  rig
    .client
    .put(k1.clone(), b"s1-v1".to_vec(), rig.now.get())
    .await?;
  let snap1 = rig.clock.now()?;
  rig.now.set(rig.now.get() + 20);
  rig
    .client
    .put(k0.clone(), b"s0-v2".to_vec(), rig.now.get())
    .await?;
  rig
    .client
    .put(k1.clone(), b"s1-v2".to_vec(), rig.now.get())
    .await?;

  let coord = ClusterTxnCoord::new(
    Rc::clone(&rig.client),
    Rc::clone(&rig.clock),
    Rc::clone(&rig.now),
  );
  let got = coord
    .batch_get_unpinned_fast(&[k0.as_slice(), k1.as_slice()], snap1, None)
    .await?;
  assert_eq!(got, vec![Some(b"s0-v1".to_vec()), Some(b"s1-v1".to_vec())]);
  assert_eq!(rig.obj.gate.ceiling_puts.get(), 0);

  // Below published floor still fails closed with SnapshotTooOld.
  let report_ts = HlcTs::new(rig.now.get(), 0);
  let m1 = CoverageMember {
    node_id: NodeId(1),
    core_id: 0,
    keyspace_id: 0,
  };
  let m2 = CoverageMember {
    node_id: NodeId(2),
    core_id: 0,
    keyspace_id: 0,
  };
  let mk_report = |member| MemberSafeReport {
    member,
    owner_epoch: rig.grant2.epoch,
    coverage_ver: 1,
    oldest_active_ts: None,
    safe_upper_ts: report_ts,
    observed_at_ms: rig.now.get(),
    ttl_ms: 5_000,
  };
  rig
    .mgr2
    .advance_read_floor(SHARD, rig.grant2.epoch, 1, &[mk_report(m1), mk_report(m2)])
    .await?;
  let err = coord
    .batch_get_unpinned_fast(&[k0.as_slice(), k1.as_slice()], snap1, None)
    .await
    .unwrap_err();
  assert_eq!(err, KvRpcErr::SnapshotTooOld);
  Ok(())
}

async fn make_live_mgr(
  dir: &Path,
  node_id: u64,
  obj: PrefetchObjStore,
) -> TestResult<Rc<ShardMgr<PrefetchObjStore, PlatDriver>>> {
  let driver = hio::try_current_driver().ok_or("active hio driver")?;
  let cache_dir = dir.join(format!("live-cache-n{node_id}"));
  let disk = open_region_cache(
    driver,
    RegionCfg::new(&cache_dir, 2, (4 * io_align() as u64).max(256 * 1024)),
  )
  .await?;
  let cache = HybridCache::new(512 * 1024, disk);
  Ok(Rc::new(ShardMgr::new(
    NodeId(node_id),
    1_000_000,
    obj,
    cache,
    HotCfg::default(),
  )?))
}

#[hio::test]
async fn sys_wall_clock_reserves_full_window_and_prefetches_without_clock_override() -> TestResult {
  let dir = TempDir(next_test_dir("sys-wall-clock"));
  let obj = PrefetchObjStore::default();
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let drv2 = AutoPumpDriver {
    cluster: cluster.clone(),
    inner: cluster
      .driver(NodeId(2))
      .ok_or("missing consensus peer 2")?,
  };
  let mgr1 = make_live_mgr(&dir.0, 1, obj.clone()).await?;
  let mgr2 = make_live_mgr(&dir.0, 2, obj.clone()).await?;
  let mono_ms = mgr2.try_current_now_ms()?;
  let wall_ms = mgr2.try_current_wall_ms()?;
  assert!(
    wall_ms > mono_ms + 1_000_000_000,
    "expected Unix wall clock ({wall_ms}) far above monotonic clock ({mono_ms})"
  );

  let mut lc2: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr2), drv2);
  let grant2 = lc2.acquire(SHARD).await?;
  install_test_roster(&mgr2, SHARD, grant2.epoch, &[1, 2]).await;

  let bind = |id| {
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, id)).with_mode(PlainMode::Crc32c),
    )
  };
  let ep2 = bind(31)?;
  let addr2 = ep2.local_addr()?;

  let mut topo = TopoView::default();
  for (id, addr) in [(NodeId(1), loopback()), (NodeId(2), addr2)] {
    topo.join_member(
      id,
      1,
      single_endpoint_set(addr, NetClass::Private, PlaneMask::ALL)?,
      NodeRoleMask::DATA,
      DeadlineMs(id.0),
    )?;
    topo.activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))?;
  }
  topo.set_shard_override_at_ver(
    grant2.shard,
    OwnerOverride {
      owner: NodeId(2),
      epoch: grant2.epoch,
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    topo.ver(),
  )?;

  let store2 = ShardKvStore::try_new(Rc::clone(&mgr2))?;
  let srv2 = KvRpcServer::new(ep2, store2);
  let srv_task = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let store1 = ShardKvStore::try_new(Rc::clone(&mgr1))?;
  let client = KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 1, topo)?,
    store1,
    Duration::from_secs(2),
    1,
  );
  let cli_ep = bind(32)?;
  client.add_peer(NodeId(2), RpcClient::new(cli_ep.connect(addr2).await?));

  client
    .put(b"k".to_vec(), b"v1".to_vec(), mgr2.try_current_now_ms()?)
    .await?;

  let sys_clock = HlcClock::system(DEFAULT_MAX_DRIFT_MS)?;
  let snap1 = sys_clock.now()?;
  let target = client.route_shard(SHARD, mgr2.try_current_now_ms()?)?;
  let budget = CallBudget::from_timeout(Duration::from_secs(2));
  let member = KvCoverageMember {
    node_id: 1,
    core_id: 0,
    keyspace_id: 0,
  };
  let _lease1 = client
    .reader_register_shard_with_budget(
      target,
      KvReaderRegReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: SHARD.0,
        epoch: Some(grant2.epoch.0),
        reader_id: 1,
        member,
        read_ms: snap1.physical_ms,
        read_log: snap1.logical,
        ttl_ms: READER_TTL_MS,
      },
      budget,
      mgr2.try_current_now_ms()?,
    )
    .await?;
  assert_eq!(obj.gate.ceiling_puts.get(), 1);

  let guard_key = ObjKey::parse("shard/0/read.guard")?;
  let ceiling1 = guard_ceiling_ms(&obj.get(&guard_key).await?.data)?;
  assert!(
    ceiling1 >= snap1.physical_ms + READ_RESERVE_MS - 50,
    "expected full ~400ms reservation from wall clock, got {}ms",
    ceiling1.saturating_sub(snap1.physical_ms)
  );

  // Subsequent reads within [snap1, ceiling1] hit the cached ceiling with 0 guard puts.
  let snap_cached = HlcTs::new(snap1.physical_ms + 50, 0);
  let g_cached = mgr2.admit_read(SHARD, grant2.epoch, snap_cached, mgr2.try_current_now_ms()?)?;
  assert!(mgr2.try_reserve_read_cached(&g_cached)?);
  assert_eq!(obj.gate.ceiling_puts.get(), 1);
  drop(g_cached);

  // After advancing wall time, a cached read inside the lead window triggers prefetch.
  sleep(Duration::from_millis(25)).await;
  let snap_lead = HlcTs::new(ceiling1 - READ_RESERVE_PREFETCH_LEAD_MS + 10, 0);
  let lease2 = client
    .reader_register_shard_with_budget(
      target,
      KvReaderRegReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: SHARD.0,
        epoch: Some(grant2.epoch.0),
        reader_id: 2,
        member,
        read_ms: snap_lead.physical_ms,
        read_log: snap_lead.logical,
        ttl_ms: READER_TTL_MS,
      },
      budget,
      mgr2.try_current_now_ms()?,
    )
    .await?;
  let got = client
    .txn_get_leased_with_budget(
      target,
      KvTxnGetLeasedReq {
        wire_ver: KV_WIRE_VERSION,
        lease: lease2,
        key: b"k".to_vec(),
      },
      budget,
    )
    .await?;
  assert!(got.found);
  assert_eq!(got.val, b"v1");

  for _ in 0..16 {
    if obj.gate.ceiling_puts.get() >= 2 {
      break;
    }
    yield_now().await;
  }
  assert_eq!(obj.gate.ceiling_puts.get(), 2);
  let ceiling2 = guard_ceiling_ms(&obj.get(&guard_key).await?.data)?;
  assert!(
    ceiling2 > ceiling1,
    "expected background prefetch to advance wall-clock ceiling ({ceiling2} > {ceiling1})"
  );

  srv_task.abort();
  Ok(())
}
