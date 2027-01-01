//! Regression tests for unregistered read-guard keepalive state machine and
//! zero-persistence `read_batch` / `batch_get_unpinned_fast` snapshot protection.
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

use core::{cell::Cell, error::Error, future::Future, time::Duration};
use std::{
  fs,
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KV_WIRE_VERSION, KvRpcClient, KvRpcErr, KvRpcServer, KvTxnBatchGetReq,
  ShardKvStore,
};
use anydb_kv_shard::{
  CoverageMember, HotCfg, KeepaliveStep, MemberSafeReport, READ_RESERVE_MS,
  READ_RESERVE_PREFETCH_LEAD_MS, ShardLeaseClient, ShardMgr,
};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseGrant, LeaseSpi, NodeRoleMask};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, PutMatch, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use hio::{JoinHandle, PlatDriver, buf::io_align, current_net_core, spawn_local};
use hio_cache::RegionCfg;
use hio_exec::sleep;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{CallBudget, RpcClient};
use hlc_clock::{DEFAULT_MAX_DRIFT_MS, HlcClock, HlcTs};
use net::loopback;
use roster::install_test_roster;
use shard::make_shard_mgr;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Store = ShardKvStore<KeepaliveObjStore, PlatDriver, SharedWallClock>;
type LeaseCli =
  ShardLeaseClient<KeepaliveObjStore, PlatDriver, HybridCache<PlatDriver>, AutoPumpDriver>;

const SHARD: ShardId = ShardId(0);

struct TempDir(PathBuf);

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[derive(Default)]
struct ObjGateState {
  ceiling_puts: Cell<usize>,
}

#[derive(Clone, Default)]
struct KeepaliveObjStore {
  inner: MemObjStore,
  gate: Rc<ObjGateState>,
}

impl ObjStreamStore for KeepaliveObjStore {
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

impl ObjStore for KeepaliveObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().ends_with("/read.guard") && !matches!(cond.match_cond, PutMatch::IfAbsent) {
      self.gate.ceiling_puts.set(self.gate.ceiling_puts.get() + 1);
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

struct Rig {
  _dir: TempDir,
  now: Rc<Cell<u64>>,
  mgr2: Rc<ShardMgr<KeepaliveObjStore, PlatDriver>>,
  grant2: LeaseGrant,
  srv_task: Option<JoinHandle<()>>,
}

impl Drop for Rig {
  fn drop(&mut self) {
    if let Some(task) = self.srv_task.take() {
      task.abort();
    }
  }
}

async fn setup_rig(tag: &str) -> TestResult<Rig> {
  let dir = TempDir(next_test_dir(tag));
  let now = Rc::new(Cell::new(10_000));
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let obj = KeepaliveObjStore::default();
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let drv2 = AutoPumpDriver {
    cluster: cluster.clone(),
    inner: cluster
      .driver(NodeId(2))
      .ok_or("missing consensus peer 2")?,
  };
  let mgr2 = make_shard_mgr(&dir.0, 2, obj, Rc::clone(&now)).await;
  let mut lc2: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr2), drv2);
  let grant2 = lc2.acquire(SHARD).await?;
  install_test_roster(&mgr2, SHARD, grant2.epoch, &[1, 2]).await;

  let ep2 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 11)).with_mode(PlainMode::Crc32c),
  )?;
  let store2: Store = ShardKvStore::with_clock(Rc::clone(&mgr2), clock, Rc::clone(&now));
  let srv2 = KvRpcServer::new(ep2, store2);
  let srv_task = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  Ok(Rig {
    _dir: dir,
    now,
    mgr2,
    grant2,
    srv_task: Some(srv_task),
  })
}

async fn make_live_mgr(
  dir: &Path,
  node_id: u64,
  obj: KeepaliveObjStore,
) -> TestResult<Rc<ShardMgr<KeepaliveObjStore, PlatDriver>>> {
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
async fn unreg_keepalive_step_state_machine() -> TestResult {
  let rig = setup_rig("unreg-keepalive-unit").await?;
  let epoch = rig.grant2.epoch;
  let t0 = rig.now.get();

  let latest = rig
    .mgr2
    .admit_read(SHARD, epoch, HlcTs::new(u64::MAX, u32::MAX), t0)?;
  assert!(!rig.mgr2.note_unregistered_read(&latest, t0));
  let zero = rig.mgr2.admit_read(SHARD, epoch, HlcTs::ZERO, t0)?;
  assert!(!rig.mgr2.note_unregistered_read(&zero, t0));

  // First isolated unregistered read must not arm keepalive.
  let g0 = rig.mgr2.admit_read(SHARD, epoch, HlcTs::new(t0, 1), t0)?;
  rig.mgr2.reserve_read(&g0).await?;
  assert!(!rig.mgr2.note_unregistered_read(&g0, t0));
  assert_eq!(rig.mgr2.next_keepalive_step(SHARD, epoch, t0), None);

  // A read arriving after the 2.5s demand window still does not arm keepalive.
  let t_late = t0 + 2_501;
  rig.now.set(t_late);
  let g_late = rig
    .mgr2
    .admit_read(SHARD, epoch, HlcTs::new(t_late, 0), t_late)?;
  rig.mgr2.reserve_read(&g_late).await?;
  assert!(!rig.mgr2.note_unregistered_read(&g_late, t_late));
  assert_eq!(rig.mgr2.next_keepalive_step(SHARD, epoch, t_late), None);

  // A second read within 2.5s arms keepalive once, and a third extends the deadline.
  let t1 = t_late + 50;
  rig.now.set(t1);
  let g1 = rig.mgr2.admit_read(SHARD, epoch, HlcTs::new(t1, 0), t1)?;
  assert!(rig.mgr2.try_reserve_read_cached(&g1)?);
  assert!(rig.mgr2.note_unregistered_read(&g1, t1));
  assert!(!rig.mgr2.note_unregistered_read(&g1, t1 + 10));

  // Before the lead window, keepalive sleeps bounded by [10, 200] ms.
  let expected_lead = t_late + READ_RESERVE_MS - READ_RESERVE_PREFETCH_LEAD_MS;
  assert_eq!(
    rig.mgr2.next_keepalive_step(SHARD, epoch, t1),
    Some(KeepaliveStep::SleepMs(
      expected_lead.saturating_sub(t1).clamp(10, 200)
    ))
  );

  // Entering the lead window claims `reserve_prefetch_queued` and prevents duplicate claims.
  rig.now.set(expected_lead);
  assert_eq!(
    rig.mgr2.next_keepalive_step(SHARD, epoch, expected_lead),
    Some(KeepaliveStep::Prefetch {
      ceiling_ms: Some(expected_lead + READ_RESERVE_MS),
    })
  );
  assert_eq!(
    rig.mgr2.next_keepalive_step(SHARD, epoch, expected_lead),
    Some(KeepaliveStep::SleepMs(25))
  );
  rig
    .mgr2
    .prefetch_reserve_read(SHARD, epoch, expected_lead + READ_RESERVE_MS)
    .await?;

  // Extending keepalive via another read shifts the idle exit deadline without re-spawning.
  let t2 = expected_lead + 20;
  rig.now.set(t2);
  let g2 = rig.mgr2.admit_read(SHARD, epoch, HlcTs::new(t2, 0), t2)?;
  assert!(!rig.mgr2.note_unregistered_read(&g2, t2));
  assert!(matches!(
    rig.mgr2.next_keepalive_step(SHARD, epoch, t2),
    Some(KeepaliveStep::SleepMs(_))
  ));

  // Keepalive exits cleanly once `keepalive_until_ms` (`t2 + 2500`) elapses.
  let t_idle = t2 + 2_500;
  rig.now.set(t_idle);
  assert_eq!(rig.mgr2.next_keepalive_step(SHARD, epoch, t_idle), None);
  rig.mgr2.clear_keepalive_running(SHARD, epoch);

  // Two subsequent reads within 2.5s re-arm keepalive after an idle exit.
  let t3 = t_idle + 3_000;
  rig.now.set(t3);
  let g3 = rig.mgr2.admit_read(SHARD, epoch, HlcTs::new(t3, 0), t3)?;
  rig.mgr2.reserve_read(&g3).await?;
  assert!(!rig.mgr2.note_unregistered_read(&g3, t3));
  let t4 = t3 + 100;
  rig.now.set(t4);
  let g4 = rig.mgr2.admit_read(SHARD, epoch, HlcTs::new(t4, 0), t4)?;
  assert!(rig.mgr2.note_unregistered_read(&g4, t4));
  rig.mgr2.clear_keepalive_running(SHARD, epoch);
  Ok(())
}

#[hio::test]
async fn unreg_batch_get_zero_read_guard_storm_preserves_linearizability() -> TestResult {
  let dir = TempDir(next_test_dir("unreg-zero-storm"));
  let obj = KeepaliveObjStore::default();
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let drv2 = AutoPumpDriver {
    cluster: cluster.clone(),
    inner: cluster
      .driver(NodeId(2))
      .ok_or("missing consensus peer 2")?,
  };
  let mgr1 = make_live_mgr(&dir.0, 1, obj.clone()).await?;
  let mgr2 = make_live_mgr(&dir.0, 2, obj.clone()).await?;
  let mut lc2: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr2), drv2);
  let shard0 = SHARD;
  let shard1 = ShardId(1);
  let grant0 = lc2.acquire(shard0).await?;
  let grant1 = lc2.acquire(shard1).await?;
  install_test_roster(&mgr2, shard0, grant0.epoch, &[1, 2]).await;
  install_test_roster(&mgr2, shard1, grant1.epoch, &[1, 2]).await;

  let bind = |id| {
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, id)).with_mode(PlainMode::Crc32c),
    )
  };
  let ep2 = bind(41)?;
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
  for grant in [grant0, grant1] {
    topo.set_shard_override_at_ver(
      grant.shard,
      OwnerOverride {
        owner: NodeId(2),
        epoch: grant.epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      topo.ver(),
    )?;
  }

  let store2 = ShardKvStore::try_new(Rc::clone(&mgr2))?;
  let srv2 = KvRpcServer::new(ep2, store2);
  let srv_task = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let store1 = ShardKvStore::try_new(Rc::clone(&mgr1))?;
  let client = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 2, topo)?,
    store1,
    Duration::from_secs(2),
    1,
  ));
  let cli_ep = bind(42)?;
  client.add_peer(NodeId(2), RpcClient::new(cli_ep.connect(addr2).await?));

  let find_key = |shard: ShardId| -> TestResult<Vec<u8>> {
    for i in 0..256_u32 {
      let key = format!("uz:{i:03}").into_bytes();
      if client.route_key(&key, mgr2.try_current_now_ms()?)?.shard == shard {
        return Ok(key);
      }
    }
    Err(format!("missing key for shard {shard}").into())
  };
  let k0 = find_key(shard0)?;
  let k1 = find_key(shard1)?;

  client
    .put(k0.clone(), b"v1".to_vec(), mgr2.try_current_now_ms()?)
    .await?;
  client
    .put(k1.clone(), b"v1".to_vec(), mgr2.try_current_now_ms()?)
    .await?;

  let latest = client
    .txn_get(&k0, u64::MAX, u32::MAX, mgr2.try_current_now_ms()?)
    .await?;
  assert!(latest.found);
  let sys_clock = Rc::new(HlcClock::system(DEFAULT_MAX_DRIFT_MS)?);
  sys_clock.observe(HlcTs::new(latest.ver_ms, latest.ver_log))?;
  let snap1 = sys_clock.now()?;

  let coord_now = Rc::new(Cell::new(mgr2.try_current_now_ms()?));
  let coord = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&sys_clock), coord_now);
  let target0 = client.route_shard(shard0, mgr2.try_current_now_ms()?)?;
  let budget = CallBudget::from_timeout(Duration::from_secs(2));

  // Continuous multi-shard batch_get_unpinned_fast + txn_batch_get across > READ_RESERVE_MS
  // must produce 0 durable read.guard writes and 0 keepalive tasks.
  let mut last_snap = snap1;
  for _ in 0..12_usize {
    sleep(Duration::from_millis(50)).await;
    last_snap = sys_clock.now()?;
    let vals = coord
      .batch_get_unpinned_fast(&[k0.as_slice(), k1.as_slice()], last_snap, None)
      .await?;
    assert_eq!(vals, vec![Some(b"v1".to_vec()), Some(b"v1".to_vec())]);
    let single = client
      .txn_batch_get_shard_with_budget(
        target0,
        KvTxnBatchGetReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: shard0.0,
          epoch: Some(grant0.epoch.0),
          read_ms: last_snap.physical_ms,
          read_log: last_snap.logical,
          key_li: vec![k0.clone()],
        },
        budget,
        mgr2.try_current_now_ms()?,
      )
      .await?;
    assert_eq!(single.item_li.len(), 1);
    assert_eq!(single.item_li[0].val, b"v1");
  }
  assert_eq!(obj.gate.ceiling_puts.get(), 0);
  assert_eq!(
    mgr2.next_keepalive_step(shard0, grant0.epoch, mgr2.try_current_now_ms()?),
    None
  );
  assert!(mgr2.served_through(shard0, grant0.epoch)? >= last_snap);
  assert!(mgr2.served_through(shard1, grant1.epoch)? >= last_snap);

  // Subsequent writes commit strictly above last_snap, keeping earlier snapshots immutable.
  client
    .put(k0.clone(), b"v2".to_vec(), mgr2.try_current_now_ms()?)
    .await?;
  client
    .put(k1.clone(), b"v2".to_vec(), mgr2.try_current_now_ms()?)
    .await?;
  assert_eq!(
    coord
      .batch_get_unpinned_fast(&[k0.as_slice(), k1.as_slice()], snap1, None)
      .await?,
    vec![Some(b"v1".to_vec()), Some(b"v1".to_vec())]
  );
  let fresh_ts = sys_clock.now()?;
  assert_eq!(
    coord
      .batch_get_unpinned_fast(&[k0.as_slice(), k1.as_slice()], fresh_ts, None)
      .await?,
    vec![Some(b"v2".to_vec()), Some(b"v2".to_vec())]
  );
  assert_eq!(obj.gate.ceiling_puts.get(), 0);

  // Excess future drift is still rejected without writing read.guard.
  let too_far = HlcTs::new(fresh_ts.physical_ms + DEFAULT_MAX_DRIFT_MS + 200, 0);
  let drift_err = client
    .txn_batch_get_shard_with_budget(
      target0,
      KvTxnBatchGetReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard0.0,
        epoch: Some(grant0.epoch.0),
        read_ms: too_far.physical_ms,
        read_log: too_far.logical,
        key_li: vec![k0.clone()],
      },
      budget,
      mgr2.try_current_now_ms()?,
    )
    .await
    .err()
    .ok_or("expected drift rejection")?;
  assert!(matches!(drift_err, KvRpcErr::Internal(_)));
  assert_eq!(obj.gate.ceiling_puts.get(), 0);

  // Advancing durable read floor past snap1 rejects unregistered reads below the floor.
  let now_ms = mgr2.try_current_now_ms()?;
  let mk_report = |node_id| MemberSafeReport {
    member: CoverageMember {
      node_id: NodeId(node_id),
      core_id: 0,
      keyspace_id: 0,
    },
    owner_epoch: grant0.epoch,
    coverage_ver: 1,
    oldest_active_ts: None,
    safe_upper_ts: fresh_ts,
    observed_at_ms: now_ms,
    ttl_ms: 5_000,
  };
  mgr2
    .advance_read_floor(shard0, grant0.epoch, 1, &[mk_report(1), mk_report(2)])
    .await?;
  let stale_err = coord
    .batch_get_unpinned_fast(&[k0.as_slice()], snap1, None)
    .await
    .err()
    .ok_or("expected SnapshotTooOld")?;
  assert_eq!(stale_err, KvRpcErr::SnapshotTooOld);

  srv_task.abort();
  Ok(())
}
