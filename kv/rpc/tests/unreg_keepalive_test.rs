//! Regression tests for demand-driven unregistered `read.guard` keepalive.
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
use anydb_kv_rpc::{KV_WIRE_VERSION, KvRpcClient, KvRpcServer, KvTxnBatchGetReq, ShardKvStore};
use anydb_kv_shard::{
  HotCfg, KeepaliveStep, READ_RESERVE_MS, READ_RESERVE_PREFETCH_LEAD_MS, ShardLeaseClient, ShardMgr,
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
use hio::{
  JoinHandle, PlatDriver, buf::io_align, current_net_core, spawn_local, sync::Notify, yield_now,
};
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
  pause_ceiling: Cell<bool>,
  pause_notify: Notify,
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
      while self.gate.pause_ceiling.get() {
        self.gate.pause_notify.notified().await;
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
async fn unreg_keepalive_live_batch_get_extends_ceiling_past_reserve_ms() -> TestResult {
  let dir = TempDir(next_test_dir("unreg-keepalive-live"));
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
  let grant2 = lc2.acquire(SHARD).await?;
  install_test_roster(&mgr2, SHARD, grant2.epoch, &[1, 2]).await;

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
  let cli_ep = bind(42)?;
  client.add_peer(NodeId(2), RpcClient::new(cli_ep.connect(addr2).await?));

  client
    .put(b"k".to_vec(), b"v1".to_vec(), mgr2.try_current_now_ms()?)
    .await?;

  // Advance the independent client clock past the committed version so same-ms reads see `v1`.
  let latest = client
    .txn_get(b"k", u64::MAX, u32::MAX, mgr2.try_current_now_ms()?)
    .await?;
  assert!(latest.found);
  let sys_clock = HlcClock::system(DEFAULT_MAX_DRIFT_MS)?;
  sys_clock.observe(HlcTs::new(latest.ver_ms, latest.ver_log))?;
  let snap1 = sys_clock.now()?;
  let target = client.route_shard(SHARD, mgr2.try_current_now_ms()?)?;
  let budget = CallBudget::from_timeout(Duration::from_secs(2));
  let batch_req = |ts: HlcTs| KvTxnBatchGetReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: SHARD.0,
    epoch: Some(grant2.epoch.0),
    read_ms: ts.physical_ms,
    read_log: ts.logical,
    key_li: vec![b"k".to_vec()],
  };

  // First unregistered batch read reserves `ceiling1` synchronously; keepalive stays idle.
  let resp1 = client
    .txn_batch_get_shard_with_budget(target, batch_req(snap1), budget, mgr2.try_current_now_ms()?)
    .await?;
  assert_eq!(resp1.item_li.len(), 1);
  assert!(resp1.item_li[0].found);
  assert_eq!(resp1.item_li[0].val, b"v1");
  assert_eq!(obj.gate.ceiling_puts.get(), 1);
  assert_eq!(
    mgr2.next_keepalive_step(SHARD, grant2.epoch, mgr2.try_current_now_ms()?),
    None
  );

  let guard_key = ObjKey::parse("shard/0/read.guard")?;
  let ceiling1 = guard_ceiling_ms(&obj.get(&guard_key).await?.data)?;

  // Second unregistered batch read within 2.5s hits cache (0 puts) and spawns keepalive.
  sleep(Duration::from_millis(20)).await;
  let resp2 = client
    .txn_batch_get_shard_with_budget(target, batch_req(snap1), budget, mgr2.try_current_now_ms()?)
    .await?;
  assert_eq!(resp2.item_li[0].val, b"v1");
  assert_eq!(obj.gate.ceiling_puts.get(), 1);

  // Wait until keepalive advances the durable ceiling beyond `ceiling1 + 40ms`.
  let mut ceiling2 = 0_u64;
  for _ in 0..48 {
    sleep(Duration::from_millis(25)).await;
    let cur = guard_ceiling_ms(&obj.get(&guard_key).await?.data)?;
    if cur > ceiling1 + 40 && obj.gate.ceiling_puts.get() >= 2 {
      ceiling2 = cur;
      break;
    }
  }
  assert!(
    ceiling2 > ceiling1 + 40,
    "expected keepalive to extend ceiling past {ceiling1}ms (got {ceiling2}ms, puts={})",
    obj.gate.ceiling_puts.get()
  );

  // Pause future ceiling puts and prove a snapshot strictly past `ceiling1` hits the
  // keepalive-extended ceiling immediately without triggering synchronous `reserve_read`.
  let snap2_ms = (ceiling1 + 20).min(ceiling2 - 20);
  assert!(snap2_ms > ceiling1 && snap2_ms < ceiling2);
  let snap2 = HlcTs::new(snap2_ms, 0);
  obj.gate.pause_ceiling.set(true);
  let short_budget = CallBudget::from_timeout(Duration::from_millis(200));
  let resp3 = client
    .txn_batch_get_shard_with_budget(
      target,
      batch_req(snap2),
      short_budget,
      mgr2.try_current_now_ms()?,
    )
    .await?;
  assert_eq!(resp3.item_li.len(), 1);
  assert!(resp3.item_li[0].found);
  assert_eq!(resp3.item_li[0].val, b"v1");

  // Unpause any paused background prefetch so cleanup completes cleanly.
  obj.gate.pause_ceiling.set(false);
  obj.gate.pause_notify.notify_waiter_li();
  yield_now().await;
  srv_task.abort();
  Ok(())
}
