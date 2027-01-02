//! Regression tests ensuring `fast_failover_probe_budget` skips `reserve_read`
//! RPCs and server-side `reserve_read` shielding prevents `PublishGuard::drop` poisoning.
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
  cell::{Cell, RefCell},
  error::Error,
  future::{Future, poll_fn},
  task::{Poll, Waker},
  time::Duration,
};
use std::{fs, path::PathBuf, rc::Rc};

use anydb_cache_hybrid::HybridCache;
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvCoverageMember, KvReaderRegReq, KvRpcClient, KvRpcErr, KvRpcServer,
  KvTxnBatchGetLeasedReq, KvTxnGetLeasedReq, ShardKvStore,
};
use anydb_kv_shard::{ReadGuardState, ShardLeaseClient, ShardMgr};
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
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local, time::sleep, yield_now};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{CallBudget, PathMeta, PlaneMask as RpcPlaneMask};
use hlc_clock::{HlcClock, HlcTs};
use net::loopback;
use roster::install_test_roster;
use shard::make_shard_mgr;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Store = ShardKvStore<GatedObjStore, PlatDriver, SharedWallClock>;
type LeaseCli =
  ShardLeaseClient<GatedObjStore, PlatDriver, HybridCache<PlatDriver>, AutoPumpDriver>;

const SHARD: ShardId = ShardId(0);
const READER_TTL_MS: u64 = 5_000;

struct TempDir(PathBuf);

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[derive(Default)]
struct GuardGateState {
  delay: Cell<Duration>,
  pause_next_ceiling: Cell<bool>,
  ceiling_entered: Cell<bool>,
  ceiling_released: Cell<bool>,
  ceiling_puts: Cell<usize>,
  entered_waker: RefCell<Option<Waker>>,
  release_waker: RefCell<Option<Waker>>,
}

#[derive(Clone, Default)]
struct GatedObjStore {
  inner: MemObjStore,
  gate: Rc<GuardGateState>,
}

impl GatedObjStore {
  fn release_ceiling(&self) {
    self.gate.ceiling_released.set(true);
    if let Some(w) = self.gate.release_waker.borrow_mut().take() {
      w.wake();
    }
  }

  async fn wait_ceiling_entered(&self) {
    poll_fn(|cx| {
      if self.gate.ceiling_entered.get() {
        Poll::Ready(())
      } else {
        *self.gate.entered_waker.borrow_mut() = Some(cx.waker().clone());
        Poll::Pending
      }
    })
    .await;
  }
}

impl ObjStreamStore for GatedObjStore {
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

impl ObjStore for GatedObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().ends_with("/read.guard") && !matches!(cond.match_cond, PutMatch::IfAbsent) {
      self.gate.ceiling_puts.set(self.gate.ceiling_puts.get() + 1);
      let delay = self.gate.delay.get();
      if !delay.is_zero() {
        sleep(delay).await;
      }
      if self.gate.pause_next_ceiling.replace(false) {
        self.gate.ceiling_entered.set(true);
        if let Some(w) = self.gate.entered_waker.borrow_mut().take() {
          w.wake();
        }
        poll_fn(|cx| {
          if self.gate.ceiling_released.get() {
            Poll::Ready(())
          } else {
            *self.gate.release_waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
          }
        })
        .await;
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

struct TestRig {
  _dir: TempDir,
  now: Rc<Cell<u64>>,
  clock: Rc<HlcClock<SharedWallClock>>,
  obj: GatedObjStore,
  mgr2: Rc<ShardMgr<GatedObjStore, PlatDriver>>,
  grant2: LeaseGrant,
  client: KvRpcClient<PlatDriver, Store>,
  srv_tasks: Vec<JoinHandle<()>>,
}

impl Drop for TestRig {
  fn drop(&mut self) {
    for task in self.srv_tasks.drain(..) {
      task.abort();
    }
  }
}

async fn setup_multipath_rig(tag: &str) -> TestResult<TestRig> {
  let dir = TempDir(next_test_dir(tag));
  let now = Rc::new(Cell::new(10_000));
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let obj = GatedObjStore::default();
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
  let mgr1 = Box::pin(make_shard_mgr(&dir.0, 1, obj.clone(), Rc::clone(&now))).await;
  let mgr2 = Box::pin(make_shard_mgr(&dir.0, 2, obj.clone(), Rc::clone(&now))).await;
  let mut lc2: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr2), drv(2)?);
  let grant2 = Box::pin(lc2.acquire(SHARD)).await?;
  Box::pin(install_test_roster(&mgr2, SHARD, grant2.epoch, &[1, 2])).await;

  let bind = |id| {
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, id)).with_mode(PlainMode::Crc32c),
    )
  };
  let ep_a = bind(11)?;
  let addr_a = ep_a.local_addr()?;
  let ep_b = bind(12)?;
  let addr_b = ep_b.local_addr()?;

  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
    let addr = if id == NodeId(2) { addr_a } else { loopback() };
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
    SHARD,
    OwnerOverride {
      owner: NodeId(2),
      epoch: grant2.epoch,
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    topo.ver(),
  )?;

  let store2 = ShardKvStore::with_clock(Rc::clone(&mgr2), Rc::clone(&clock), Rc::clone(&now));
  let srv_a = KvRpcServer::new(ep_a, store2.clone());
  let srv_b = KvRpcServer::new(ep_b, store2);
  let srv_tasks = vec![
    spawn_local(Box::pin(async move {
      let _ = Box::pin(srv_a.serve()).await;
    })),
    spawn_local(Box::pin(async move {
      let _ = Box::pin(srv_b.serve()).await;
    })),
  ];

  let store1 = ShardKvStore::with_clock(Rc::clone(&mgr1), Rc::clone(&clock), Rc::clone(&now));
  let client = KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 1, topo)?,
    store1,
    Duration::from_secs(2),
    1,
  );
  let cli_ep = bind(21)?;
  let conn_a = Box::pin(cli_ep.connect(addr_a)).await?;
  let conn_b = Box::pin(cli_ep.connect(addr_b)).await?;
  let meta_a = PathMeta::new(addr_a)
    .with_planes(RpcPlaneMask::DATA)
    .with_nic_group(0)
    .with_weight(200);
  let meta_b = PathMeta::new(addr_b)
    .with_planes(RpcPlaneMask::DATA)
    .with_nic_group(0)
    .with_weight(100);
  let _ = client.add_peer_paths(NodeId(2), [(meta_a, conn_a), (meta_b, conn_b)]);

  // Warm RTT telemetry so multipath `LowestRtt` paths satisfy `min_rtt_us <= 25_000`.
  Box::pin(client.put(b"k".to_vec(), b"v1".to_vec(), now.get())).await?;
  assert_eq!(
    Box::pin(client.get(b"k", now.get())).await?,
    Some(b"v1".to_vec())
  );

  Ok(TestRig {
    _dir: dir,
    now,
    clock,
    obj,
    mgr2,
    grant2,
    client,
    srv_tasks,
  })
}

#[hio::test]
async fn multipath_reader_register_and_leased_get_skip_fast_failover_probe() -> TestResult {
  Box::pin(run_multipath_reader_register_and_leased_get_skip_fast_failover_probe()).await
}

async fn run_multipath_reader_register_and_leased_get_skip_fast_failover_probe() -> TestResult {
  let rig = Box::pin(setup_multipath_rig("mp-guard-skip")).await?;
  let snap_ts = rig.clock.now()?;
  rig.now.set(rig.now.get() + 20);
  Box::pin(rig.client.put(b"k".to_vec(), b"v2".to_vec(), rig.now.get())).await?;

  // Exceed the 55..180ms fast-failover probe window while remaining below the 2s call budget.
  rig.obj.gate.delay.set(Duration::from_millis(220));
  let target = rig.client.route_shard(SHARD, rig.now.get())?;
  let budget = CallBudget::from_timeout(Duration::from_secs(2));
  let lease = Box::pin(rig.client.reader_register_shard_with_budget(
    target,
    KvReaderRegReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: SHARD.0,
      epoch: Some(rig.grant2.epoch.0),
      reader_id: 101,
      member: KvCoverageMember {
        node_id: 1,
        core_id: 0,
        keyspace_id: 0,
      },
      read_ms: snap_ts.physical_ms,
      read_log: snap_ts.logical,
      ttl_ms: READER_TTL_MS,
    },
    budget,
    rig.now.get(),
  ))
  .await?;

  assert_eq!(rig.obj.gate.ceiling_puts.get(), 1);
  assert_eq!(
    rig.mgr2.read_guard_state(SHARD, rig.grant2.epoch),
    Some(ReadGuardState::Ready)
  );

  // Also test `M_TXN_GET_LEASED` and `M_TXN_BATCH_GET_LEASED` when they advance the ceiling.
  let next_ts = HlcTs::new(snap_ts.physical_ms + 25, 0);
  let lease2 = Box::pin(rig.client.reader_register_shard_with_budget(
    target,
    KvReaderRegReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: SHARD.0,
      epoch: Some(rig.grant2.epoch.0),
      reader_id: 102,
      member: KvCoverageMember {
        node_id: 1,
        core_id: 0,
        keyspace_id: 0,
      },
      read_ms: next_ts.physical_ms,
      read_log: next_ts.logical,
      ttl_ms: READER_TTL_MS,
    },
    budget,
    rig.now.get(),
  ))
  .await?;
  let got = Box::pin(rig.client.txn_get_leased_with_budget(
    target,
    KvTxnGetLeasedReq {
      wire_ver: KV_WIRE_VERSION,
      lease: lease2,
      key: b"k".to_vec(),
    },
    budget,
  ))
  .await?;
  assert!(got.found);
  assert_eq!(got.val, b"v2");

  let batch = Box::pin(rig.client.txn_batch_get_leased_with_budget(
    target,
    KvTxnBatchGetLeasedReq {
      wire_ver: KV_WIRE_VERSION,
      lease,
      key_li: vec![b"k".to_vec()],
    },
    budget,
  ))
  .await?;
  assert_eq!(batch.item_li.len(), 1);
  assert_eq!(batch.item_li[0].val, b"v1");
  assert_eq!(
    rig.mgr2.read_guard_state(SHARD, rig.grant2.epoch),
    Some(ReadGuardState::Ready)
  );
  Ok(())
}

#[hio::test]
async fn rpc_timeout_during_reserve_read_does_not_poison_read_guard() -> TestResult {
  Box::pin(run_rpc_timeout_during_reserve_read_does_not_poison_read_guard()).await
}

async fn run_rpc_timeout_during_reserve_read_does_not_poison_read_guard() -> TestResult {
  let rig = Box::pin(setup_multipath_rig("shield-guard")).await?;
  let snap_ts = rig.clock.now()?;
  rig.now.set(rig.now.get() + 20);
  Box::pin(rig.client.put(b"k".to_vec(), b"v2".to_vec(), rig.now.get())).await?;

  rig.obj.gate.pause_next_ceiling.set(true);
  let target = rig.client.route_shard(SHARD, rig.now.get())?;
  let short_budget = CallBudget::from_timeout(Duration::from_millis(60));
  let obj_wait = rig.obj.clone();
  let releaser = spawn_local(async move {
    obj_wait.wait_ceiling_entered().await;
    sleep(Duration::from_millis(100)).await;
    obj_wait.release_ceiling();
  });

  let timed_out = Box::pin(rig.client.reader_register_shard_with_budget(
    target,
    KvReaderRegReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: SHARD.0,
      epoch: Some(rig.grant2.epoch.0),
      reader_id: 201,
      member: KvCoverageMember {
        node_id: 1,
        core_id: 0,
        keyspace_id: 0,
      },
      read_ms: snap_ts.physical_ms,
      read_log: snap_ts.logical,
      ttl_ms: READER_TTL_MS,
    },
    short_budget,
    rig.now.get(),
  ))
  .await;
  assert_eq!(timed_out, Err(KvRpcErr::Timeout));
  releaser.await?;

  for _ in 0..32 {
    if !rig.mgr2.read_guard_in_flight(SHARD, rig.grant2.epoch) {
      break;
    }
    yield_now().await;
  }

  assert_eq!(
    rig.mgr2.read_guard_state(SHARD, rig.grant2.epoch),
    Some(ReadGuardState::Ready)
  );

  // Subsequent registration and leased read succeed without epoch poisoning.
  let normal_budget = CallBudget::from_timeout(Duration::from_secs(2));
  let lease = Box::pin(rig.client.reader_register_shard_with_budget(
    target,
    KvReaderRegReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: SHARD.0,
      epoch: Some(rig.grant2.epoch.0),
      reader_id: 202,
      member: KvCoverageMember {
        node_id: 1,
        core_id: 0,
        keyspace_id: 0,
      },
      read_ms: snap_ts.physical_ms,
      read_log: snap_ts.logical,
      ttl_ms: READER_TTL_MS,
    },
    normal_budget,
    rig.now.get(),
  ))
  .await?;
  let got = Box::pin(rig.client.txn_get_leased_with_budget(
    target,
    KvTxnGetLeasedReq {
      wire_ver: KV_WIRE_VERSION,
      lease,
      key: b"k".to_vec(),
    },
    normal_budget,
  ))
  .await?;
  assert!(got.found);
  assert_eq!(got.val, b"v1");
  Ok(())
}
