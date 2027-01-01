//! Regression tests for concurrent `SnapshotReader` registration/release and cached read guards.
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
  ClusterTxnCoord, KvCoverageMember, KvRpcClient, KvRpcErr, KvRpcServer, ShardKvStore,
};
use anydb_kv_shard::{
  CoverageMember, MemberSafeReport, READ_RESERVE_MS, ReadGuardState, ShardLeaseClient, ShardMgr,
};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseGrant, LeaseSpi, NodeRoleMask};
use anydb_spi_kv::KeyRange;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, PutMatch, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::{HlcClock, HlcTs};
use net::loopback;
use roster::install_test_roster;
use shard::make_shard_mgr;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Store = ShardKvStore<BarrierObjStore, PlatDriver, SharedWallClock>;
type LeaseCli =
  ShardLeaseClient<BarrierObjStore, PlatDriver, HybridCache<PlatDriver>, AutoPumpDriver>;

const SHARD_A: ShardId = ShardId(0);
const SHARD_B: ShardId = ShardId(1);
const READER_TTL_MS: u64 = 5_000;

struct TempDir(PathBuf);

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[derive(Default)]
struct BarrierState {
  wait_target: Cell<usize>,
  entered: Cell<usize>,
  ceiling_puts: Cell<usize>,
  waiter_li: RefCell<Vec<Waker>>,
}

#[derive(Clone, Default)]
struct BarrierObjStore {
  inner: MemObjStore,
  state: Rc<BarrierState>,
}

impl BarrierObjStore {
  fn arm_barrier(&self, target: usize) {
    self.state.entered.set(0);
    self.state.wait_target.set(target);
  }

  fn reset_ceiling_puts(&self) {
    self.state.ceiling_puts.set(0);
  }
}

impl ObjStreamStore for BarrierObjStore {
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

impl ObjStore for BarrierObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().ends_with("/read.guard") && !matches!(cond.match_cond, PutMatch::IfAbsent) {
      self
        .state
        .ceiling_puts
        .set(self.state.ceiling_puts.get() + 1);
      let target = self.state.wait_target.get();
      if target > 0 {
        let count = self.state.entered.get() + 1;
        self.state.entered.set(count);
        if count >= target {
          self.state.wait_target.set(0);
          for waker in self.state.waiter_li.borrow_mut().drain(..) {
            waker.wake();
          }
        } else {
          poll_fn(|cx| {
            if self.state.entered.get() >= target || self.state.wait_target.get() == 0 {
              Poll::Ready(())
            } else {
              self.state.waiter_li.borrow_mut().push(cx.waker().clone());
              Poll::Pending
            }
          })
          .await;
        }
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

struct TwoRemoteRig {
  _dir: TempDir,
  now: Rc<Cell<u64>>,
  clock: Rc<HlcClock<SharedWallClock>>,
  obj: BarrierObjStore,
  mgr2: Rc<ShardMgr<BarrierObjStore, PlatDriver>>,
  mgr3: Rc<ShardMgr<BarrierObjStore, PlatDriver>>,
  grant_a: LeaseGrant,
  grant_b: LeaseGrant,
  client: Rc<KvRpcClient<PlatDriver, Store>>,
  srv_tasks: Vec<JoinHandle<()>>,
}

impl Drop for TwoRemoteRig {
  fn drop(&mut self) {
    for task in self.srv_tasks.drain(..) {
      task.abort();
    }
  }
}

async fn setup_two_remote_rig(tag: &str) -> TestResult<TwoRemoteRig> {
  let dir = TempDir(next_test_dir(tag));
  let now = Rc::new(Cell::new(10_000));
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let obj = BarrierObjStore::default();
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
  let mgr3 = make_shard_mgr(&dir.0, 3, obj.clone(), Rc::clone(&now)).await;
  let mut lc2: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr2), drv(2)?);
  let mut lc3: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr3), drv(3)?);
  let grant_a = lc2.acquire(SHARD_A).await?;
  let grant_b = lc3.acquire(SHARD_B).await?;
  install_test_roster(&mgr2, SHARD_A, grant_a.epoch, &[1, 2, 3]).await;
  install_test_roster(&mgr3, SHARD_B, grant_b.epoch, &[1, 2, 3]).await;

  let bind = |id| {
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, id)).with_mode(PlainMode::Crc32c),
    )
  };
  let ep2 = bind(2)?;
  let addr2 = ep2.local_addr()?;
  let ep3 = bind(3)?;
  let addr3 = ep3.local_addr()?;

  let mut topo = TopoView::default();
  for (id, addr) in [
    (NodeId(1), loopback()),
    (NodeId(2), addr2),
    (NodeId(3), addr3),
  ] {
    topo.join_member(
      id,
      1,
      single_endpoint_set(addr, NetClass::Private, PlaneMask::ALL)?,
      NodeRoleMask::DATA,
      DeadlineMs(id.0),
    )?;
    topo.activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))?;
  }
  for grant in [grant_a, grant_b] {
    topo.set_shard_override_at_ver(
      grant.shard,
      OwnerOverride {
        owner: grant.owner,
        epoch: grant.epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      topo.ver(),
    )?;
  }

  let srv2 = KvRpcServer::new(
    ep2,
    ShardKvStore::with_clock(Rc::clone(&mgr2), Rc::clone(&clock), Rc::clone(&now)),
  );
  let srv3 = KvRpcServer::new(
    ep3,
    ShardKvStore::with_clock(Rc::clone(&mgr3), Rc::clone(&clock), Rc::clone(&now)),
  );
  let srv_tasks = vec![
    spawn_local(async move {
      let _ = srv2.serve().await;
    }),
    spawn_local(async move {
      let _ = srv3.serve().await;
    }),
  ];

  let store1 = ShardKvStore::with_clock(Rc::clone(&mgr1), Rc::clone(&clock), Rc::clone(&now));
  let client = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 2, topo)?,
    store1,
    Duration::from_secs(2),
    2,
  ));
  let cli_ep = bind(1)?;
  client.add_peer(NodeId(2), RpcClient::new(cli_ep.connect(addr2).await?));
  client.add_peer(NodeId(3), RpcClient::new(cli_ep.connect(addr3).await?));

  Ok(TwoRemoteRig {
    _dir: dir,
    now,
    clock,
    obj,
    mgr2,
    mgr3,
    grant_a,
    grant_b,
    client,
    srv_tasks,
  })
}

fn find_keys(
  client: &KvRpcClient<PlatDriver, Store>,
  prefix: u8,
  shard: ShardId,
  cnt: usize,
  now_ms: u64,
) -> Result<Vec<Vec<u8>>, Box<dyn Error>> {
  let mut out = Vec::with_capacity(cnt);
  for i in 0..=u8::MAX {
    let key = vec![prefix, i];
    if client
      .route_key(&key, now_ms)
      .is_ok_and(|target| target.shard == shard)
    {
      out.push(key);
      if out.len() == cnt {
        return Ok(out);
      }
    }
  }
  Err(format!("missing {cnt} keys for {shard}").into())
}

fn cov_member(node_id: u64) -> CoverageMember {
  CoverageMember {
    node_id: NodeId(node_id),
    core_id: 0,
    keyspace_id: 0,
  }
}

fn safe_report(node_id: u64, epoch: Epoch, ts: HlcTs, now_ms: u64) -> MemberSafeReport {
  MemberSafeReport {
    member: cov_member(node_id),
    owner_epoch: epoch,
    coverage_ver: 1,
    oldest_active_ts: None,
    safe_upper_ts: ts,
    observed_at_ms: now_ms,
    ttl_ms: 5_000,
  }
}

#[hio::test]
async fn concurrent_batch_get_scan_release_and_cached_guard_skip() -> TestResult {
  let rig = setup_two_remote_rig("conc-lease").await?;
  let coord = ClusterTxnCoord::new(
    Rc::clone(&rig.client),
    Rc::clone(&rig.clock),
    Rc::clone(&rig.now),
  )
  .with_coverage_member(KvCoverageMember {
    node_id: 1,
    core_id: 0,
    keyspace_id: 0,
  });

  let keys_a = find_keys(&rig.client, b'a', SHARD_A, 3, rig.now.get())?;
  let keys_b = find_keys(&rig.client, b'b', SHARD_B, 3, rig.now.get())?;
  for k in keys_a.iter().chain(keys_b.iter()) {
    rig
      .client
      .put(k.clone(), b"v1".to_vec(), rig.now.get())
      .await?;
  }
  let snap1 = rig.clock.now()?;
  rig.now.set(rig.now.get() + 20);
  for k in keys_a.iter().chain(keys_b.iter()) {
    rig
      .client
      .put(k.clone(), b"v2".to_vec(), rig.now.get())
      .await?;
  }

  // Two unregistered shards must register concurrently (barrier=2 would deadlock if serial).
  rig.obj.reset_ceiling_puts();
  rig.obj.arm_barrier(2);
  let mut reader = coord.open_reader(snap1, READER_TTL_MS)?;
  let refs: Vec<&[u8]> = keys_a
    .iter()
    .chain(keys_b.iter())
    .map(Vec::as_slice)
    .collect();
  let rpc_before = rig.client.remote_rpc_cnt();
  let got = reader.batch_get(&refs, None).await?;
  assert_eq!(got, vec![Some(b"v1".to_vec()); 6]);
  assert_eq!(rig.obj.state.ceiling_puts.get(), 2);
  assert_eq!(rig.client.remote_rpc_cnt() - rpc_before, 4);

  // Subsequent leased reads within `reserved` hit `try_reserve_read_cached` with zero ceiling puts.
  assert_eq!(reader.get(&keys_a[0], None).await?, Some(b"v1".to_vec()));
  assert_eq!(
    reader.batch_get(&refs, None).await?,
    vec![Some(b"v1".to_vec()); 6]
  );
  let (page, has_more) = reader
    .scan_page(&KeyRange::forward(b"", b"", 16), None)
    .await?;
  assert!(!has_more);
  assert_eq!(page.len(), 6);
  assert_eq!(rig.obj.state.ceiling_puts.get(), 2);
  assert_eq!(
    rig.mgr2.read_guard_state(SHARD_A, rig.grant_a.epoch),
    Some(ReadGuardState::Ready)
  );
  assert_eq!(
    rig.mgr3.read_guard_state(SHARD_B, rig.grant_b.epoch),
    Some(ReadGuardState::Ready)
  );

  let rel_before = rig.client.remote_rpc_cnt();
  reader.release().await?;
  assert_eq!(rig.client.remote_rpc_cnt() - rel_before, 2);

  // Fresh `scan_page` at a timestamp above `reserved` also registers both shards concurrently.
  rig.now.set(rig.now.get() + READ_RESERVE_MS + 10);
  let snap2 = rig.clock.now()?;
  rig.obj.reset_ceiling_puts();
  rig.obj.arm_barrier(2);
  let mut scan_reader = coord.open_reader(snap2, READER_TTL_MS)?;
  let (page2, more2) = scan_reader
    .scan_page(&KeyRange::forward(b"", b"", 16), None)
    .await?;
  assert!(!more2);
  assert_eq!(page2.len(), 6);
  assert_eq!(rig.obj.state.ceiling_puts.get(), 2);
  scan_reader.release().await?;
  Ok(())
}

#[hio::test]
async fn partial_batch_registration_failure_releases_registered_lease() -> TestResult {
  let rig = setup_two_remote_rig("partial-rel").await?;
  let coord = ClusterTxnCoord::new(
    Rc::clone(&rig.client),
    Rc::clone(&rig.clock),
    Rc::clone(&rig.now),
  )
  .with_coverage_member(KvCoverageMember {
    node_id: 1,
    core_id: 0,
    keyspace_id: 0,
  });

  let key_a = find_keys(&rig.client, b'a', SHARD_A, 1, rig.now.get())?
    .into_iter()
    .next()
    .ok_or("missing key for shard A")?;
  let key_b = find_keys(&rig.client, b'b', SHARD_B, 1, rig.now.get())?
    .into_iter()
    .next()
    .ok_or("missing key for shard B")?;

  let snap_old = rig.clock.now()?;
  rig.now.set(rig.now.get() + 20);
  rig
    .client
    .put(key_a.clone(), b"v".to_vec(), rig.now.get())
    .await?;
  rig
    .client
    .put(key_b.clone(), b"v".to_vec(), rig.now.get())
    .await?;
  let floor_target = rig.clock.now()?;

  // Advance floor only on SHARD_B above `snap_old` so concurrent registration fails partially.
  let now_ms = rig.now.get();
  let reports_b = [
    safe_report(1, rig.grant_b.epoch, floor_target, now_ms),
    safe_report(2, rig.grant_b.epoch, floor_target, now_ms),
    safe_report(3, rig.grant_b.epoch, floor_target, now_ms),
  ];
  rig
    .mgr3
    .advance_read_floor(SHARD_B, rig.grant_b.epoch, 1, &reports_b)
    .await?;

  let mut reader = coord.open_reader(snap_old, READER_TTL_MS)?;
  let err = reader
    .batch_get(&[key_a.as_slice(), key_b.as_slice()], None)
    .await
    .err()
    .ok_or("expected SnapshotTooOld")?;
  assert_eq!(err, KvRpcErr::SnapshotTooOld);
  assert!(reader.is_invalidated());
  assert!(reader.lease_for(SHARD_A).is_some());

  // Releasing the invalidated reader still cleans up the registered SHARD_A lease.
  reader.release().await?;
  let reports_a = [
    safe_report(1, rig.grant_a.epoch, floor_target, now_ms),
    safe_report(2, rig.grant_a.epoch, floor_target, now_ms),
    safe_report(3, rig.grant_a.epoch, floor_target, now_ms),
  ];
  let proof = rig
    .mgr2
    .advance_read_floor(SHARD_A, rig.grant_a.epoch, 1, &reports_a)
    .await?;
  assert_eq!(proof.floor, floor_target);
  Ok(())
}
