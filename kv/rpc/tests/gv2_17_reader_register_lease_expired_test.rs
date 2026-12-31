//! Regression tests ensuring `ShardErr::LeaseExpired` during `M_READER_REGISTER`
//! (`reserve_read` / `validate_read`) maps to retryable `Unavailable` (same-epoch renewal)
//! or `StaleEpoch` (epoch rotation) instead of terminal `SnapshotTooOld`.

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
  KV_WIRE_VERSION, KvCoverageMember, KvLocalStore, KvReaderRegReq, KvRpcClient, KvRpcErr,
  KvRpcServer, KvTxnBatchGetLeasedReq, KvTxnBatchGetReq, KvTxnGetLeasedReq, KvTxnScanLeasedReq,
  ShardKvStore,
};
use anydb_kv_shard::{ShardLeaseClient, ShardMgr};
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
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{CallBudget, RpcClient};
use hlc_clock::HlcClock;
use net::loopback;
use roster::install_test_roster;
use shard::make_shard_mgr;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Store = ShardKvStore<GatedObjStore, PlatDriver, SharedWallClock>;
type LeaseCli =
  ShardLeaseClient<GatedObjStore, PlatDriver, HybridCache<PlatDriver>, AutoPumpDriver>;

const LOCAL_SHARD: ShardId = ShardId(0);
const REMOTE_SHARD: ShardId = ShardId(1);
const READER_TTL_MS: u64 = 5_000;

struct TempDir(PathBuf);

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[derive(Default)]
struct GuardGateState {
  pause_next_ceiling: Cell<bool>,
  ceiling_entered: Cell<bool>,
  ceiling_released: Cell<bool>,
  entered_waker: RefCell<Option<Waker>>,
  release_waker: RefCell<Option<Waker>>,
}

#[derive(Clone, Default)]
struct GatedObjStore {
  inner: MemObjStore,
  gate: Rc<GuardGateState>,
}

impl GatedObjStore {
  fn arm_next_ceiling_pause(&self) {
    self.gate.ceiling_entered.set(false);
    self.gate.ceiling_released.set(false);
    self.gate.pause_next_ceiling.set(true);
  }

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
    if key.as_str().ends_with("/read.guard")
      && !matches!(cond.match_cond, PutMatch::IfAbsent)
      && self.gate.pause_next_ceiling.replace(false)
    {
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
  mgr_now: Rc<Cell<u64>>,
  store_now: Rc<Cell<u64>>,
  clock: Rc<HlcClock<SharedWallClock>>,
  obj: GatedObjStore,
  topo: TopoView,
  mgr2: Rc<ShardMgr<GatedObjStore, PlatDriver>>,
  lc2: LeaseCli,
  grant2: LeaseGrant,
  store2: Store,
  client: Rc<KvRpcClient<PlatDriver, Store>>,
  srv_task: Option<JoinHandle<()>>,
}

impl Drop for TestRig {
  fn drop(&mut self) {
    self.client.close_topo_refresh();
    if let Some(task) = self.srv_task.take() {
      task.abort();
    }
  }
}

fn rpc_member(node: u64) -> KvCoverageMember {
  KvCoverageMember {
    node_id: node,
    core_id: 0,
    keyspace_id: 0,
  }
}

fn find_key(
  client: &KvRpcClient<PlatDriver, Store>,
  prefix: u8,
  shard: ShardId,
  now_ms: u64,
) -> TestResult<Vec<u8>> {
  (0..=u8::MAX)
    .map(|i| vec![prefix, i])
    .find(|k| {
      client
        .route_key(k, now_ms)
        .is_ok_and(|route| route.shard == shard)
    })
    .ok_or_else(|| format!("missing routable key for shard {}", shard.0).into())
}

async fn setup_rig(tag: &str) -> TestResult<TestRig> {
  let dir = TempDir(next_test_dir(tag));
  let mgr_now = Rc::new(Cell::new(10_000));
  let store_now = Rc::new(Cell::new(10_000));
  let obj = GatedObjStore::default();
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&store_now)), 500)?);
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let drv = |id| -> TestResult<AutoPumpDriver> {
    let inner = cluster
      .driver(NodeId(id))
      .ok_or_else(|| format!("missing consensus peer {id}"))?;
    Ok(AutoPumpDriver {
      cluster: cluster.clone(),
      inner,
    })
  };

  let mgr1 = make_shard_mgr(&dir.0, 1, obj.clone(), Rc::clone(&store_now)).await;
  let mgr2 = make_shard_mgr(&dir.0, 2, obj.clone(), Rc::clone(&mgr_now)).await;
  let mut lc1: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr1), drv(1)?);
  let mut lc2: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr2), drv(2)?);
  let grant1 = lc1.acquire(LOCAL_SHARD).await?;
  let grant2 = lc2.acquire(REMOTE_SHARD).await?;
  install_test_roster(&mgr1, LOCAL_SHARD, grant1.epoch, &[1, 2]).await;
  install_test_roster(&mgr2, REMOTE_SHARD, grant2.epoch, &[1, 2]).await;

  let mut topo = TopoView::default();
  for grant in [grant1, grant2] {
    topo.join_member(
      grant.owner,
      1,
      single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL)?,
      NodeRoleMask::DATA,
      DeadlineMs(grant.owner.0),
    )?;
    topo.activate_member(
      grant.owner,
      1,
      NodeRoleMask::DATA,
      DeadlineMs(grant.owner.0 + 10),
    )?;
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

  let bind = |id| {
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, id)).with_mode(PlainMode::Crc32c),
    )
  };
  let ep2 = bind(2)?;
  let addr2 = ep2.local_addr()?;
  let store2 = ShardKvStore::with_clock(Rc::clone(&mgr2), Rc::clone(&clock), Rc::clone(&store_now));
  let srv2 = KvRpcServer::new(ep2, store2.clone());
  let srv_task = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let ep_cli = bind(1)?;
  let store1 = ShardKvStore::with_clock(Rc::clone(&mgr1), Rc::clone(&clock), Rc::clone(&store_now));
  let client = Rc::new(
    KvRpcClient::new(
      ClusterRouter::new(NodeId(1), 2, topo.clone())?,
      store1,
      Duration::from_secs(5),
      4,
    )
    .with_topo_refresh_queue(),
  );
  client.add_peer(NodeId(2), RpcClient::new(ep_cli.connect(addr2).await?));

  Ok(TestRig {
    _dir: dir,
    mgr_now,
    store_now,
    clock,
    obj,
    topo,
    mgr2,
    lc2,
    grant2,
    store2,
    client,
    srv_task: Some(srv_task),
  })
}

#[hio::test]
async fn reader_register_lease_expired_during_reserve_read_maps_to_unavailable_and_stale_epoch()
-> TestResult {
  let mut rig = Box::pin(setup_rig("gv2-17-register-lease-expired")).await?;
  let k_remote = find_key(&rig.client, b'm', REMOTE_SHARD, rig.store_now.get())?;
  rig
    .client
    .put(k_remote.clone(), b"v1".to_vec(), rig.store_now.get())
    .await?;
  let snap1 = rig.clock.now()?;
  rig.store_now.set(10_020);
  rig.mgr_now.set(10_020);
  rig
    .client
    .put(k_remote.clone(), b"v2".to_vec(), rig.store_now.get())
    .await?;

  let mut snapshot_too_old_cnt = 0_usize;

  // Phase A: same-epoch renewal window during `reserve_read` -> `Unavailable`, 0 `SnapshotTooOld`.
  let exp2 = rig
    .mgr2
    .lease(REMOTE_SHARD)
    .ok_or("missing grant2 lease")?
    .expire_ms;
  let reg_req1 = KvReaderRegReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: REMOTE_SHARD.0,
    epoch: Some(rig.grant2.epoch.0),
    reader_id: 301,
    member: rpc_member(1),
    read_ms: snap1.physical_ms,
    read_log: snap1.logical,
    ttl_ms: READER_TTL_MS,
  };
  rig.obj.arm_next_ceiling_pause();
  let store_call1 = rig.store2.clone();
  let grant2_epoch = rig.grant2.epoch;
  let reg_task1 = spawn_local(async move {
    store_call1
      .reader_register(REMOTE_SHARD, Some(grant2_epoch), reg_req1)
      .await
  });
  rig.obj.wait_ceiling_entered().await;
  rig.mgr_now.set(exp2 + 10);
  rig.obj.release_ceiling();

  let err1 = reg_task1
    .await?
    .err()
    .ok_or("expected same-epoch LeaseExpired error")?;
  if matches!(err1, KvRpcErr::SnapshotTooOld) {
    snapshot_too_old_cnt += 1;
  }
  assert!(
    matches!(err1, KvRpcErr::Unavailable(_)),
    "expected Unavailable on same-epoch reserve_read LeaseExpired, got {err1:?}"
  );

  // Renew on the same epoch and verify retrying `reader_register` succeeds and reads `v1`.
  rig.mgr_now.set(10_500);
  rig.store_now.set(10_500);
  let renewed_grant2 = rig.lc2.renew(rig.grant2).await?;
  assert_eq!(renewed_grant2.epoch, rig.grant2.epoch);
  let lease1 = rig
    .store2
    .reader_register(REMOTE_SHARD, Some(rig.grant2.epoch), reg_req1)
    .await?;
  assert_eq!(lease1.epoch, rig.grant2.epoch.0);
  let got1 = rig
    .store2
    .txn_get_leased(
      REMOTE_SHARD,
      Some(rig.grant2.epoch),
      KvTxnGetLeasedReq {
        wire_ver: KV_WIRE_VERSION,
        lease: lease1,
        key: k_remote.clone(),
      },
    )
    .await?;
  assert!(got1.found);
  assert_eq!(got1.val, b"v1");

  // Phase B: epoch rotation during `reserve_read` -> `StaleEpoch`, 0 `SnapshotTooOld`.
  rig.store_now.set(10_600);
  rig.mgr_now.set(10_600);
  let snap2 = rig.clock.now()?;
  rig.store_now.set(10_620);
  rig.mgr_now.set(10_620);
  rig
    .client
    .put(k_remote.clone(), b"v3".to_vec(), rig.store_now.get())
    .await?;

  let reg_req2 = KvReaderRegReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: REMOTE_SHARD.0,
    epoch: Some(rig.grant2.epoch.0),
    reader_id: 302,
    member: rpc_member(1),
    read_ms: snap2.physical_ms,
    read_log: snap2.logical,
    ttl_ms: READER_TTL_MS,
  };
  rig.obj.arm_next_ceiling_pause();
  let store_call2 = rig.store2.clone();
  let reg_task2 = spawn_local(async move {
    store_call2
      .reader_register(REMOTE_SHARD, Some(grant2_epoch), reg_req2)
      .await
  });
  rig.obj.wait_ceiling_entered().await;

  rig.lc2.revoke(renewed_grant2).await?;
  let grant3 = rig.lc2.acquire(REMOTE_SHARD).await?;
  assert!(grant3.epoch > rig.grant2.epoch);
  install_test_roster(&rig.mgr2, REMOTE_SHARD, grant3.epoch, &[1, 2]).await;
  let exp3 = rig
    .mgr2
    .lease(REMOTE_SHARD)
    .ok_or("missing grant3 lease")?
    .expire_ms;
  rig.mgr_now.set(exp3 + 10);
  rig.obj.release_ceiling();

  let err2 = reg_task2
    .await?
    .err()
    .ok_or("expected rotated-epoch LeaseExpired error")?;
  if matches!(err2, KvRpcErr::SnapshotTooOld) {
    snapshot_too_old_cnt += 1;
  }
  assert_eq!(
    err2,
    KvRpcErr::StaleEpoch {
      shard: REMOTE_SHARD,
      expected: grant3.epoch,
      hint_owner: Some(NodeId(2)),
    },
    "expected StaleEpoch on rotated-epoch reserve_read LeaseExpired"
  );
  assert_eq!(snapshot_too_old_cnt, 0);

  // Phase C: `GuardErrCtx::Registered` preserves `SnapshotTooOld` when a registered reader
  // lease expires while `grant3` is held; `GuardErrCtx::Unregistered` maps `LeaseExpired` to `NotHeld`.
  rig.mgr_now.set(10_700);
  rig.store_now.set(10_700);
  let short_lease = rig
    .store2
    .reader_register(
      REMOTE_SHARD,
      Some(grant3.epoch),
      KvReaderRegReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: REMOTE_SHARD.0,
        epoch: Some(grant3.epoch.0),
        reader_id: 303,
        member: rpc_member(1),
        read_ms: snap2.physical_ms,
        read_log: snap2.logical,
        ttl_ms: 50,
      },
    )
    .await?;
  rig.mgr_now.set(10_800);
  rig.store_now.set(10_800);
  assert_eq!(
    rig
      .store2
      .txn_get_leased(
        REMOTE_SHARD,
        Some(grant3.epoch),
        KvTxnGetLeasedReq {
          wire_ver: KV_WIRE_VERSION,
          lease: short_lease,
          key: k_remote.clone(),
        },
      )
      .await,
    Err(KvRpcErr::SnapshotTooOld)
  );
  assert_eq!(
    rig
      .store2
      .txn_batch_get_leased(
        REMOTE_SHARD,
        Some(grant3.epoch),
        KvTxnBatchGetLeasedReq {
          wire_ver: KV_WIRE_VERSION,
          lease: short_lease,
          key_li: vec![k_remote.clone()],
        },
      )
      .await,
    Err(KvRpcErr::SnapshotTooOld)
  );
  assert_eq!(
    rig
      .store2
      .txn_scan_leased(
        REMOTE_SHARD,
        Some(grant3.epoch),
        KvTxnScanLeasedReq {
          wire_ver: KV_WIRE_VERSION,
          lease: short_lease,
          start: Vec::new(),
          end: Vec::new(),
          reverse: false,
          key_only: false,
          limit: 8,
        },
      )
      .await,
    Err(KvRpcErr::SnapshotTooOld)
  );

  rig.mgr_now.set(exp3 + 10);
  rig.store_now.set(exp3 + 10);
  assert_eq!(
    rig
      .store2
      .txn_batch_get(
        REMOTE_SHARD,
        Some(grant3.epoch),
        KvTxnBatchGetReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: REMOTE_SHARD.0,
          epoch: Some(grant3.epoch.0),
          read_ms: u64::MAX,
          read_log: u32::MAX,
          key_li: vec![k_remote],
        },
      )
      .await,
    Err(KvRpcErr::NotHeld(REMOTE_SHARD))
  );
  Ok(())
}

#[hio::test]
async fn rpc_client_reader_register_retries_on_reserve_read_lease_expired() -> TestResult {
  let mut rig = Box::pin(setup_rig("gv2-17-rpc-retry")).await?;
  let k_remote = find_key(&rig.client, b'r', REMOTE_SHARD, rig.store_now.get())?;
  rig
    .client
    .put(k_remote.clone(), b"v1".to_vec(), rig.store_now.get())
    .await?;
  let snap = rig.clock.now()?;
  rig.store_now.set(10_020);
  rig.mgr_now.set(10_020);
  rig
    .client
    .put(k_remote.clone(), b"v2".to_vec(), rig.store_now.get())
    .await?;

  rig.obj.arm_next_ceiling_pause();
  let target = rig.client.route_shard(REMOTE_SHARD, rig.store_now.get())?;
  let budget = CallBudget::from_timeout(Duration::from_secs(5));
  let cli = Rc::clone(&rig.client);
  let now_arg = rig.store_now.get();
  let reg_task = spawn_local(async move {
    cli
      .reader_register_shard_with_budget(
        target,
        KvReaderRegReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: REMOTE_SHARD.0,
          epoch: Some(rig.grant2.epoch.0),
          reader_id: 401,
          member: rpc_member(1),
          read_ms: snap.physical_ms,
          read_log: snap.logical,
          ttl_ms: READER_TTL_MS,
        },
        budget,
        now_arg,
      )
      .await
  });

  rig.obj.wait_ceiling_entered().await;
  rig.lc2.revoke(rig.grant2).await?;
  let grant3 = rig.lc2.acquire(REMOTE_SHARD).await?;
  assert!(grant3.epoch > rig.grant2.epoch);
  install_test_roster(&rig.mgr2, REMOTE_SHARD, grant3.epoch, &[1, 2]).await;
  let exp3 = rig
    .mgr2
    .lease(REMOTE_SHARD)
    .ok_or("missing grant3 lease")?
    .expire_ms;

  let delta3 = rig.topo.set_shard_override_at_ver(
    REMOTE_SHARD,
    OwnerOverride {
      owner: grant3.owner,
      epoch: grant3.epoch,
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    rig.topo.ver(),
  )?;
  let cli_refresh = Rc::clone(&rig.client);
  let mgr_now_restore = Rc::clone(&rig.mgr_now);
  let store_now_val = rig.store_now.get();
  let refresh_task = spawn_local(async move {
    while let Some((req_id, shard)) = cli_refresh.next_topo_refresh().await {
      assert_eq!(shard, REMOTE_SHARD);
      mgr_now_restore.set(store_now_val);
      cli_refresh.finish_topo_refresh_deltas(req_id, vec![delta3.clone()]);
    }
  });

  rig.mgr_now.set(exp3 + 10);
  rig.obj.release_ceiling();

  let lease = reg_task.await??;
  assert_eq!(lease.epoch, grant3.epoch.0);
  refresh_task.abort();

  let next_target = rig.client.route_shard(REMOTE_SHARD, rig.store_now.get())?;
  let got = rig
    .client
    .txn_get_leased_with_budget(
      next_target,
      KvTxnGetLeasedReq {
        wire_ver: KV_WIRE_VERSION,
        lease,
        key: k_remote,
      },
      budget,
    )
    .await?;
  assert!(got.found);
  assert_eq!(got.val, b"v1");
  Ok(())
}
