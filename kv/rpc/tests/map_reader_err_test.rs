//! Regression tests for `ShardKvStore::map_reader_err` and cold-start `M_READER_REGISTER` retries.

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
  future::Future,
  time::Duration,
};
use std::{
  fs,
  io::{Error as StdIoError, ErrorKind},
  path::PathBuf,
  rc::Rc,
};

use anydb_cache_hybrid::HybridCache;
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvCoverageMember, KvLocalStore, KvReaderRegReq, KvRpcClient, KvRpcErr,
  KvRpcServer, ShardKvStore,
};
use anydb_kv_shard::{ReadProtectionKind, ShardErr, ShardLeaseClient};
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
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::{HlcClock, HlcTs};
use net::loopback;
use roster::install_test_roster;
use shard::make_shard_mgr;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type LeaseCli =
  ShardLeaseClient<FaultGuardObjStore, PlatDriver, HybridCache<PlatDriver>, AutoPumpDriver>;

const LOCAL_SHARD: ShardId = ShardId(0);
const REMOTE_SHARD: ShardId = ShardId(1);
const READER_TTL_MS: u64 = 5_000;

struct TempDir(PathBuf);

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[derive(Clone, Default)]
struct FaultGuardObjStore {
  inner: MemObjStore,
  next_guard_put_err: Rc<RefCell<Option<ObjErr>>>,
}

impl FaultGuardObjStore {
  fn arm_guard_put_err(&self, err: ObjErr) {
    *self.next_guard_put_err.borrow_mut() = Some(err);
  }
}

impl ObjStreamStore for FaultGuardObjStore {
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

impl ObjStore for FaultGuardObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().ends_with("/read.guard")
      && !matches!(cond.match_cond, PutMatch::IfAbsent)
      && let Some(err) = self.next_guard_put_err.borrow_mut().take()
    {
      return Err(err);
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

fn rpc_member(node: u64) -> KvCoverageMember {
  KvCoverageMember {
    node_id: node,
    core_id: 0,
    keyspace_id: 0,
  }
}

fn build_topo(grants: &[LeaseGrant]) -> TestResult<TopoView> {
  let mut topo = TopoView::default();
  for &grant in grants {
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
  Ok(topo)
}

#[hio::test]
async fn map_reader_err_classifies_transient_and_terminal_variants() -> TestResult {
  let dir = TempDir(next_test_dir("map-reader-err-matrix"));
  let now = Rc::new(Cell::new(10_000));
  let obj = FaultGuardObjStore::default();
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mgr = make_shard_mgr(&dir.0, 1, obj, Rc::clone(&now)).await;
  let mut lc: LeaseCli = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).ok_or("missing consensus peer")?,
    },
  );
  let grant = lc.acquire(LOCAL_SHARD).await?;
  let store = ShardKvStore::with_clock(Rc::clone(&mgr), clock, Rc::clone(&now));

  // Genuine floor/history rejection and terminal reader-lease lifecycle reasons remain SnapshotTooOld.
  assert_eq!(
    store.map_reader_err(
      LOCAL_SHARD,
      ShardErr::SnapshotTooOld {
        shard: LOCAL_SHARD,
        read_ts: HlcTs::new(100, 0),
        floor: HlcTs::new(200, 0),
      },
    ),
    KvRpcErr::SnapshotTooOld
  );
  for terminal in [
    "reader identity already retired",
    "reader identity already active or retired",
    "reader lease is not active",
    "reader lease no longer active",
    "reader lease superseded, released, or mismatched",
    "unknown or already released reader",
    "coverage member removed from roster",
  ] {
    assert_eq!(
      store.map_reader_err(
        LOCAL_SHARD,
        ShardErr::ReadProtection {
          shard: LOCAL_SHARD,
          kind: ReadProtectionKind::TerminalLease,
          reason: terminal.into(),
        },
      ),
      KvRpcErr::SnapshotTooOld,
      "terminal reason `{terminal}` must map to SnapshotTooOld"
    );
  }

  // Invalid caller inputs, overflow, and metadata corruption stay non-retryable Internal.
  for invalid in [
    "invalid reader registration parameters",
    "reader ttl_ms must be > 0",
    "read ceiling overflow",
    "invalid read record",
    "corrupt object data: expected crc 0x1, actual 0x2",
    "read roster epoch mismatch",
  ] {
    assert!(
      matches!(
        store.map_reader_err(
          LOCAL_SHARD,
          ShardErr::ReadProtection {
            shard: LOCAL_SHARD,
            kind: ReadProtectionKind::Invalid,
            reason: invalid.into(),
          },
        ),
        KvRpcErr::Internal(_)
      ),
      "invalid reason `{invalid}` must map to Internal"
    );
  }

  // Cold-start roster races, in-flight/unconfirmed publications, quorum/prepare/version conflicts,
  // and transient I/O failures map to retryable Unavailable instead of SnapshotTooOld.
  for transient in [
    "missing coverage roster",
    "unregistered coverage member",
    "read roster write in flight (shard=0, epoch=1, phase=install_roster)",
    "unconfirmed read floor",
    "unconfirmed read ceiling (shard=0, epoch=1, phase=publish_ceiling, reason=stale epoch: expected >= 2, actual 1)",
    "quorum unavailable: no majority",
    "unresolved prepare conflict: slot 0",
    "version conflict: expected 1, actual 2",
    "object already exists",
    "rpc peer draining",
    "rpc transport error: reset",
    "rpc transient error: overloaded",
    "object io error: eagain",
    "object operation cancelled",
    "object backend error: lock timeout",
  ] {
    assert!(
      matches!(
        store.map_reader_err(
          LOCAL_SHARD,
          ShardErr::ReadProtection {
            shard: LOCAL_SHARD,
            kind: ReadProtectionKind::Transient,
            reason: transient.into(),
          },
        ),
        KvRpcErr::Unavailable(_)
      ),
      "transient reason `{transient}` must map to Unavailable"
    );
  }

  // Explicit fencing/stale-epoch wrapped in ReadProtection surfaces StaleEpoch when held or NotHeld otherwise.
  assert_eq!(
    store.map_reader_err(
      LOCAL_SHARD,
      ShardErr::ReadProtection {
        shard: LOCAL_SHARD,
        kind: ReadProtectionKind::Fenced,
        reason: "stale epoch: expected >= 3, actual 1".into(),
      },
    ),
    KvRpcErr::StaleEpoch {
      shard: LOCAL_SHARD,
      expected: grant.epoch,
      hint_owner: Some(NodeId(1)),
    }
  );
  assert_eq!(
    store.map_reader_err(
      REMOTE_SHARD,
      ShardErr::ReadProtection {
        shard: REMOTE_SHARD,
        kind: ReadProtectionKind::Fenced,
        reason: "shard fenced by peer".into(),
      },
    ),
    KvRpcErr::NotHeld(REMOTE_SHARD)
  );

  // LeaseExpired maps to SnapshotTooOld only when the shard itself is held, and NotHeld otherwise.
  assert_eq!(
    store.map_reader_err(LOCAL_SHARD, ShardErr::LeaseExpired(LOCAL_SHARD)),
    KvRpcErr::SnapshotTooOld
  );
  assert_eq!(
    store.map_reader_err(REMOTE_SHARD, ShardErr::LeaseExpired(REMOTE_SHARD)),
    KvRpcErr::NotHeld(REMOTE_SHARD)
  );
  Ok(())
}

#[hio::test]
async fn cold_start_missing_roster_retries_and_succeeds() -> TestResult {
  let dir = TempDir(next_test_dir("map-reader-err-cold-start"));
  let now = Rc::new(Cell::new(10_000));
  let obj = FaultGuardObjStore::default();
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let drv = |id| AutoPumpDriver {
    cluster: cluster.clone(),
    inner: cluster.driver(NodeId(id)).expect("consensus peer"),
  };

  let mgr1 = make_shard_mgr(&dir.0, 1, obj.clone(), Rc::clone(&now)).await;
  let mgr2 = make_shard_mgr(&dir.0, 2, obj.clone(), Rc::clone(&now)).await;
  let mut lc1: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr1), drv(1));
  let mut lc2: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr2), drv(2));
  let grant1 = lc1.acquire(LOCAL_SHARD).await?;
  let grant2 = lc2.acquire(REMOTE_SHARD).await?;
  let topo = build_topo(&[grant1, grant2])?;

  let bind = |id| {
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, id)).with_mode(PlainMode::Crc32c),
    )
  };
  let ep2 = bind(2)?;
  let addr2 = ep2.local_addr()?;
  let store2 = ShardKvStore::with_clock(Rc::clone(&mgr2), Rc::clone(&clock), Rc::clone(&now));
  let srv2 = KvRpcServer::new(ep2, store2.clone());
  let srv_task = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let ep_cli = bind(1)?;
  let store1 = ShardKvStore::with_clock(Rc::clone(&mgr1), Rc::clone(&clock), Rc::clone(&now));
  let client = Rc::new(
    KvRpcClient::new(
      ClusterRouter::new(NodeId(1), 2, topo)?,
      store1,
      Duration::from_secs(2),
      3,
    )
    .with_topo_refresh_queue(),
  );
  client.add_peer(NodeId(2), RpcClient::new(ep_cli.connect(addr2).await?));

  // Without coverage roster installed yet, direct registration returns retryable Unavailable.
  let snap_ts = clock.now()?;
  let reg_req = KvReaderRegReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: REMOTE_SHARD.0,
    epoch: Some(grant2.epoch.0),
    reader_id: 41,
    member: rpc_member(1),
    read_ms: snap_ts.physical_ms,
    read_log: snap_ts.logical,
    ttl_ms: READER_TTL_MS,
  };
  let direct_err = store2
    .reader_register(REMOTE_SHARD, Some(grant2.epoch), reg_req)
    .await
    .unwrap_err();
  assert!(
    matches!(direct_err, KvRpcErr::Unavailable(ref msg) if msg.contains("missing coverage roster")),
    "expected Unavailable during cold-start missing roster, got {direct_err:?}"
  );

  // Install the roster concurrently when the client retries after Unavailable.
  let cli_refresh = Rc::clone(&client);
  let mgr2_ref = Rc::clone(&mgr2);
  let refresh_task = spawn_local(async move {
    while let Some((req_id, shard)) = cli_refresh.next_topo_refresh().await {
      assert_eq!(shard, REMOTE_SHARD);
      install_test_roster(&mgr2_ref, REMOTE_SHARD, grant2.epoch, &[1, 2]).await;
      cli_refresh.finish_topo_refresh_deltas(req_id, Vec::new());
    }
  });

  let target = client.route_shard(REMOTE_SHARD, now.get())?;
  let budget = client.call_budget(None)?;
  let lease = client
    .reader_register_shard_with_budget(target, reg_req, budget, now.get())
    .await?;
  assert_eq!(lease.shard_id, REMOTE_SHARD.0);
  assert_eq!(lease.epoch, grant2.epoch.0);

  refresh_task.abort();
  client.close_topo_refresh();
  srv_task.abort();
  Ok(())
}

#[hio::test]
async fn quorum_error_and_expired_shard_lease_on_register_avoid_snapshot_too_old() -> TestResult {
  let dir = TempDir(next_test_dir("map-reader-err-quorum"));
  let now = Rc::new(Cell::new(10_000));
  let obj = FaultGuardObjStore::default();
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let drv = |id| AutoPumpDriver {
    cluster: cluster.clone(),
    inner: cluster.driver(NodeId(id)).expect("consensus peer"),
  };

  let mgr1 = make_shard_mgr(&dir.0, 1, obj.clone(), Rc::clone(&now)).await;
  let mgr2 = make_shard_mgr(&dir.0, 2, obj.clone(), Rc::clone(&now)).await;
  let mut lc1: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr1), drv(1));
  let mut lc2: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr2), drv(2));
  let grant1 = lc1.acquire(LOCAL_SHARD).await?;
  let grant2 = lc2.acquire(REMOTE_SHARD).await?;
  install_test_roster(&mgr2, REMOTE_SHARD, grant2.epoch, &[1, 2]).await;

  let mut topo = build_topo(&[grant1, grant2])?;
  let bind = |id| {
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, id)).with_mode(PlainMode::Crc32c),
    )
  };
  let ep2 = bind(2)?;
  let addr2 = ep2.local_addr()?;
  let store2 = ShardKvStore::with_clock(Rc::clone(&mgr2), Rc::clone(&clock), Rc::clone(&now));
  let srv2 = KvRpcServer::new(ep2, store2.clone());
  let srv_task = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let ep_cli = bind(1)?;
  let store1 = ShardKvStore::with_clock(Rc::clone(&mgr1), Rc::clone(&clock), Rc::clone(&now));
  let client = Rc::new(
    KvRpcClient::new(
      ClusterRouter::new(NodeId(1), 2, topo.clone())?,
      store1,
      Duration::from_secs(2),
      3,
    )
    .with_topo_refresh_queue(),
  );
  client.add_peer(NodeId(2), RpcClient::new(ep_cli.connect(addr2).await?));

  // Inject QuorumUnavailable on the guard ceiling write during M_READER_REGISTER.
  let snap_ts = clock.now()?;
  obj.arm_guard_put_err(ObjErr::QuorumUnavailable("cold start quorum unavailable"));
  let reg_req = KvReaderRegReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: REMOTE_SHARD.0,
    epoch: Some(grant2.epoch.0),
    reader_id: 77,
    member: rpc_member(1),
    read_ms: snap_ts.physical_ms,
    read_log: snap_ts.logical,
    ttl_ms: READER_TTL_MS,
  };
  let err = store2
    .reader_register(REMOTE_SHARD, Some(grant2.epoch), reg_req)
    .await
    .unwrap_err();
  assert!(
    matches!(err, KvRpcErr::Unavailable(ref msg) if msg.contains("quorum unavailable")),
    "expected Unavailable on quorum guard write error, got {err:?}"
  );

  // Subsequent request on the same epoch hits unconfirmed ceiling (`Unavailable`), then recovers
  // via failover to grant3 triggered by topo refresh.
  let cli_refresh = Rc::clone(&client);
  let mgr2_ref = Rc::clone(&mgr2);
  let refresh_task = spawn_local(async move {
    let mut lc2_re = lc2;
    let mut current_grant = grant2;
    while let Some((req_id, shard)) = cli_refresh.next_topo_refresh().await {
      assert_eq!(shard, REMOTE_SHARD);
      lc2_re.revoke(current_grant).await.expect("revoke shard");
      current_grant = lc2_re.acquire(REMOTE_SHARD).await.expect("reacquire shard");
      install_test_roster(&mgr2_ref, REMOTE_SHARD, current_grant.epoch, &[1, 2]).await;
      let delta = topo
        .set_shard_override_at_ver(
          REMOTE_SHARD,
          OwnerOverride {
            owner: current_grant.owner,
            epoch: current_grant.epoch,
            expire_ms: None,
            reason: OverrideReason::Failover,
          },
          topo.ver(),
        )
        .expect("set override");
      cli_refresh.finish_topo_refresh_deltas(req_id, vec![delta]);
    }
  });

  let target = client.route_shard(REMOTE_SHARD, now.get())?;
  let budget = client.call_budget(None)?;
  let lease = client
    .reader_register_shard_with_budget(target, reg_req, budget, now.get())
    .await?;
  assert!(lease.epoch > grant2.epoch.0);

  // Expiring the shard lease itself returns NotHeld on reader_register, never SnapshotTooOld.
  now.set(now.get() + 2_000_000);
  let expired_err = store2
    .reader_register(REMOTE_SHARD, Some(Epoch(lease.epoch)), reg_req)
    .await
    .unwrap_err();
  assert_eq!(expired_err, KvRpcErr::NotHeld(REMOTE_SHARD));

  // Verify ObjErr::Io wrapped in ReadProtection also maps to Unavailable.
  let io_err = ObjErr::Io(Box::new(StdIoError::new(
    ErrorKind::TimedOut,
    "simulated io timeout",
  )));
  assert!(matches!(
    store2.map_reader_err(
      REMOTE_SHARD,
      ShardErr::ReadProtection {
        shard: REMOTE_SHARD,
        kind: ReadProtectionKind::Transient,
        reason: io_err.to_string().into(),
      },
    ),
    KvRpcErr::Unavailable(_)
  ));

  refresh_task.abort();
  client.close_topo_refresh();
  srv_task.abort();
  Ok(())
}
