//! Regression tests for UL1_25 failover view preservation, failure atomicity, and latest overflow immunity.

#[path = "support/cluster.rs"]
mod cluster;
#[path = "support/dir.rs"]
mod dir;
#[path = "support/net.rs"]
mod net;
#[path = "support/shard.rs"]
mod shard;

use core::cell::Cell;
use std::{error::Error, fs, path::PathBuf, rc::Rc, time::Duration};

use anydb_cache_hybrid::HybridCache;
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KV_WIRE_VERSION, KvCoverageMember, KvLocalStore, KvReaderLease, KvReaderRegReq,
  KvReaderReleaseReq, KvReaderRenewReq, KvRpcClient, KvRpcErr, KvRpcServer, KvScanReq,
  KvTxnGetLeasedReq, KvTxnScanLeasedReq, ShardKvStore,
};
use anydb_kv_shard::{
  CoverageMember, CoverageRoster, MemberSafeReport, ShardLeaseClient, ShardMgr,
};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseGrant, LeaseSpi, NodeRoleMask};
use anydb_spi_kv::KeyRange;
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{RpcClient, decode_msg, encode_msg};
use hlc_clock::{HlcClock, HlcTs};
use net::loopback;
use shard::make_shard_mgr;

const LOCAL_SHARD: ShardId = ShardId(0);
const REMOTE_SHARD: ShardId = ShardId(1);
const READER_TTL_MS: u64 = 400;

type Store = ShardKvStore<MemObjStore, PlatDriver, SharedWallClock>;
type LeaseCli = ShardLeaseClient<MemObjStore, PlatDriver, HybridCache<PlatDriver>, AutoPumpDriver>;

struct FailoverEnv {
  dir: PathBuf,
  now: Rc<Cell<u64>>,
  clock: Rc<HlcClock<SharedWallClock>>,
  topo: TopoView,
  mgr1: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  mgr2: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  mgr3: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  lc2: LeaseCli,
  lc3: LeaseCli,
  client: Rc<KvRpcClient<PlatDriver, Store>>,
  task2: Option<JoinHandle<()>>,
  task3: Option<JoinHandle<()>>,
}

impl Drop for FailoverEnv {
  fn drop(&mut self) {
    if let Some(t) = self.task2.take() {
      t.abort();
    }
    if let Some(t) = self.task3.take() {
      t.abort();
    }
    let _ = fs::remove_dir_all(&self.dir);
  }
}

fn cov_member(node: u64) -> CoverageMember {
  CoverageMember {
    node_id: NodeId(node),
    core_id: 0,
    keyspace_id: 0,
  }
}

fn rpc_member(node: u64) -> KvCoverageMember {
  KvCoverageMember {
    node_id: node,
    core_id: 0,
    keyspace_id: 0,
  }
}

fn safe_report(
  member: CoverageMember,
  epoch: Epoch,
  coverage_ver: u64,
  safe_ts: HlcTs,
  observed_at_ms: u64,
) -> MemberSafeReport {
  MemberSafeReport {
    member,
    owner_epoch: epoch,
    coverage_ver,
    oldest_active_ts: None,
    safe_upper_ts: safe_ts,
    observed_at_ms,
    ttl_ms: 2_000,
  }
}

async fn setup_three_node_env(tag: &str) -> Result<FailoverEnv, Box<dyn Error>> {
  let dir = next_test_dir(tag);
  let now = Rc::new(Cell::new(10_000));
  let obj = MemObjStore::new();
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let drv = |id| AutoPumpDriver {
    cluster: cluster.clone(),
    inner: cluster.driver(NodeId(id)).expect("consensus peer"),
  };
  let mgr1 = Box::pin(make_shard_mgr(&dir, 1, obj.clone(), Rc::clone(&now))).await;
  let mgr2 = Box::pin(make_shard_mgr(&dir, 2, obj.clone(), Rc::clone(&now))).await;
  let mgr3 = Box::pin(make_shard_mgr(&dir, 3, obj.clone(), Rc::clone(&now))).await;
  let mut lc1: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr1), drv(1));
  let mut lc2: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr2), drv(2));
  let lc3: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr3), drv(3));
  let grant1 = Box::pin(lc1.acquire(LOCAL_SHARD)).await?;
  let grant2 = Box::pin(lc2.acquire(REMOTE_SHARD)).await?;

  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2), NodeId(3)] {
    topo.join_member(
      id,
      1,
      single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL)?,
      NodeRoleMask::DATA,
      DeadlineMs(id.0),
    )?;
    topo.activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))?;
  }
  for grant in [grant1, grant2] {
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
  let srv2 = KvRpcServer::new(
    ep2,
    ShardKvStore::with_clock(Rc::clone(&mgr2), Rc::clone(&clock), Rc::clone(&now)),
  );
  let task2 = spawn_local(Box::pin(async move {
    let _ = Box::pin(srv2.serve()).await;
  }));

  let ep3 = bind(3)?;
  let addr3 = ep3.local_addr()?;
  let srv3 = KvRpcServer::new(
    ep3,
    ShardKvStore::with_clock(Rc::clone(&mgr3), Rc::clone(&clock), Rc::clone(&now)),
  );
  let task3 = spawn_local(Box::pin(async move {
    let _ = Box::pin(srv3.serve()).await;
  }));

  let ep1 = bind(1)?;
  let store1 = ShardKvStore::with_clock(Rc::clone(&mgr1), Rc::clone(&clock), Rc::clone(&now));
  let client = Rc::new(
    KvRpcClient::new(
      ClusterRouter::new(NodeId(1), 2, topo.clone())?,
      store1,
      Duration::from_secs(2),
      2,
    )
    .with_topo_refresh_queue(),
  );
  client.add_peer(
    NodeId(2),
    RpcClient::new(Box::pin(ep1.connect(addr2)).await?),
  );
  client.add_peer(
    NodeId(3),
    RpcClient::new(Box::pin(ep1.connect(addr3)).await?),
  );

  Ok(FailoverEnv {
    dir,
    now,
    clock,
    topo,
    mgr1,
    mgr2,
    mgr3,
    lc2,
    lc3,
    client,
    task2: Some(task2),
    task3: Some(task3),
  })
}

fn find_key(
  client: &KvRpcClient<PlatDriver, Store>,
  prefix: u8,
  shard: ShardId,
  now_ms: u64,
) -> Vec<u8> {
  (0..=u8::MAX)
    .map(|i| vec![prefix, i])
    .find(|k| {
      client
        .route_key(k, now_ms)
        .is_ok_and(|route| route.shard == shard)
    })
    .expect("routable shard key")
}

/// Pins the test body so debug builds keep poll frames within the default 2 MiB stack.
async fn run_failover_preserves_valid_view_and_rejects_invalidated_bound_reader()
-> Result<(), Box<dyn Error>> {
  let mut env = Box::pin(setup_three_node_env("ul1-25-failover")).await?;
  let coord = ClusterTxnCoord::new(
    Rc::clone(&env.client),
    Rc::clone(&env.clock),
    Rc::clone(&env.now),
  )
  .with_coverage_member(rpc_member(1));

  let k_left = find_key(&env.client, b'a', LOCAL_SHARD, env.now.get());
  let k_mid = find_key(&env.client, b'm', REMOTE_SHARD, env.now.get());
  let k_right = find_key(&env.client, b'z', LOCAL_SHARD, env.now.get());
  for k in [&k_left, &k_mid, &k_right] {
    Box::pin(env.client.put(k.clone(), b"old".to_vec(), env.now.get())).await?;
  }
  let snap = env.clock.now()?;
  env.now.set(env.now.get() + 20);
  for k in [&k_left, &k_mid, &k_right] {
    Box::pin(env.client.put(k.clone(), b"new".to_vec(), env.now.get())).await?;
  }
  let newer = env.clock.now()?;

  let grant1 = env.mgr1.lease(LOCAL_SHARD).expect("node1 lease");
  let roster1 = CoverageRoster {
    coverage_ver: 1,
    member_li: vec![cov_member(1)],
  };
  Box::pin(
    env
      .mgr1
      .set_coverage_roster(LOCAL_SHARD, grant1.epoch, roster1),
  )
  .await?;
  let grant2 = env.mgr2.lease(REMOTE_SHARD).expect("node2 lease");
  let roster2 = CoverageRoster {
    coverage_ver: 1,
    member_li: vec![cov_member(1), cov_member(2)],
  };
  Box::pin(
    env
      .mgr2
      .set_coverage_roster(REMOTE_SHARD, grant2.epoch, roster2),
  )
  .await?;
  let now0 = env.now.get();
  Box::pin(env.mgr2.advance_read_floor(
    REMOTE_SHARD,
    grant2.epoch,
    1,
    &[
      safe_report(cov_member(1), grant2.epoch, 1, snap, now0),
      safe_report(cov_member(2), grant2.epoch, 1, snap, now0),
    ],
  ))
  .await?;

  // Case A: Bound SnapshotReader/LeasedScanCursor on Node 2 fails completely if Node 2 -> Node 3.
  let mut bound_reader = coord.open_reader(snap, READER_TTL_MS)?;
  let mut bound_cur =
    bound_reader.scan_cursor(KeyRange::forward(Vec::new(), Vec::new(), 1), None)?;
  let (p1, more1) = Box::pin(bound_cur.next_page()).await?;
  assert!(more1);
  assert_eq!(p1[0].key, k_left);
  assert_eq!(p1[0].val, b"old");

  // Failover REMOTE_SHARD from Node 2 -> Node 3 while floor == snap (protection still valid for unbound reads).
  Box::pin(env.lc2.revoke(LeaseGrant {
    shard: grant2.shard_id,
    owner: grant2.owner,
    epoch: grant2.epoch,
    expire_ms: DeadlineMs(grant2.expire_ms),
  }))
  .await?;
  let grant3 = Box::pin(env.lc3.acquire(REMOTE_SHARD)).await?;
  assert!(grant3.epoch > grant2.epoch);
  let delta = env.topo.set_shard_override_at_ver(
    REMOTE_SHARD,
    OwnerOverride {
      owner: NodeId(3),
      epoch: grant3.epoch,
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    env.topo.ver(),
  )?;
  env.client.apply_delta(&delta)?;

  // Bound cursor cannot silently cross epochs after binding page 1.
  assert_eq!(
    Box::pin(bound_cur.next_page()).await.unwrap_err(),
    KvRpcErr::SnapshotTooOld
  );
  drop(bound_cur);
  assert!(bound_reader.is_invalidated());

  // Unbound / retried two-shard reads preserve the original view at snap on Node 3.
  assert_eq!(
    Box::pin(coord.get_at(&k_mid, snap)).await?,
    Some(b"old".to_vec())
  );
  assert_eq!(
    Box::pin(coord.batch_get_at(&[&k_left, &k_mid, &k_right], snap, None)).await?,
    vec![
      Some(b"old".to_vec()),
      Some(b"old".to_vec()),
      Some(b"old".to_vec()),
    ]
  );
  for reverse in [false, true] {
    let range = KeyRange {
      reverse,
      ..KeyRange::forward(Vec::new(), Vec::new(), 3)
    };
    let (page, more) = Box::pin(coord.scan_page(&range, snap, None)).await?;
    assert!(!more);
    assert_eq!(page.len(), 3);
    assert!(page.iter().any(|p| p.key == k_mid && p.val == b"old"));
  }

  // Case B: Advance floor on Node 3 above snap, then failover back to Node 2 WITHOUT updating
  // client router so retry hits topo_refresh -> Node 2 inherits floor > snap and rejects whole batch/scan.
  let roster3 = CoverageRoster {
    coverage_ver: 2,
    member_li: vec![cov_member(1), cov_member(3)],
  };
  Box::pin(
    env
      .mgr3
      .set_coverage_roster(REMOTE_SHARD, grant3.epoch, roster3),
  )
  .await?;
  let now3 = env.now.get();
  Box::pin(env.mgr3.advance_read_floor(
    REMOTE_SHARD,
    grant3.epoch,
    2,
    &[
      safe_report(cov_member(1), grant3.epoch, 2, newer, now3),
      safe_report(cov_member(3), grant3.epoch, 2, newer, now3),
    ],
  ))
  .await?;
  Box::pin(env.lc3.revoke(grant3)).await?;
  let grant2_re = Box::pin(env.lc2.acquire(REMOTE_SHARD)).await?;
  let delta_back = env.topo.set_shard_override_at_ver(
    REMOTE_SHARD,
    OwnerOverride {
      owner: NodeId(2),
      epoch: grant2_re.epoch,
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    env.topo.ver(),
  )?;

  let cli_refresh = Rc::clone(&env.client);
  let snap_topo = env.topo.clone();
  let refresh_task = spawn_local(Box::pin(async move {
    while let Some((req_id, _shard)) = cli_refresh.next_topo_refresh().await {
      cli_refresh.finish_topo_refresh_deltas(req_id, vec![delta_back.clone()]);
      let _ = &snap_topo;
    }
  }));

  // Entire two-shard batch & directional scans fail with SnapshotTooOld (zero partial success).
  assert_eq!(
    Box::pin(coord.batch_get_at(&[&k_left, &k_mid, &k_right], snap, None))
      .await
      .unwrap_err(),
    KvRpcErr::SnapshotTooOld
  );
  for reverse in [false, true] {
    let range = KeyRange {
      reverse,
      ..KeyRange::forward(Vec::new(), Vec::new(), 3)
    };
    assert_eq!(
      Box::pin(coord.scan_page(&range, snap, None))
        .await
        .unwrap_err(),
      KvRpcErr::SnapshotTooOld
    );
  }
  refresh_task.abort();
  env.client.close_topo_refresh();
  Ok(())
}

#[hio::test]
async fn ul1_25_failover_preserves_valid_view_and_rejects_invalidated_bound_reader()
-> Result<(), Box<dyn Error>> {
  Box::pin(run_failover_preserves_valid_view_and_rejects_invalidated_bound_reader()).await
}

async fn run_latest_reads_are_immune_to_historical_timestamp_overflow() -> Result<(), Box<dyn Error>>
{
  let env = Box::pin(setup_three_node_env("ul1-25-latest")).await?;
  let coord = ClusterTxnCoord::new(
    Rc::clone(&env.client),
    Rc::clone(&env.clock),
    Rc::clone(&env.now),
  );
  let k_left = find_key(&env.client, b'a', LOCAL_SHARD, env.now.get());
  let k_mid = find_key(&env.client, b'm', REMOTE_SHARD, env.now.get());
  Box::pin(
    env
      .client
      .put(k_left.clone(), b"latest_left".to_vec(), env.now.get()),
  )
  .await?;
  Box::pin(
    env
      .client
      .put(k_mid.clone(), b"latest_mid".to_vec(), env.now.get()),
  )
  .await?;

  // Attempt historical reads near u64::MAX (triggering reserve_read / drift failure).
  let grant2 = env.mgr2.lease(REMOTE_SHARD).expect("node2 lease");
  Box::pin(env.mgr2.set_coverage_roster(
    REMOTE_SHARD,
    grant2.epoch,
    CoverageRoster {
      coverage_ver: 1,
      member_li: vec![cov_member(1), cov_member(2)],
    },
  ))
  .await?;
  let store2 = ShardKvStore::with_clock(
    Rc::clone(&env.mgr2),
    Rc::new(HlcClock::new(
      SharedWallClock(Rc::new(Cell::new(u64::MAX - 2))),
      500,
    )?),
    Rc::clone(&env.now),
  );
  let overflow_ts = HlcTs::new(u64::MAX - 2, 0);
  let reg_err = Box::pin(store2.reader_register(
    REMOTE_SHARD,
    Some(grant2.epoch),
    KvReaderRegReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: REMOTE_SHARD.0,
      epoch: Some(grant2.epoch.0),
      reader_id: 99,
      member: rpc_member(1),
      read_ms: overflow_ts.physical_ms,
      read_log: overflow_ts.logical,
      ttl_ms: READER_TTL_MS,
    },
  ))
  .await
  .unwrap_err();
  assert!(matches!(reg_err, KvRpcErr::Internal(_)));
  assert!(matches!(
    Box::pin(coord.get_at(&k_mid, overflow_ts)).await,
    Err(KvRpcErr::Internal(_))
  ));

  // Latest-value reads (client.get/scan, store.get/scan, and LATEST coord reads) remain unaffected.
  assert_eq!(
    Box::pin(env.client.get(&k_mid, env.now.get())).await?,
    Some(b"latest_mid".to_vec())
  );
  for reverse in [false, true] {
    let items = Box::pin(env.client.scan(&k_mid, b"n", reverse, 4, env.now.get())).await?;
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].val, b"latest_mid");

    let store_items = Box::pin(store2.scan(
      REMOTE_SHARD,
      Some(grant2.epoch),
      &KvScanReq {
        shard_id: REMOTE_SHARD.0,
        epoch: Some(grant2.epoch.0),
        start: k_mid.clone(),
        end: b"n".to_vec(),
        reverse,
        limit: 4,
      },
    ))
    .await?;
    assert_eq!(store_items.len(), 1);
    assert_eq!(store_items[0].val, b"latest_mid");
  }
  assert_eq!(
    Box::pin(store2.get(REMOTE_SHARD, Some(grant2.epoch), &k_mid)).await?,
    Some(b"latest_mid".to_vec())
  );

  let latest_ts = HlcTs::new(u64::MAX, u32::MAX);
  assert_eq!(
    Box::pin(coord.get_at(&k_mid, latest_ts)).await?,
    Some(b"latest_mid".to_vec())
  );
  assert_eq!(
    Box::pin(coord.batch_get_at(&[&k_left, &k_mid], latest_ts, None)).await?,
    vec![Some(b"latest_left".to_vec()), Some(b"latest_mid".to_vec())]
  );
  let mut latest_reader = coord.open_reader(latest_ts, 0)?;
  let mut latest_cur =
    latest_reader.scan_cursor(KeyRange::forward(Vec::new(), Vec::new(), 1), None)?;
  let (p1, more1) = Box::pin(latest_cur.next_page()).await?;
  assert!(more1);
  assert_eq!(p1[0].val, b"latest_left");
  let (p2, more2) = Box::pin(latest_cur.next_page()).await?;
  assert!(!more2);
  assert_eq!(p2[0].val, b"latest_mid");
  drop(latest_cur);
  Box::pin(latest_reader.release()).await?;
  Ok(())
}

#[hio::test]
async fn ul1_25_latest_reads_are_immune_to_historical_timestamp_overflow()
-> Result<(), Box<dyn Error>> {
  Box::pin(run_latest_reads_are_immune_to_historical_timestamp_overflow()).await
}

#[test]
fn ul1_25_reader_wire_roundtrip_and_default_unsupported() {
  let lease = KvReaderLease {
    shard_id: 7,
    epoch: 3,
    coverage_ver: 2,
    reader_id: 42,
    token: 99,
    member: rpc_member(1),
    read_ms: 1_000,
    read_log: 5,
    expire_ms: 1_400,
  };
  let reg = KvReaderRegReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: 7,
    epoch: Some(3),
    reader_id: 42,
    member: rpc_member(1),
    read_ms: 1_000,
    read_log: 5,
    ttl_ms: 400,
  };
  let renew = KvReaderRenewReq {
    wire_ver: KV_WIRE_VERSION,
    lease,
    ttl_ms: 500,
  };
  let release = KvReaderReleaseReq {
    wire_ver: KV_WIRE_VERSION,
    lease,
  };
  let get_req = KvTxnGetLeasedReq {
    wire_ver: KV_WIRE_VERSION,
    lease,
    key: b"k".to_vec(),
  };
  let scan_req = KvTxnScanLeasedReq {
    wire_ver: KV_WIRE_VERSION,
    lease,
    start: b"a".to_vec(),
    end: b"z".to_vec(),
    reverse: true,
    key_only: false,
    limit: 10,
  };
  assert_eq!(
    decode_msg::<KvReaderRegReq>(&encode_msg(&reg).unwrap()).unwrap(),
    reg
  );
  assert_eq!(
    decode_msg::<KvReaderRenewReq>(&encode_msg(&renew).unwrap()).unwrap(),
    renew
  );
  assert_eq!(
    decode_msg::<KvReaderReleaseReq>(&encode_msg(&release).unwrap()).unwrap(),
    release
  );
  assert_eq!(
    decode_msg::<KvTxnGetLeasedReq>(&encode_msg(&get_req).unwrap()).unwrap(),
    get_req
  );
  assert_eq!(
    decode_msg::<KvTxnScanLeasedReq>(&encode_msg(&scan_req).unwrap()).unwrap(),
    scan_req
  );
}
