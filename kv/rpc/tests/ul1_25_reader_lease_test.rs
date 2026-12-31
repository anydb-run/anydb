//! Regression tests for UL1_25 cross-request reader leases and floor admission.

#[path = "support/cluster.rs"]
mod cluster;
#[path = "support/dir.rs"]
mod dir;
#[path = "support/net.rs"]
mod net;
#[path = "support/shard.rs"]
mod shard;

use core::cell::Cell;
use std::{error::Error, fs, net::SocketAddr, path::PathBuf, rc::Rc, time::Duration};

use anydb_cache_hybrid::HybridCache;
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KV_WIRE_VERSION, KvCoverageMember, KvReaderRegReq, KvReaderReleaseReq,
  KvReaderRenewReq, KvRpcClient, KvRpcErr, KvRpcServer, KvTxnGetLeasedReq, KvTxnScanLeasedReq,
  ShardKvStore, map_rpc_to_kv_err,
};
use anydb_kv_shard::{
  CoverageMember, CoverageRoster, MemberSafeReport, ShardErr, ShardLeaseClient, ShardMgr,
};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseGrant, LeaseSpi, NodeRoleMask};
use anydb_spi_kv::{KeyRange, KvErr, KvPair};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::{HlcClock, HlcTs};
use net::loopback;
use shard::make_shard_mgr;

const LOCAL_SHARD: ShardId = ShardId(0);
const REMOTE_SHARD: ShardId = ShardId(1);
const READER_TTL_MS: u64 = 400;

type Store = ShardKvStore<MemObjStore, PlatDriver, SharedWallClock>;
type LeaseCli = ShardLeaseClient<MemObjStore, PlatDriver, HybridCache<PlatDriver>, AutoPumpDriver>;

struct TestCluster {
  dir: PathBuf,
  now: Rc<Cell<u64>>,
  clock: Rc<HlcClock<SharedWallClock>>,
  mgr1: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  mgr2: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  grant1: LeaseGrant,
  grant2: LeaseGrant,
  client: Rc<KvRpcClient<PlatDriver, Store>>,
  ep_cli: PlainEndpoint<PlatDriver>,
  addr2: SocketAddr,
  task2: Option<JoinHandle<()>>,
}

impl Drop for TestCluster {
  fn drop(&mut self) {
    if let Some(t) = self.task2.take() {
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

async fn setup_two_shard_cluster(tag: &str) -> Result<TestCluster, Box<dyn Error>> {
  let dir = next_test_dir(tag);
  let now = Rc::new(Cell::new(10_000));
  let obj = MemObjStore::new();
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let drv = |id| AutoPumpDriver {
    cluster: cluster.clone(),
    inner: cluster.driver(NodeId(id)).expect("consensus peer"),
  };
  let mgr1 = make_shard_mgr(&dir, 1, obj.clone(), Rc::clone(&now)).await;
  let mgr2 = make_shard_mgr(&dir, 2, obj.clone(), Rc::clone(&now)).await;
  let mut lc1: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr1), drv(1));
  let mut lc2: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr2), drv(2));
  let grant1 = lc1.acquire(LOCAL_SHARD).await?;
  let grant2 = lc2.acquire(REMOTE_SHARD).await?;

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
  let store2 = ShardKvStore::with_clock(Rc::clone(&mgr2), Rc::clone(&clock), Rc::clone(&now));
  let srv2 = KvRpcServer::new(ep2, store2);
  let task2 = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let ep_cli = bind(1)?;
  let store1 = ShardKvStore::with_clock(Rc::clone(&mgr1), Rc::clone(&clock), Rc::clone(&now));
  let client = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 2, topo)?,
    store1,
    Duration::from_secs(2),
    2,
  ));
  client.add_peer(NodeId(2), RpcClient::new(ep_cli.connect(addr2).await?));

  Ok(TestCluster {
    dir,
    now,
    clock,
    mgr1,
    mgr2,
    grant1,
    grant2,
    client,
    ep_cli,
    addr2,
    task2: Some(task2),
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

#[hio::test]
async fn ul1_25_below_and_at_floor_rejects_point_batch_and_directional_scans()
-> Result<(), Box<dyn Error>> {
  let env = setup_two_shard_cluster("ul1-25-floor").await?;
  let coord = ClusterTxnCoord::new(
    Rc::clone(&env.client),
    Rc::clone(&env.clock),
    Rc::clone(&env.now),
  )
  .with_coverage_member(rpc_member(1));

  let roster = CoverageRoster {
    coverage_ver: 1,
    member_li: vec![cov_member(1), cov_member(2)],
  };
  env
    .mgr1
    .set_coverage_roster(LOCAL_SHARD, env.grant1.epoch, roster.clone())
    .await?;
  env
    .mgr2
    .set_coverage_roster(REMOTE_SHARD, env.grant2.epoch, roster)
    .await?;

  let k_left = find_key(&env.client, b'a', LOCAL_SHARD, env.now.get());
  let k_mid = find_key(&env.client, b'm', REMOTE_SHARD, env.now.get());
  let k_right = find_key(&env.client, b'z', LOCAL_SHARD, env.now.get());

  for k in [&k_left, &k_mid, &k_right] {
    env
      .client
      .put(k.clone(), b"v100".to_vec(), env.now.get())
      .await?;
  }
  let ts_100 = env.clock.now()?;
  env.now.set(env.now.get() + 20);
  for k in [&k_left, &k_mid, &k_right] {
    env
      .client
      .put(k.clone(), b"v200".to_vec(), env.now.get())
      .await?;
  }
  let ts_200 = env.clock.now()?;
  env.now.set(env.now.get() + 20);
  for k in [&k_left, &k_mid, &k_right] {
    env
      .client
      .put(k.clone(), b"v300".to_vec(), env.now.get())
      .await?;
  }

  // Advance durable read.guard floor to ts_200 on REMOTE_SHARD (and ts_100 on LOCAL_SHARD)
  // so multi-shard reads at ts_100 must fail across the entire batch/scan without partial data.
  let now_ms = env.now.get();
  env
    .mgr1
    .advance_read_floor(
      LOCAL_SHARD,
      env.grant1.epoch,
      1,
      &[
        safe_report(cov_member(1), env.grant1.epoch, 1, ts_100, now_ms),
        safe_report(cov_member(2), env.grant1.epoch, 1, ts_100, now_ms),
      ],
    )
    .await?;
  env
    .mgr2
    .advance_read_floor(
      REMOTE_SHARD,
      env.grant2.epoch,
      1,
      &[
        safe_report(cov_member(1), env.grant2.epoch, 1, ts_200, now_ms),
        safe_report(cov_member(2), env.grant2.epoch, 1, ts_200, now_ms),
      ],
    )
    .await?;

  // Below floor: point read, batch_get, forward/reverse scan_page, and leased reader all reject.
  let err_get = coord.get_at(&k_mid, ts_100).await.unwrap_err();
  assert_eq!(err_get, KvRpcErr::SnapshotTooOld);
  assert_eq!(map_rpc_to_kv_err(err_get, Epoch(1)), KvErr::SnapshotTooOld);

  let err_batch = coord
    .batch_get_at(&[&k_left, &k_mid, &k_right], ts_100, None)
    .await
    .unwrap_err();
  assert_eq!(err_batch, KvRpcErr::SnapshotTooOld);

  for reverse in [false, true] {
    let range = KeyRange {
      reverse,
      ..KeyRange::forward(Vec::new(), Vec::new(), 2)
    };
    assert_eq!(
      coord.scan_page(&range, ts_100, None).await.unwrap_err(),
      KvRpcErr::SnapshotTooOld
    );
    let mut reader = coord.open_reader(ts_100, READER_TTL_MS)?;
    assert_eq!(
      reader
        .batch_get(&[&k_left, &k_mid], None)
        .await
        .unwrap_err(),
      KvRpcErr::SnapshotTooOld
    );
    assert!(reader.is_invalidated());

    let mut reader2 = coord.open_reader(ts_100, READER_TTL_MS)?;
    assert_eq!(
      reader2.scan_page(&range, None).await.unwrap_err(),
      KvRpcErr::SnapshotTooOld
    );
    let mut reader3 = coord.open_reader(ts_100, READER_TTL_MS)?;
    let mut cur = reader3.scan_cursor(range, None)?;
    assert_eq!(cur.next_page().await.unwrap_err(), KvRpcErr::SnapshotTooOld);
  }

  // Exactly at published floor (ts_200): point, batch, forward/reverse scan & cursor match v200.
  assert_eq!(coord.get_at(&k_mid, ts_200).await?, Some(b"v200".to_vec()));
  assert_eq!(
    coord
      .batch_get_at(&[&k_left, &k_mid, &k_right], ts_200, None)
      .await?,
    vec![
      Some(b"v200".to_vec()),
      Some(b"v200".to_vec()),
      Some(b"v200".to_vec()),
    ]
  );

  let mut reader = coord.open_reader(ts_200, READER_TTL_MS)?;
  assert_eq!(reader.get(&k_mid, None).await?, Some(b"v200".to_vec()));
  assert_eq!(
    reader.batch_get(&[&k_left, &k_mid, &k_right], None).await?,
    vec![
      Some(b"v200".to_vec()),
      Some(b"v200".to_vec()),
      Some(b"v200".to_vec()),
    ]
  );
  for reverse in [false, true] {
    let range = KeyRange {
      reverse,
      ..KeyRange::forward(Vec::new(), Vec::new(), 1)
    };
    let expected = if reverse {
      [&k_right, &k_mid, &k_left]
    } else {
      [&k_left, &k_mid, &k_right]
    };
    let mut cur = reader.scan_cursor(range, None)?;
    for (idx, exp_key) in expected.into_iter().enumerate() {
      let (page, more) = cur.next_page().await?;
      assert_eq!(
        page,
        vec![KvPair {
          key: exp_key.clone(),
          val: b"v200".to_vec(),
        }]
      );
      assert_eq!(more, idx < 2);
    }
    assert_eq!(cur.next_page().await?, (Vec::new(), false));
  }
  reader.release().await?;
  Ok(())
}

#[hio::test]
async fn ul1_25_two_shard_pause_renew_and_disconnect_expiry_lifecycle() -> Result<(), Box<dyn Error>>
{
  let env = setup_two_shard_cluster("ul1-25-pause-disc").await?;
  let coord = ClusterTxnCoord::new(
    Rc::clone(&env.client),
    Rc::clone(&env.clock),
    Rc::clone(&env.now),
  )
  .with_coverage_member(rpc_member(1));

  let roster = CoverageRoster {
    coverage_ver: 1,
    member_li: vec![cov_member(1), cov_member(2)],
  };
  env
    .mgr1
    .set_coverage_roster(LOCAL_SHARD, env.grant1.epoch, roster.clone())
    .await?;
  env
    .mgr2
    .set_coverage_roster(REMOTE_SHARD, env.grant2.epoch, roster)
    .await?;

  let k_left = find_key(&env.client, b'a', LOCAL_SHARD, env.now.get());
  let k_mid = find_key(&env.client, b'm', REMOTE_SHARD, env.now.get());
  let k_right = find_key(&env.client, b'z', LOCAL_SHARD, env.now.get());
  for k in [&k_left, &k_mid, &k_right] {
    env
      .client
      .put(k.clone(), b"old".to_vec(), env.now.get())
      .await?;
  }
  let snap = env.clock.now()?;
  env.now.set(env.now.get() + 20);
  for k in [&k_left, &k_mid, &k_right] {
    env
      .client
      .put(k.clone(), b"new".to_vec(), env.now.get())
      .await?;
  }
  let future_ts = env.clock.now()?;

  // 1. Pause + renew across two shards pins history below snap; explicit release unblocks GC.
  let mut reader = coord.open_reader(snap, READER_TTL_MS)?;
  let scan = KeyRange::forward(Vec::new(), Vec::new(), 1);
  let page1 = {
    let mut cur = reader.scan_cursor(scan.clone(), None)?;
    let (p1, more) = cur.next_page().await?;
    assert!(more);
    assert_eq!(p1[0].key, k_left);
    assert_eq!(p1[0].val, b"old");

    // Pause before continuing to REMOTE_SHARD; GC attempts to advance to future_ts.
    env.now.set(env.now.get() + 250);
    let now1 = env.now.get();
    let p1_floor = env
      .mgr1
      .advance_read_floor(
        LOCAL_SHARD,
        env.grant1.epoch,
        1,
        &[
          safe_report(cov_member(1), env.grant1.epoch, 1, future_ts, now1),
          safe_report(cov_member(2), env.grant1.epoch, 1, future_ts, now1),
        ],
      )
      .await?;
    let p2_floor = env
      .mgr2
      .advance_read_floor(
        REMOTE_SHARD,
        env.grant2.epoch,
        1,
        &[
          safe_report(cov_member(1), env.grant2.epoch, 1, future_ts, now1),
          safe_report(cov_member(2), env.grant2.epoch, 1, future_ts, now1),
        ],
      )
      .await?;
    assert!(p1_floor.floor <= snap);
    assert!(p2_floor.floor <= snap);
    p1
  };
  assert_eq!(page1.len(), 1);

  // Renew across the original TTL deadline and verify reverse scan preserves "old".
  reader.renew(None).await?;
  env.now.set(env.now.get() + 250);
  let rev_range = KeyRange {
    reverse: true,
    ..KeyRange::forward(Vec::new(), Vec::new(), 1)
  };
  let mut rev_cur = reader.scan_cursor(rev_range, None)?;
  let (rp1, rmore1) = rev_cur.next_page().await?;
  assert!(rmore1);
  assert_eq!(rp1[0].key, k_right);
  assert_eq!(rp1[0].val, b"old");
  let (rp2, rmore2) = rev_cur.next_page().await?;
  assert!(rmore2);
  assert_eq!(rp2[0].key, k_mid);
  assert_eq!(rp2[0].val, b"old");
  drop(rev_cur);
  reader.release().await?;

  // 2. Client disconnect while lease is valid prevents premature GC; after expiry, old identity is rejected.
  let mut disc_reader = coord.open_reader(snap, READER_TTL_MS)?;
  assert_eq!(disc_reader.get(&k_mid, None).await?, Some(b"old".to_vec()));
  let lease_snapshot = *disc_reader.lease_for(REMOTE_SHARD).expect("remote lease");

  // Drop QUIC peer connection to simulate client disconnect.
  assert!(env.client.remove_peer(NodeId(2)).is_some());
  env.now.set(env.now.get() + 200);
  let now_alive = env.now.get();
  let gc_blocked = env
    .mgr2
    .advance_read_floor(
      REMOTE_SHARD,
      env.grant2.epoch,
      1,
      &[
        safe_report(cov_member(1), env.grant2.epoch, 1, future_ts, now_alive),
        safe_report(cov_member(2), env.grant2.epoch, 1, future_ts, now_alive),
      ],
    )
    .await?;
  assert!(gc_blocked.floor <= snap);

  // Reconnect before expiry: same reader lease still serves the historical snapshot.
  env.client.add_peer(
    NodeId(2),
    RpcClient::new(env.ep_cli.connect(env.addr2).await?),
  );
  assert_eq!(disc_reader.get(&k_mid, None).await?, Some(b"old".to_vec()));

  // Disconnect again and advance past expire_ms so GC reclaims history and retires reader_id.
  assert!(env.client.remove_peer(NodeId(2)).is_some());
  env.now.set(lease_snapshot.expire_ms + 10);
  let now_exp = env.now.get();
  let gc_advanced = env
    .mgr2
    .advance_read_floor(
      REMOTE_SHARD,
      env.grant2.epoch,
      1,
      &[
        safe_report(cov_member(1), env.grant2.epoch, 1, future_ts, now_exp),
        safe_report(cov_member(2), env.grant2.epoch, 1, future_ts, now_exp),
      ],
    )
    .await?;
  assert_eq!(gc_advanced.floor, future_ts);
  assert_eq!(
    env
      .mgr2
      .authorized_gc_floor(REMOTE_SHARD, env.grant2.epoch)?,
    Some(gc_advanced)
  );

  // Reconnect after expiry: reads, renewals, and re-registrations with the old identity fail.
  env.client.add_peer(
    NodeId(2),
    RpcClient::new(env.ep_cli.connect(env.addr2).await?),
  );
  assert_eq!(
    disc_reader
      .batch_get(&[&k_left, &k_mid], None)
      .await
      .unwrap_err(),
    KvRpcErr::SnapshotTooOld
  );
  assert!(disc_reader.is_invalidated());

  let remote_target = env.client.route_shard(REMOTE_SHARD, now_exp)?;
  let budget = env.client.call_budget(None)?;
  assert_eq!(
    env
      .client
      .reader_renew_with_budget(
        remote_target,
        KvReaderRenewReq {
          wire_ver: KV_WIRE_VERSION,
          lease: lease_snapshot,
          ttl_ms: READER_TTL_MS,
        },
        budget,
      )
      .await
      .unwrap_err(),
    KvRpcErr::SnapshotTooOld
  );
  assert_eq!(
    env
      .client
      .txn_get_leased_with_budget(
        remote_target,
        KvTxnGetLeasedReq {
          wire_ver: KV_WIRE_VERSION,
          lease: lease_snapshot,
          key: k_mid.clone(),
        },
        budget,
      )
      .await
      .unwrap_err(),
    KvRpcErr::SnapshotTooOld
  );
  assert_eq!(
    env
      .client
      .txn_scan_leased_with_budget(
        remote_target,
        KvTxnScanLeasedReq {
          wire_ver: KV_WIRE_VERSION,
          lease: lease_snapshot,
          start: Vec::new(),
          end: Vec::new(),
          reverse: false,
          key_only: false,
          limit: 4,
        },
        budget,
      )
      .await
      .unwrap_err(),
    KvRpcErr::SnapshotTooOld
  );
  assert_eq!(
    env
      .client
      .reader_register_shard_with_budget(
        remote_target,
        KvReaderRegReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: REMOTE_SHARD.0,
          epoch: Some(env.grant2.epoch.0),
          reader_id: lease_snapshot.reader_id,
          member: lease_snapshot.member,
          read_ms: future_ts.physical_ms,
          read_log: future_ts.logical,
          ttl_ms: READER_TTL_MS,
        },
        budget,
        now_exp,
      )
      .await
      .unwrap_err(),
    KvRpcErr::SnapshotTooOld
  );
  assert!(matches!(
    env.mgr2.release_reader(&lease_snapshot.into_shard()).await,
    Err(ShardErr::ReadProtection { .. })
  ));
  let _ = env
    .client
    .reader_release_with_budget(
      remote_target,
      KvReaderReleaseReq {
        wire_ver: KV_WIRE_VERSION,
        lease: lease_snapshot,
      },
      budget,
    )
    .await
    .unwrap_err();
  Ok(())
}
