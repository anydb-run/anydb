//! Regression tests ensuring bound `SnapshotReader` operations preserve retryable `StaleEpoch`.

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

use core::cell::Cell;
use std::{error::Error, fs, path::PathBuf, rc::Rc, time::Duration};

use anydb_cache_hybrid::HybridCache;
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KvCoverageMember, KvRpcClient, KvRpcErr, KvRpcServer, ShardKvStore,
  map_rpc_to_kv_err,
};
use anydb_kv_shard::{CoverageMember, MemberSafeReport, ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseGrant, LeaseSpi, NodeRoleMask};
use anydb_spi_kv::KeyRange;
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

const LOCAL_SHARD: ShardId = ShardId(0);
const REMOTE_SHARD: ShardId = ShardId(1);
const READER_TTL_MS: u64 = 30_000;

type Store = ShardKvStore<MemObjStore, PlatDriver, SharedWallClock>;
type LeaseCli = ShardLeaseClient<MemObjStore, PlatDriver, HybridCache<PlatDriver>, AutoPumpDriver>;

struct TestCluster {
  dir: PathBuf,
  now: Rc<Cell<u64>>,
  clock: Rc<HlcClock<SharedWallClock>>,
  topo: TopoView,
  mgr1: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  mgr2: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  lc2: LeaseCli,
  grant1: LeaseGrant,
  grant2: LeaseGrant,
  client: Rc<KvRpcClient<PlatDriver, Store>>,
  task2: Option<JoinHandle<()>>,
}

impl Drop for TestCluster {
  fn drop(&mut self) {
    if let Some(task) = self.task2.take() {
      task.abort();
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
    ttl_ms: 5_000,
  }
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

async fn setup_cluster(tag: &str) -> Result<TestCluster, Box<dyn Error>> {
  let dir = next_test_dir(tag);
  let now = Rc::new(Cell::new(10_000));
  let obj = MemObjStore::new();
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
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
  let mgr1 = Box::pin(make_shard_mgr(&dir, 1, obj.clone(), Rc::clone(&now))).await;
  let mgr2 = Box::pin(make_shard_mgr(&dir, 2, obj.clone(), Rc::clone(&now))).await;
  let mut lc1: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr1), drv(1)?);
  let mut lc2: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr2), drv(2)?);
  let grant1 = Box::pin(lc1.acquire(LOCAL_SHARD)).await?;
  let grant2 = Box::pin(lc2.acquire(REMOTE_SHARD)).await?;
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
  let srv2 = KvRpcServer::new(
    ep2,
    ShardKvStore::with_clock(Rc::clone(&mgr2), Rc::clone(&clock), Rc::clone(&now)),
  );
  let task2 = spawn_local(Box::pin(async move {
    let _ = Box::pin(srv2.serve()).await;
  }));

  let ep_cli = bind(1)?;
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
    RpcClient::new(Box::pin(ep_cli.connect(addr2)).await?),
  );

  Ok(TestCluster {
    dir,
    now,
    clock,
    topo,
    mgr1,
    mgr2,
    lc2,
    grant1,
    grant2,
    client,
    task2: Some(task2),
  })
}

fn assert_stale_epoch(err: KvRpcErr, expected: LeaseGrant, prev_epoch: Epoch) {
  assert_eq!(
    err,
    KvRpcErr::StaleEpoch {
      shard: expected.shard,
      expected: expected.epoch,
      hint_owner: Some(expected.owner),
    }
  );
  let kv_err = map_rpc_to_kv_err(err, prev_epoch);
  assert!(kv_err.is_retryable());
}

async fn run_bound_reader_stale_epoch_propagates_and_retries() -> Result<(), Box<dyn Error>> {
  let mut env = Box::pin(setup_cluster("reader-stale-epoch")).await?;
  let coord = ClusterTxnCoord::new(
    Rc::clone(&env.client),
    Rc::clone(&env.clock),
    Rc::clone(&env.now),
  )
  .with_coverage_member(rpc_member(1));

  let k_local = find_key(&env.client, b'a', LOCAL_SHARD, env.now.get());
  let k_remote = find_key(&env.client, b'm', REMOTE_SHARD, env.now.get());
  for k in [&k_local, &k_remote] {
    Box::pin(env.client.put(k.clone(), b"v1".to_vec(), env.now.get())).await?;
  }
  let snap = env.clock.now()?;
  env.now.set(env.now.get() + 20);
  for k in [&k_local, &k_remote] {
    Box::pin(env.client.put(k.clone(), b"v2".to_vec(), env.now.get())).await?;
  }
  let newer = env.clock.now()?;

  // Bind five independent readers on `REMOTE_SHARD` at `grant2.epoch`.
  let mut r_get = coord.open_reader(snap, READER_TTL_MS)?;
  let mut r_batch = coord.open_reader(snap, READER_TTL_MS)?;
  let mut r_scan = coord.open_reader(snap, READER_TTL_MS)?;
  let mut r_renew = coord.open_reader(snap, READER_TTL_MS)?;
  let mut r_release = coord.open_reader(snap, READER_TTL_MS)?;
  for reader in [
    &mut r_get,
    &mut r_batch,
    &mut r_scan,
    &mut r_renew,
    &mut r_release,
  ] {
    Box::pin(reader.register_key(&k_remote, None)).await?;
  }

  // Rotate `REMOTE_SHARD` lease epoch without pushing the topology delta yet.
  Box::pin(env.lc2.revoke(env.grant2)).await?;
  let grant3 = Box::pin(env.lc2.acquire(REMOTE_SHARD)).await?;
  assert!(grant3.epoch > env.grant2.epoch);
  install_test_roster(&env.mgr2, REMOTE_SHARD, grant3.epoch, &[1, 2]).await;

  // Every bound reader operation surfaces retryable `StaleEpoch`, never `SnapshotTooOld`.
  assert_stale_epoch(
    Box::pin(r_get.get(&k_remote, None)).await.unwrap_err(),
    grant3,
    env.grant2.epoch,
  );
  assert!(r_get.is_invalidated());

  assert_stale_epoch(
    Box::pin(r_batch.batch_get(&[&k_local, &k_remote], None))
      .await
      .unwrap_err(),
    grant3,
    env.grant2.epoch,
  );
  assert!(r_batch.is_invalidated());

  let scan_range = KeyRange::forward(Vec::new(), Vec::new(), 8);
  assert_stale_epoch(
    Box::pin(r_scan.scan_page(&scan_range, None))
      .await
      .unwrap_err(),
    grant3,
    env.grant2.epoch,
  );
  assert!(r_scan.is_invalidated());

  assert_stale_epoch(
    Box::pin(r_renew.renew(None)).await.unwrap_err(),
    grant3,
    env.grant2.epoch,
  );
  assert!(r_renew.is_invalidated());

  assert_stale_epoch(
    Box::pin(r_release.release()).await.unwrap_err(),
    grant3,
    env.grant2.epoch,
  );

  // `StaleEpoch` invalidates the shard route and queues a topology refresh for `REMOTE_SHARD`.
  assert!(env.client.pending_topo_refresh_cnt().0 > 0);
  let delta3 = env.topo.set_shard_override_at_ver(
    REMOTE_SHARD,
    OwnerOverride {
      owner: grant3.owner,
      epoch: grant3.epoch,
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    env.topo.ver(),
  )?;
  let refresh_cli = Rc::clone(&env.client);
  let refresh_delta = delta3.clone();
  let refresh_task = spawn_local(Box::pin(async move {
    while let Some((req_id, shard)) = refresh_cli.next_topo_refresh().await {
      assert_eq!(shard, REMOTE_SHARD);
      refresh_cli.finish_topo_refresh_deltas(req_id, vec![refresh_delta.clone()]);
    }
  }));

  // Retrying with a fresh reader after `StaleEpoch` succeeds and retains the historical snapshot.
  assert_eq!(
    Box::pin(coord.get_at(&k_remote, snap)).await?,
    Some(b"v1".to_vec())
  );
  assert_eq!(
    Box::pin(coord.batch_get_at(&[&k_local, &k_remote], snap, None)).await?,
    vec![Some(b"v1".to_vec()), Some(b"v1".to_vec())]
  );
  let (page, more) = Box::pin(coord.scan_page(&scan_range, snap, None)).await?;
  assert!(!more);
  assert_eq!(page.len(), 2);
  assert!(page.iter().any(|p| p.key == k_remote && p.val == b"v1"));

  refresh_task.abort();
  env.client.close_topo_refresh();
  let _ = env.client.apply_delta(&delta3)?;

  // Bound reader whose router already advanced to a newer epoch also reports `StaleEpoch`.
  let mut r_mismatch = coord.open_reader(snap, READER_TTL_MS)?;
  Box::pin(r_mismatch.register_key(&k_remote, None)).await?;
  Box::pin(env.lc2.revoke(grant3)).await?;
  let grant4 = Box::pin(env.lc2.acquire(REMOTE_SHARD)).await?;
  assert!(grant4.epoch > grant3.epoch);
  install_test_roster(&env.mgr2, REMOTE_SHARD, grant4.epoch, &[1, 2]).await;
  let delta4 = env.topo.set_shard_override_at_ver(
    REMOTE_SHARD,
    OwnerOverride {
      owner: grant4.owner,
      epoch: grant4.epoch,
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    env.topo.ver(),
  )?;
  assert!(env.client.apply_delta(&delta4)?);
  assert_stale_epoch(
    Box::pin(r_mismatch.get(&k_remote, None)).await.unwrap_err(),
    grant4,
    grant3.epoch,
  );
  assert!(r_mismatch.is_invalidated());

  // Genuine floor advancement above `snap` still fails closed with `SnapshotTooOld`.
  let cov_ver = env
    .mgr2
    .active_coverage(REMOTE_SHARD, grant4.epoch)?
    .map(|(ver, _)| ver)
    .ok_or("missing active coverage on grant4")?;
  let now_ms = env.now.get();
  Box::pin(env.mgr2.advance_read_floor(
    REMOTE_SHARD,
    grant4.epoch,
    cov_ver,
    &[
      safe_report(cov_member(1), grant4.epoch, cov_ver, newer, now_ms),
      safe_report(cov_member(2), grant4.epoch, cov_ver, newer, now_ms),
    ],
  ))
  .await?;
  assert_eq!(
    Box::pin(coord.get_at(&k_remote, snap)).await.unwrap_err(),
    KvRpcErr::SnapshotTooOld
  );
  let _ = env.mgr1.lease(LOCAL_SHARD);
  let _ = env.grant1;
  Ok(())
}

#[hio::test]
async fn bound_reader_stale_epoch_propagates_and_retries_after_route_refresh()
-> Result<(), Box<dyn Error>> {
  Box::pin(run_bound_reader_stale_epoch_propagates_and_retries()).await
}
