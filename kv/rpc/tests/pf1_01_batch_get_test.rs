//! Regression tests for PF1_01 sharded batch snapshot reads and local zero-hop bypass.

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
  ClusterTxnCoord, ERR_STALE_EPOCH, KV_WIRE_VERSION, KvCoverageMember, KvReaderLease, KvRpcClient,
  KvRpcErr, KvRpcServer, KvTxnBatchGetItem, KvTxnBatchGetLeasedReq, KvTxnBatchGetLeasedResp,
  KvTxnBatchGetLock, KvTxnBatchGetReq, KvTxnBatchGetResp, KvTxnCommitReq, KvTxnPrepareItem,
  KvTxnPrepareReq, M_TXN_BATCH_GET, M_TXN_BATCH_GET_LEASED, SVC_KV, ShardKvStore, decode_err,
};
use anydb_kv_shard::{CoverageMember, CoverageRoster, ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseGrant, LeaseSpi, NodeRoleMask};
use anydb_spi_kv::{WriteCond, WriteOp};
use anydb_spi_type::{COLOCATION_KEY_TAG, DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use hio::{JoinHandle, PlatDriver, current_net_core, debug_cold_pin, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{RpcClient, RpcErr, decode_msg, encode_msg};
use hlc_clock::{HlcClock, HlcTs};
use net::loopback;
use shard::make_shard_mgr;

const LOCAL_SHARD: ShardId = ShardId(0);
const REMOTE_SHARD: ShardId = ShardId(1);
const READER_TTL_MS: u64 = 400;
const LATEST: HlcTs = HlcTs::new(u64::MAX, u32::MAX);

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
  addr2: SocketAddr,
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

async fn setup_two_shard_cluster(tag: &str) -> Result<TestCluster, Box<dyn Error>> {
  debug_cold_pin(move || async move {
    let dir = next_test_dir(tag);
    let now = Rc::new(Cell::new(10_000));
    let obj = MemObjStore::new();
    let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
    let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
    let drv1 = AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster
        .driver(NodeId(1))
        .ok_or("missing consensus peer 1")?,
    };
    let drv2 = AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster
        .driver(NodeId(2))
        .ok_or("missing consensus peer 2")?,
    };
    let mgr1 = make_shard_mgr(&dir, 1, obj.clone(), Rc::clone(&now)).await;
    let mgr2 = make_shard_mgr(&dir, 2, obj.clone(), Rc::clone(&now)).await;
    let mut lc1: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr1), drv1);
    let mut lc2: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr2), drv2);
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
    let task2 = spawn_local(debug_cold_pin(|| async move {
      let _ = srv2.serve().await;
    }));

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
      addr2,
      task2: Some(task2),
    })
  })
  .await
}

async fn install_roster(env: &TestCluster) -> Result<(), Box<dyn Error>> {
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
  Ok(())
}

fn find_key(
  client: &KvRpcClient<PlatDriver, Store>,
  prefix: u8,
  shard: ShardId,
  now_ms: u64,
) -> Result<Vec<u8>, Box<dyn Error>> {
  if prefix == COLOCATION_KEY_TAG {
    return Err("prefix b's' is reserved for COLOCATION_KEY_TAG".into());
  }
  for i in 0..=u8::MAX {
    let key = vec![prefix, i];
    if client
      .route_key(&key, now_ms)
      .is_ok_and(|route| route.shard == shard)
    {
      return Ok(key);
    }
  }
  Err("routable shard key missing".into())
}

fn find_keys_for_shard(
  client: &KvRpcClient<PlatDriver, Store>,
  prefix: u8,
  shard: ShardId,
  count: usize,
  now_ms: u64,
) -> Result<Vec<Vec<u8>>, Box<dyn Error>> {
  if prefix == COLOCATION_KEY_TAG {
    return Err("prefix b's' is reserved for COLOCATION_KEY_TAG".into());
  }
  let mut out = Vec::with_capacity(count);
  for i in 0..=u8::MAX {
    let key = vec![prefix, i];
    if client
      .route_key(&key, now_ms)
      .is_ok_and(|route| route.shard == shard)
    {
      out.push(key);
      if out.len() == count {
        break;
      }
    }
  }
  if out.len() != count {
    return Err("insufficient keys for shard".into());
  }
  Ok(out)
}

fn expect_err<T>(res: Result<T, KvRpcErr>, expected: KvRpcErr) -> Result<(), Box<dyn Error>> {
  match res {
    Err(err) if err == expected => Ok(()),
    Err(err) => Err(format!("unexpected error: {err:?}").into()),
    Ok(_) => Err("expected error".into()),
  }
}

fn key_refs(keys: &[Vec<u8>]) -> Vec<&[u8]> {
  keys.iter().map(Vec::as_slice).collect()
}

#[test]
fn pf1_01_batch_get_wire_roundtrip() -> Result<(), Box<dyn Error>> {
  let lease = KvReaderLease {
    shard_id: REMOTE_SHARD.0,
    epoch: 2,
    coverage_ver: 1,
    reader_id: 9,
    token: 3,
    member: rpc_member(1),
    read_ms: 100,
    read_log: 1,
    expire_ms: 999,
  };
  let item = KvTxnBatchGetItem {
    idx: 0,
    found: true,
    val: b"v".to_vec(),
    ver_ms: 100,
    ver_log: 1,
  };
  let lock = KvTxnBatchGetLock {
    idx: 1,
    key: b"k2".to_vec(),
    txn_id: 7,
    start_ms: 90,
    start_log: 0,
    primary_key: b"k1".to_vec(),
    expire_ms: 200,
  };

  let req = KvTxnBatchGetReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: REMOTE_SHARD.0,
    epoch: Some(2),
    read_ms: 100,
    read_log: 1,
    key_li: vec![b"k1".to_vec(), b"k2".to_vec()],
  };
  let req_bytes = encode_msg(&req)?;
  let decoded_req: KvTxnBatchGetReq = decode_msg(&req_bytes)?;
  assert_eq!(decoded_req, req);

  let resp = KvTxnBatchGetResp {
    item_li: vec![item.clone()],
    lock_li: vec![lock.clone()],
  };
  let resp_bytes = encode_msg(&resp)?;
  let decoded_resp: KvTxnBatchGetResp = decode_msg(&resp_bytes)?;
  assert_eq!(decoded_resp, resp);

  let leased_req = KvTxnBatchGetLeasedReq {
    wire_ver: KV_WIRE_VERSION,
    lease,
    key_li: vec![b"k1".to_vec(), b"k2".to_vec()],
  };
  let leased_req_bytes = encode_msg(&leased_req)?;
  let decoded_leased_req: KvTxnBatchGetLeasedReq = decode_msg(&leased_req_bytes)?;
  assert_eq!(decoded_leased_req, leased_req);

  let leased_resp = KvTxnBatchGetLeasedResp {
    item_li: vec![item],
    lock_li: vec![lock],
  };
  let leased_resp_bytes = encode_msg(&leased_resp)?;
  let decoded_leased_resp: KvTxnBatchGetLeasedResp = decode_msg(&leased_resp_bytes)?;
  assert_eq!(decoded_leased_resp, leased_resp);
  Ok(())
}

#[hio::test]
async fn pf1_01_batch_get_groups_by_shard_and_counts_rpcs() -> Result<(), Box<dyn Error>> {
  debug_cold_pin(|| async move {
    let env = setup_two_shard_cluster("pf1-01-rpc-count").await?;
    install_roster(&env).await?;
    let coord = ClusterTxnCoord::new(
      Rc::clone(&env.client),
      Rc::clone(&env.clock),
      Rc::clone(&env.now),
    )
    .with_coverage_member(rpc_member(1));

    let now_ms = env.now.get();
    let k_local_1 = find_key(&env.client, b'a', LOCAL_SHARD, now_ms)?;
    let k_local_2 = find_key(&env.client, b'z', LOCAL_SHARD, now_ms)?;
    let k_remote_1 = find_key(&env.client, b'm', REMOTE_SHARD, now_ms)?;
    let k_remote_2 = find_key(&env.client, b'n', REMOTE_SHARD, now_ms)?;
    let k_missing = find_key(&env.client, b'q', REMOTE_SHARD, now_ms)?;
    let local_keys = find_keys_for_shard(&env.client, b'l', LOCAL_SHARD, 16, now_ms)?;
    let remote_keys = find_keys_for_shard(&env.client, b'r', REMOTE_SHARD, 16, now_ms)?;

    let mut seeded = vec![
      k_local_1.clone(),
      k_local_2.clone(),
      k_remote_1.clone(),
      k_remote_2.clone(),
    ];
    seeded.extend(local_keys.iter().cloned());
    seeded.extend(remote_keys.iter().cloned());
    for key in &seeded {
      env
        .client
        .put(key.clone(), b"old".to_vec(), env.now.get())
        .await?;
    }
    let snap = env.clock.now()?;
    env.now.set(env.now.get() + 20);
    for key in &seeded {
      env
        .client
        .put(key.clone(), b"new".to_vec(), env.now.get())
        .await?;
    }

    let mixed = [
      k_local_1.as_slice(),
      k_remote_1.as_slice(),
      k_local_1.as_slice(),
      k_local_2.as_slice(),
      k_remote_2.as_slice(),
      k_missing.as_slice(),
      k_local_2.as_slice(),
    ];
    let expected_new = vec![
      Some(b"new".to_vec()),
      Some(b"new".to_vec()),
      Some(b"new".to_vec()),
      Some(b"new".to_vec()),
      Some(b"new".to_vec()),
      None,
      Some(b"new".to_vec()),
    ];
    let remote_before = env.client.remote_rpc_cnt();
    let local_before = env.client.local_hit_cnt();
    let got = coord.batch_get_at(&mixed, LATEST, None).await?;
    assert_eq!(got, expected_new);
    assert_eq!(env.client.remote_rpc_cnt(), remote_before + 1);
    assert_eq!(env.client.local_hit_cnt(), local_before + 1);

    let refs = key_refs(&remote_keys);
    let remote_before = env.client.remote_rpc_cnt();
    let got = coord.batch_get_at(&refs, LATEST, None).await?;
    assert_eq!(got, vec![Some(b"new".to_vec()); 16]);
    assert_eq!(env.client.remote_rpc_cnt(), remote_before + 1);

    let refs = key_refs(&local_keys);
    let remote_before = env.client.remote_rpc_cnt();
    let local_before = env.client.local_hit_cnt();
    let got = coord.batch_get_at(&refs, LATEST, None).await?;
    assert_eq!(got, vec![Some(b"new".to_vec()); 16]);
    assert_eq!(env.client.remote_rpc_cnt(), remote_before);
    assert_eq!(env.client.local_hit_cnt(), local_before + 1);

    let expected_old = vec![
      Some(b"old".to_vec()),
      Some(b"old".to_vec()),
      Some(b"old".to_vec()),
      Some(b"old".to_vec()),
      Some(b"old".to_vec()),
      None,
      Some(b"old".to_vec()),
    ];
    let mut reader = coord.open_reader(snap, READER_TTL_MS)?;
    assert_eq!(reader.batch_get(&mixed, None).await?, expected_old);
    let remote_before = env.client.remote_rpc_cnt();
    let local_before = env.client.local_hit_cnt();
    assert_eq!(reader.batch_get(&mixed, None).await?, expected_old);
    assert_eq!(env.client.remote_rpc_cnt(), remote_before + 1);
    assert_eq!(env.client.local_hit_cnt(), local_before + 1);

    let refs = key_refs(&remote_keys);
    let remote_before = env.client.remote_rpc_cnt();
    assert_eq!(
      reader.batch_get(&refs, None).await?,
      vec![Some(b"old".to_vec()); 16]
    );
    assert_eq!(env.client.remote_rpc_cnt(), remote_before + 1);
    reader.release().await?;
    Ok(())
  })
  .await
}

struct PrepareArgs<'a> {
  shard: ShardId,
  epoch: Epoch,
  txn_id: u64,
  start_ts: HlcTs,
  key: &'a [u8],
  primary_key: &'a [u8],
  is_primary: bool,
}

fn prepare_req(args: PrepareArgs<'_>) -> KvTxnPrepareReq {
  let PrepareArgs {
    shard,
    epoch,
    txn_id,
    start_ts,
    key,
    primary_key,
    is_primary,
  } = args;
  KvTxnPrepareReq {
    shard_id: shard.0,
    epoch: Some(epoch.0),
    txn_id,
    start_ms: start_ts.physical_ms,
    start_log: start_ts.logical,
    primary_key: primary_key.to_vec(),
    is_primary,
    lock_ttl_ms: 5_000,
    item_li: vec![KvTxnPrepareItem::from_parts(
      key.to_vec(),
      WriteOp::Put(b"locked_new".to_vec()),
      WriteCond::None,
      0,
      start_ts,
    )],
  }
}

#[hio::test]
async fn pf1_01_batch_get_resolves_locked_keys_and_rejects_pending_locks()
-> Result<(), Box<dyn Error>> {
  debug_cold_pin(|| async move {
    let env = setup_two_shard_cluster("pf1-01-locks").await?;
    install_roster(&env).await?;
    let coord = ClusterTxnCoord::new(
      Rc::clone(&env.client),
      Rc::clone(&env.clock),
      Rc::clone(&env.now),
    )
    .with_coverage_member(rpc_member(1));
    let now_ms = env.now.get();
    let k_lock_local = find_key(&env.client, b'a', LOCAL_SHARD, now_ms)?;
    let k_lock_remote = find_key(&env.client, b'm', REMOTE_SHARD, now_ms)?;
    let k_other_local = find_key(&env.client, b'z', LOCAL_SHARD, now_ms)?;
    let k_other_remote = find_key(&env.client, b'n', REMOTE_SHARD, now_ms)?;
    for key in [
      &k_lock_local,
      &k_lock_remote,
      &k_other_local,
      &k_other_remote,
    ] {
      env
        .client
        .put(key.clone(), b"old".to_vec(), env.now.get())
        .await?;
    }

    let txn_id = 9001_u64;
    let start_ts = env.clock.now()?;
    let budget = env.client.call_budget(None)?;
    let prep_local = prepare_req(PrepareArgs {
      shard: LOCAL_SHARD,
      epoch: env.grant1.epoch,
      txn_id,
      start_ts,
      key: &k_lock_local,
      primary_key: &k_lock_local,
      is_primary: true,
    });
    let prep_remote = prepare_req(PrepareArgs {
      shard: REMOTE_SHARD,
      epoch: env.grant2.epoch,
      txn_id,
      start_ts,
      key: &k_lock_remote,
      primary_key: &k_lock_local,
      is_primary: false,
    });
    env
      .client
      .txn_prepare_fenced(NodeId(1), LOCAL_SHARD, env.grant1.epoch, prep_local, budget)
      .await?;
    env
      .client
      .txn_prepare_fenced(
        NodeId(2),
        REMOTE_SHARD,
        env.grant2.epoch,
        prep_remote,
        budget,
      )
      .await?;
    env.now.set(env.now.get() + 5);
    let commit_ts = env.clock.now()?;
    env
      .client
      .txn_commit_fenced(
        NodeId(1),
        LOCAL_SHARD,
        env.grant1.epoch,
        KvTxnCommitReq {
          shard_id: LOCAL_SHARD.0,
          epoch: Some(env.grant1.epoch.0),
          txn_id,
          start_ms: start_ts.physical_ms,
          start_log: start_ts.logical,
          commit_ms: commit_ts.physical_ms,
          commit_log: commit_ts.logical,
        },
        budget,
      )
      .await?;

    let input = [
      k_lock_local.as_slice(),
      k_lock_remote.as_slice(),
      k_other_local.as_slice(),
      k_lock_remote.as_slice(),
      k_other_remote.as_slice(),
    ];
    let expected = vec![
      Some(b"locked_new".to_vec()),
      Some(b"locked_new".to_vec()),
      Some(b"old".to_vec()),
      Some(b"locked_new".to_vec()),
      Some(b"old".to_vec()),
    ];
    assert_eq!(coord.batch_get_at(&input, commit_ts, None).await?, expected);

    let pending_txn = 9002_u64;
    env.now.set(env.now.get() + 5);
    let pending_ts = env.clock.now()?;
    let k_pending_local = find_key(&env.client, b'p', LOCAL_SHARD, env.now.get())?;
    let k_pending_remote = find_key(&env.client, b't', REMOTE_SHARD, env.now.get())?;
    let pending_local = prepare_req(PrepareArgs {
      shard: LOCAL_SHARD,
      epoch: env.grant1.epoch,
      txn_id: pending_txn,
      start_ts: pending_ts,
      key: &k_pending_local,
      primary_key: &k_pending_local,
      is_primary: true,
    });
    let pending_remote = prepare_req(PrepareArgs {
      shard: REMOTE_SHARD,
      epoch: env.grant2.epoch,
      txn_id: pending_txn,
      start_ts: pending_ts,
      key: &k_pending_remote,
      primary_key: &k_pending_local,
      is_primary: false,
    });
    env
      .client
      .txn_prepare_fenced(
        NodeId(1),
        LOCAL_SHARD,
        env.grant1.epoch,
        pending_local,
        budget,
      )
      .await?;
    env
      .client
      .txn_prepare_fenced(
        NodeId(2),
        REMOTE_SHARD,
        env.grant2.epoch,
        pending_remote,
        budget,
      )
      .await?;
    expect_err(
      coord
        .batch_get_at(&[&k_pending_local, &k_pending_remote], LATEST, None)
        .await,
      KvRpcErr::KeyLocked,
    )?;
    Ok(())
  })
  .await
}

#[hio::test]
async fn pf1_01_batch_get_rejects_expired_reader_lease() -> Result<(), Box<dyn Error>> {
  debug_cold_pin(|| async move {
    let env = setup_two_shard_cluster("pf1-01-lease").await?;
    install_roster(&env).await?;
    let coord = ClusterTxnCoord::new(
      Rc::clone(&env.client),
      Rc::clone(&env.clock),
      Rc::clone(&env.now),
    )
    .with_coverage_member(rpc_member(1));
    let now_ms = env.now.get();
    let k_local = find_key(&env.client, b'a', LOCAL_SHARD, now_ms)?;
    let k_remote = find_key(&env.client, b'm', REMOTE_SHARD, now_ms)?;
    for key in [&k_local, &k_remote] {
      env
        .client
        .put(key.clone(), b"old".to_vec(), env.now.get())
        .await?;
    }
    let snap = env.clock.now()?;
    env.now.set(env.now.get() + 20);
    for key in [&k_local, &k_remote] {
      env
        .client
        .put(key.clone(), b"new".to_vec(), env.now.get())
        .await?;
    }
    let mut reader = coord.open_reader(snap, READER_TTL_MS)?;
    assert_eq!(
      reader.batch_get(&[&k_local, &k_remote], None).await?,
      vec![Some(b"old".to_vec()), Some(b"old".to_vec())]
    );
    let lease = *reader
      .lease_for(REMOTE_SHARD)
      .ok_or("remote lease missing")?;
    env.now.set(lease.expire_ms + 10);
    expect_err(
      reader.batch_get(&[&k_local, &k_remote], None).await,
      KvRpcErr::SnapshotTooOld,
    )?;
    assert!(reader.is_invalidated());
    Ok(())
  })
  .await
}

#[hio::test]
async fn pf1_01_batch_get_rejects_stale_epoch() -> Result<(), Box<dyn Error>> {
  debug_cold_pin(|| async move {
    let env = setup_two_shard_cluster("pf1-01-stale-epoch").await?;
    install_roster(&env).await?;
    let coord = ClusterTxnCoord::new(
      Rc::clone(&env.client),
      Rc::clone(&env.clock),
      Rc::clone(&env.now),
    )
    .with_coverage_member(rpc_member(1));

    let now_ms = env.now.get();
    let k_remote = find_key(&env.client, b'm', REMOTE_SHARD, now_ms)?;
    env
      .client
      .put(k_remote.clone(), b"v1".to_vec(), now_ms)
      .await?;
    let snap = env.clock.now()?;
    let mut reader = coord.open_reader(snap, READER_TTL_MS)?;
    let lease = reader.register_key(&k_remote, None).await?;
    assert_eq!(lease.shard_id, REMOTE_SHARD.0);
    assert_eq!(lease.epoch, env.grant2.epoch.0);

    let raw_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 3)).with_mode(PlainMode::Crc32c),
    )?;
    let raw_cli = RpcClient::new(raw_ep.connect(env.addr2).await?);

    let stale_epoch = env.grant2.epoch.0 + 99;
    let stale_batch_req = KvTxnBatchGetReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: REMOTE_SHARD.0,
      epoch: Some(stale_epoch),
      read_ms: LATEST.physical_ms,
      read_log: LATEST.logical,
      key_li: vec![k_remote.clone()],
    };
    let batch_err: Result<KvTxnBatchGetResp, RpcErr> = raw_cli
      .unary(SVC_KV, M_TXN_BATCH_GET, &stale_batch_req, None)
      .await;
    match batch_err {
      Err(RpcErr::Status { code, msg }) => {
        assert_eq!(code, ERR_STALE_EPOCH);
        assert!(matches!(
          decode_err(code, &msg),
          KvRpcErr::StaleEpoch { shard, expected, .. }
            if shard == REMOTE_SHARD && expected == env.grant2.epoch
        ));
      }
      other => return Err(format!("expected stale epoch status, got {other:?}").into()),
    }

    let mut stale_lease = lease;
    stale_lease.epoch = stale_epoch;
    let stale_leased_req = KvTxnBatchGetLeasedReq {
      wire_ver: KV_WIRE_VERSION,
      lease: stale_lease,
      key_li: vec![k_remote.clone()],
    };
    let leased_err: Result<KvTxnBatchGetLeasedResp, RpcErr> = raw_cli
      .unary(SVC_KV, M_TXN_BATCH_GET_LEASED, &stale_leased_req, None)
      .await;
    match leased_err {
      Err(RpcErr::Status { code, msg }) => {
        assert_eq!(code, ERR_STALE_EPOCH);
        assert!(matches!(
          decode_err(code, &msg),
          KvRpcErr::StaleEpoch { shard, expected, .. }
            if shard == REMOTE_SHARD && expected == env.grant2.epoch
        ));
      }
      other => return Err(format!("expected stale epoch status, got {other:?}").into()),
    }

    let target = env.client.route_shard(REMOTE_SHARD, env.now.get())?;
    let budget = env.client.call_budget(None)?;
    let client_err = env
      .client
      .txn_batch_get_leased_with_budget(target, stale_leased_req, budget)
      .await;
    assert!(matches!(
      client_err,
      Err(KvRpcErr::StaleEpoch { shard, expected, .. })
        if shard == REMOTE_SHARD && expected == env.grant2.epoch
    ));

    reader.release().await?;
    Ok(())
  })
  .await
}
