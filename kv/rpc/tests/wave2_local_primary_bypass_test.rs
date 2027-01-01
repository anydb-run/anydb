//! Integration tests for local-primary bypass in `KvRpcClient` and `ClusterTxnCoord`.
#![cfg(feature = "server")]

#[path = "support/cluster.rs"]
mod cluster;
#[path = "support/dir.rs"]
mod dir;
#[path = "support/net.rs"]
mod net;
#[path = "support/shard.rs"]
mod shard;

use core::cell::Cell;
use std::{collections::BTreeMap, error::Error, fs, path::PathBuf, rc::Rc, time::Duration};

use anydb_cache_hybrid::HybridCache;
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KvCoverageMember, KvRpcClient, KvRpcErr, KvRpcServer, ShardKvStore,
};
use anydb_kv_shard::{CoverageMember, CoverageRoster, ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseGrant, LeaseSpi, NodeRoleMask};
use anydb_spi_kv::{KeyRange, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{COLOCATION_KEY_TAG, DeadlineMs, NetClass, NodeId, PlaneMask, ShardId};
use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::{HlcClock, HlcTs};
use net::loopback;
use shard::make_shard_mgr;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Store = ShardKvStore<MemObjStore, PlatDriver, SharedWallClock>;
type LeaseCli = ShardLeaseClient<MemObjStore, PlatDriver, HybridCache<PlatDriver>, AutoPumpDriver>;

const LOCAL_SHARD_A: ShardId = ShardId(0);
const LOCAL_SHARD_B: ShardId = ShardId(1);
const REMOTE_SHARD: ShardId = ShardId(2);
const LATEST: HlcTs = HlcTs::new(u64::MAX, u32::MAX);

struct Rig {
  dir: PathBuf,
  now: Rc<Cell<u64>>,
  clock: Rc<HlcClock<SharedWallClock>>,
  mgr1: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  mgr2: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  grants: [LeaseGrant; 3],
  client: Rc<KvRpcClient<PlatDriver, Store>>,
  task2: Option<JoinHandle<()>>,
}

impl Drop for Rig {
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

fn build_topo(grants: &[LeaseGrant]) -> TestResult<TopoView> {
  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
    let eps = single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL)?;
    topo.join_member(id, 1, eps, NodeRoleMask::DATA, DeadlineMs(id.0))?;
    topo.activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))?;
  }
  for grant in grants {
    let ov = OwnerOverride {
      owner: grant.owner,
      epoch: grant.epoch,
      expire_ms: None,
      reason: OverrideReason::Failover,
    };
    topo.set_shard_override_at_ver(grant.shard, ov, topo.ver())?;
  }
  Ok(topo)
}

async fn setup_rig(tag: &str) -> TestResult<Rig> {
  let dir = next_test_dir(tag);
  let now = Rc::new(Cell::new(10_000));
  let obj = MemObjStore::new();
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let drv = |id| -> TestResult<AutoPumpDriver> {
    Ok(AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(id)).ok_or("missing consensus peer")?,
    })
  };
  let mgr1 = make_shard_mgr(&dir, 1, obj.clone(), Rc::clone(&now)).await;
  let mgr2 = make_shard_mgr(&dir, 2, obj, Rc::clone(&now)).await;
  let mut lc1: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr1), drv(1)?);
  let mut lc2: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr2), drv(2)?);
  let g0 = lc1.acquire(LOCAL_SHARD_A).await?;
  let g1 = lc1.acquire(LOCAL_SHARD_B).await?;
  let g2 = lc2.acquire(REMOTE_SHARD).await?;
  let grants = [g0, g1, g2];

  let roster = CoverageRoster {
    coverage_ver: 1,
    member_li: vec![cov_member(1), cov_member(2)],
  };
  mgr1
    .set_coverage_roster(LOCAL_SHARD_A, g0.epoch, roster.clone())
    .await?;
  mgr1
    .set_coverage_roster(LOCAL_SHARD_B, g1.epoch, roster.clone())
    .await?;
  mgr2
    .set_coverage_roster(REMOTE_SHARD, g2.epoch, roster)
    .await?;

  let topo = build_topo(&grants)?;
  let ep2 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )?;
  let addr2 = ep2.local_addr()?;
  let store2 = ShardKvStore::with_clock(Rc::clone(&mgr2), Rc::clone(&clock), Rc::clone(&now));
  let srv2 = KvRpcServer::new(ep2, store2);
  let task2 = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let ep_cli = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )?;
  let store1 = ShardKvStore::with_clock(Rc::clone(&mgr1), Rc::clone(&clock), Rc::clone(&now));
  let client = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 3, topo)?,
    store1,
    Duration::from_secs(2),
    2,
  ));
  client.add_peer(NodeId(2), RpcClient::new(ep_cli.connect(addr2).await?));

  Ok(Rig {
    dir,
    now,
    clock,
    mgr1,
    mgr2,
    grants,
    client,
    task2: Some(task2),
  })
}

fn find_key_for_shard(
  client: &KvRpcClient<PlatDriver, Store>,
  prefix: u8,
  shard: ShardId,
  now_ms: u64,
) -> TestResult<Vec<u8>> {
  if prefix == COLOCATION_KEY_TAG {
    return Err("prefix reserved".into());
  }
  for i in 0..=u8::MAX {
    let key = vec![prefix, i];
    if client
      .route_key(&key, now_ms)
      .is_ok_and(|t| t.shard == shard)
    {
      return Ok(key);
    }
  }
  Err("no key found for shard".into())
}

fn find_colocated_range_for_shard(
  client: &KvRpcClient<PlatDriver, Store>,
  shard: ShardId,
  now_ms: u64,
) -> TestResult<(Vec<u8>, Vec<u8>)> {
  for tag in 0..=u8::MAX {
    let start = vec![COLOCATION_KEY_TAG, 1, tag, 0x01];
    let end = vec![COLOCATION_KEY_TAG, 1, tag, 0x09];
    if client
      .route_key(&start, now_ms)
      .is_ok_and(|t| t.shard == shard)
    {
      return Ok((start, end));
    }
  }
  Err("no colocated key found for shard".into())
}

#[hio::test]
async fn wave2_kv_rpc_local_primary_bypass_zero_rpc_and_mvcc_consistency() -> TestResult {
  let rig = setup_rig("bypass-mvcc").await?;
  let coord = ClusterTxnCoord::new(
    Rc::clone(&rig.client),
    Rc::clone(&rig.clock),
    Rc::clone(&rig.now),
  )
  .with_coverage_member(rpc_member(1));

  let now_ms = rig.now.get();
  let k0 = find_key_for_shard(&rig.client, b'a', LOCAL_SHARD_A, now_ms)?;
  let k1 = find_key_for_shard(&rig.client, b'b', LOCAL_SHARD_B, now_ms)?;
  let k2 = find_key_for_shard(&rig.client, b'c', REMOTE_SHARD, now_ms)?;
  let (k_coloc, k_coloc_end) = find_colocated_range_for_shard(&rig.client, LOCAL_SHARD_A, now_ms)?;

  let f0 = ShardFence::new(LOCAL_SHARD_A, NodeId(1), rig.grants[0].epoch);
  let f1 = ShardFence::new(LOCAL_SHARD_B, NodeId(1), rig.grants[1].epoch);
  let f2 = ShardFence::new(REMOTE_SHARD, NodeId(2), rig.grants[2].epoch);

  // Seed v1 across local shards.
  let t1 = coord
    .commit_items(anydb_kv_rpc::TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts: rig.clock.now()?,
      lock_ts_map: BTreeMap::new(),
      fence_li: vec![f0, f1],
      item_li: vec![
        WriteItem {
          key: k0.clone(),
          op: WriteOp::Put(b"v1-a".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: k1.clone(),
          op: WriteOp::Put(b"v1-b".to_vec()),
          cond: WriteCond::None,
        },
      ],
      txn_source: 0,
      deadline: None,
    })
    .await?
    .commit_ts;
  let snap_before_v2 = rig.clock.now()?;
  assert!(snap_before_v2 >= t1);

  // Seed v2 on local shard A and remote shard C.
  let _t2 = coord
    .commit_items(anydb_kv_rpc::TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts: rig.clock.now()?,
      lock_ts_map: BTreeMap::new(),
      fence_li: vec![f0, f2],
      item_li: vec![
        WriteItem {
          key: k0.clone(),
          op: WriteOp::Put(b"v2-a".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: k2.clone(),
          op: WriteOp::Put(b"v2-c".to_vec()),
          cond: WriteCond::None,
        },
      ],
      txn_source: 0,
      deadline: None,
    })
    .await?
    .commit_ts;

  // Multi-shard local-only reads bypass remote RPC completely.
  let rpc_before = rig.client.remote_rpc_cnt();
  let local_before = rig.client.local_hit_cnt();
  let latest_local = coord
    .batch_get_unpinned_fast(&[&k0, &k1], LATEST, None)
    .await?;
  assert_eq!(
    latest_local,
    vec![Some(b"v2-a".to_vec()), Some(b"v1-b".to_vec())]
  );
  assert_eq!(rig.client.remote_rpc_cnt(), rpc_before);
  assert!(rig.client.local_hit_cnt() >= local_before + 2);

  // Historical snapshot read on local shards sees v1 with 0 remote RPCs.
  let rpc_before = rig.client.remote_rpc_cnt();
  let hist_local = coord
    .batch_get_at(&[&k0, &k1], snap_before_v2, None)
    .await?;
  assert_eq!(
    hist_local,
    vec![Some(b"v1-a".to_vec()), Some(b"v1-b".to_vec())]
  );
  assert_eq!(rig.client.remote_rpc_cnt(), rpc_before);

  // Seed a colocated key on local shard A via single-bucket local fast path.
  let _t_coloc = coord
    .commit_items(anydb_kv_rpc::TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts: rig.clock.now()?,
      lock_ts_map: BTreeMap::new(),
      fence_li: vec![f0],
      item_li: vec![WriteItem {
        key: k_coloc.clone(),
        op: WriteOp::Put(b"v2-coloc".to_vec()),
        cond: WriteCond::None,
      }],
      txn_source: 0,
      deadline: None,
    })
    .await?
    .commit_ts;

  // Single-shard local colocated scan bypasses remote RPC completely.
  let rpc_before = rig.client.remote_rpc_cnt();
  let local_before = rig.client.local_hit_cnt();
  let (pairs, has_more) = coord
    .scan_page(
      &KeyRange::forward(k_coloc.as_slice(), k_coloc_end.as_slice(), 10),
      LATEST,
      None,
    )
    .await?;
  assert!(!has_more);
  assert_eq!(pairs.len(), 1);
  assert_eq!(pairs[0].key, k_coloc);
  assert_eq!(pairs[0].val, b"v2-coloc");
  assert_eq!(rig.client.remote_rpc_cnt(), rpc_before);
  assert_eq!(rig.client.local_hit_cnt(), local_before + 1);

  // Unbounded non-colocated scan fans out across all shards (local bypass + 1 remote RPC).
  let rpc_before = rig.client.remote_rpc_cnt();
  let local_before = rig.client.local_hit_cnt();
  let (all_pairs, has_more) = coord
    .scan_page(&KeyRange::forward(k0.as_slice(), [], 10), LATEST, None)
    .await?;
  assert!(!has_more);
  assert!(all_pairs.iter().any(|p| p.key == k0 && p.val == b"v2-a"));
  assert!(all_pairs.iter().any(|p| p.key == k1 && p.val == b"v1-b"));
  assert!(all_pairs.iter().any(|p| p.key == k2 && p.val == b"v2-c"));
  assert_eq!(rig.client.remote_rpc_cnt(), rpc_before + 1);
  assert!(rig.client.local_hit_cnt() >= local_before + 2);

  // Mixed local + remote batch only sends remote RPC for the remote shard.
  let rpc_before = rig.client.remote_rpc_cnt();
  let local_before = rig.client.local_hit_cnt();
  let mixed = coord
    .batch_get_unpinned_fast(&[&k0, &k1, &k2], LATEST, None)
    .await?;
  assert_eq!(
    mixed,
    vec![
      Some(b"v2-a".to_vec()),
      Some(b"v1-b".to_vec()),
      Some(b"v2-c".to_vec()),
    ]
  );
  assert_eq!(rig.client.remote_rpc_cnt(), rpc_before + 1);
  assert!(rig.client.local_hit_cnt() >= local_before + 2);

  // Draining local shard A fails leased read closed.
  let mut reader = coord.open_reader(snap_before_v2, 5_000)?;
  let first = reader.get(&k0, None).await?;
  assert_eq!(first, Some(b"v1-a".to_vec()));
  rig.mgr1.drain_shard(LOCAL_SHARD_A).await?;
  let err = reader.get(&k0, None).await;
  assert!(matches!(err, Err(KvRpcErr::NotHeld(s)) if s == LOCAL_SHARD_A));
  let _ = reader.release().await;

  // Verify mgr2 still holds remote shard cleanly.
  assert!(rig.mgr2.lease(REMOTE_SHARD).is_some());
  Ok(())
}
