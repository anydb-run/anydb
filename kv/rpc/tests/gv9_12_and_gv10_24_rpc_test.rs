//! Regression tests for `GV9_12` (`TxnCommitCtx` -> `KvTxnPrepareItem` -> `ShardKvStore` `u64`
//! `txn_source` preservation) and `GV10_24` (`ShardKvStore::with_clock` / `with_lock_clock_ms`).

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

use core::{cell::Cell, error::Error, time::Duration};
use std::{collections::BTreeMap, fs, rc::Rc};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KV_WIRE_VERSION, KvLocalStore, KvRpcClient, KvRpcServer, ShardKvStore,
  TxnCommitCtx,
};
use anydb_kv_shard::ShardLeaseClient;
use anydb_kv_txn::decode_mvcc_val_with_source;
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseSpi, NodeRoleMask};
use anydb_spi_kv::{ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::HlcClock;
use net::loopback;
use roster::install_test_roster;
use shard::make_shard_mgr;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[hio::test]
async fn gv9_12_and_gv10_24_wide_txn_source_and_isolated_lock_clock() -> TestResult {
  let dir = next_test_dir("gv9-12-gv10-24");
  let obj = MemObjStore::new();
  let hlc_wall = Rc::new(Cell::new(100_000_u64));
  let hlc = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&hlc_wall)), 500)?);
  let store_mono = Rc::new(Cell::new(1_000_u64));
  let lock_mono = Rc::new(Cell::new(1_000_u64));

  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
    topo.join_member(
      id,
      1,
      single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL)?,
      NodeRoleMask::DATA,
      DeadlineMs(id.0),
    )?;
    topo.activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))?;
  }
  let ver = topo.ver();
  topo.set_shard_override_at_ver(
    ShardId(0),
    OwnerOverride {
      owner: NodeId(2),
      epoch: Epoch(1),
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    ver,
  )?;

  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mgr1 = make_shard_mgr(&dir, 1, obj.clone(), Rc::clone(&store_mono)).await;
  let mgr2 = make_shard_mgr(&dir, 2, obj.clone(), Rc::clone(&store_mono)).await;
  let mut lc2 = ShardLeaseClient::new(
    Rc::clone(&mgr2),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(2)).ok_or("missing driver 2")?,
    },
  );
  let g2 = lc2.acquire(ShardId(0)).await?;
  install_test_roster(&mgr2, ShardId(0), g2.epoch, &[1]).await;

  let store1: ShardKvStore<MemObjStore, PlatDriver, SharedWallClock> =
    ShardKvStore::with_clock(Rc::clone(&mgr1), Rc::clone(&hlc), Rc::clone(&store_mono))
      .with_lock_clock_ms(Rc::clone(&lock_mono));
  let store2: ShardKvStore<MemObjStore, PlatDriver, SharedWallClock> =
    ShardKvStore::with_clock(Rc::clone(&mgr2), Rc::clone(&hlc), Rc::clone(&store_mono))
      .with_lock_clock_ms(Rc::clone(&lock_mono));

  let ep2 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )?;
  let addr2 = ep2.local_addr()?;
  let srv2 = KvRpcServer::new(ep2, store2.clone());
  let task = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 99)).with_mode(PlainMode::Crc32c),
  )?;
  let client: Rc<KvRpcClient<PlatDriver, _>> = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 1, topo)?,
    store1,
    Duration::from_secs(2),
    2,
  ));
  client.add_peer(NodeId(2), RpcClient::new(cli_ep.connect(addr2).await?));
  let coord = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&hlc), Rc::clone(&store_mono));

  // GV9_12: commit with txn_source = 256 and u64::MAX over RPC and verify stored MVCC value
  // preserves wide txn_source without truncating 256 -> 0.
  let fence = ShardFence::new(ShardId(0), g2.owner, g2.epoch);
  let k256 = b"gv9-12-k256".to_vec();
  let kmax = b"gv9-12-kmax".to_vec();
  let res256 = coord
    .commit_items(TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts: hlc.now()?,
      lock_ts_map: BTreeMap::new(),
      fence_li: vec![fence],
      item_li: vec![WriteItem {
        key: k256.clone(),
        op: WriteOp::Put(b"v256".to_vec()),
        cond: WriteCond::None,
      }],
      txn_source: 256,
      deadline: None,
    })
    .await?;
  let res_max = coord
    .commit_items(TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts: hlc.now()?,
      lock_ts_map: BTreeMap::new(),
      fence_li: vec![fence],
      item_li: vec![WriteItem {
        key: kmax.clone(),
        op: WriteOp::Put(b"vmax".to_vec()),
        cond: WriteCond::None,
      }],
      txn_source: u64::MAX,
      deadline: None,
    })
    .await?;

  let eng = mgr2.engine(ShardId(0), store_mono.get())?;
  let mvcc_256 = eng
    .get(&anydb_kv_txn::encode_mvcc_key(&k256, res256.commit_ts))
    .await?
    .ok_or("missing k256 mvcc entry")?;
  assert_eq!(
    decode_mvcc_val_with_source(&mvcc_256),
    Some((Some(b"v256".as_slice()), 256))
  );
  let mvcc_max = eng
    .get(&anydb_kv_txn::encode_mvcc_key(&kmax, res_max.commit_ts))
    .await?
    .ok_or("missing kmax mvcc entry")?;
  assert_eq!(
    decode_mvcc_val_with_source(&mvcc_max),
    Some((Some(b"vmax".as_slice()), u64::MAX))
  );

  // GV10_24: advancing `lock_mono` expires pessimistic locks independently of `store_mono` / `hlc_wall`.
  let lock_key = b"gv10-24-lock".to_vec();
  let _ = store2
    .txn_lock(
      ShardId(0),
      Some(g2.epoch),
      anydb_kv_rpc::KvTxnLockReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: 0,
        epoch: Some(g2.epoch.0),
        txn_id: 777,
        key_li: vec![lock_key.clone()],
        primary_key: lock_key.clone(),
        mode: anydb_kv_rpc::LOCK_MODE_EXCLUSIVE,
        wait: anydb_kv_rpc::LOCK_WAIT_NO_WAIT,
        lease_ttl_ms: 1_000,
      },
      None,
    )
    .await?;
  assert_eq!(store2.active_lock_cnt(), 1);
  // Advance store_mono + hlc_wall while lock_mono stays below TTL -> lock remains active.
  store_mono.set(1_500);
  hlc_wall.set(105_000);
  assert_eq!(store2.active_lock_cnt(), 1);
  // Advance lock_mono past TTL -> lock expires independently of store_mono.
  lock_mono.set(2_001);
  assert_eq!(store2.active_lock_cnt(), 0);

  task.abort();
  let _ = fs::remove_dir_all(dir);
  Ok(())
}
