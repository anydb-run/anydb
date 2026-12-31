//! Exercise real remote prewrite and takeover on the default transaction shard path.

#[path = "support/cluster.rs"]
mod cluster;
#[path = "support/dir.rs"]
mod dir;
#[path = "support/net.rs"]
mod net;
#[path = "support/shard.rs"]
mod shard;

use core::cell::Cell;
use std::{error::Error, fs, rc::Rc, time::Duration};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  KvLocalStore, KvRpcClient, KvRpcErr, KvRpcServer, KvTxnCommitReq, KvTxnPrepareItem,
  KvTxnPrepareReq, ShardKvStore,
};
use anydb_kv_shard::ShardLeaseClient;
use anydb_kv_txn::{encode_user_end, encode_user_prefix};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseSpi, NodeRoleMask};
use anydb_spi_kv::{WriteCond, WriteOp};
use anydb_spi_type::{DeadlineMs, NetClass, NodeId, PlaneMask, ShardId};
use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::{HlcClock, HlcTs};
use net::loopback;
use shard::make_shard_mgr;

const KEY: [&[u8]; 3] = [b"a", b"a\0", b"a\x01"];
const SHARD: ShardId = ShardId(0);

fn prepare(txn_id: u64, start: HlcTs, cond: WriteCond) -> KvTxnPrepareReq {
  KvTxnPrepareReq {
    shard_id: SHARD.0,
    epoch: None,
    txn_id,
    start_ms: start.physical_ms,
    start_log: start.logical,
    primary_key: KEY[0].to_vec(),
    is_primary: true,
    lock_ttl_ms: 5_000,
    item_li: vec![KvTxnPrepareItem::from_parts(
      KEY[0].to_vec(),
      WriteOp::Put(vec![4]),
      cond,
      0,
      start,
    )],
  }
}

#[hio::test]
async fn ur7_01_remote_prewrite_and_takeover() -> Result<(), Box<dyn Error>> {
  Box::pin(run_ur7_01_remote_prewrite_and_takeover()).await
}

async fn run_ur7_01_remote_prewrite_and_takeover() -> Result<(), Box<dyn Error>> {
  let dir = next_test_dir("ur7-01");
  let now = Rc::new(Cell::new(10_000));
  let obj = MemObjStore::new();
  let local = Box::pin(make_shard_mgr(&dir, 1, obj.clone(), Rc::clone(&now))).await;
  let remote = Box::pin(make_shard_mgr(&dir, 2, obj, Rc::clone(&now))).await;
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let local_store = ShardKvStore::with_clock(Rc::clone(&local), Rc::clone(&clock), Rc::clone(&now));
  let remote_store =
    ShardKvStore::with_clock(Rc::clone(&remote), Rc::clone(&clock), Rc::clone(&now));
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut lease1 = ShardLeaseClient::new(
    local,
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).ok_or("missing node 1")?,
    },
  );
  let mut lease2 = ShardLeaseClient::new(
    Rc::clone(&remote),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(2)).ok_or("missing node 2")?,
    },
  );
  let grant = Box::pin(lease2.acquire(SHARD))
    .await
    .map_err(|err| format!("initial owner acquire: {err:?}"))?;
  // Anchor the witness TTL on node 1 before advancing its monotonic clock.
  let view = Box::pin(lease1.authoritative_sync_view(SHARD))
    .await?
    .ok_or("missing initial lease")?;
  let observed = view.serviceable.ok_or("initial owner is not serviceable")?;
  assert_eq!((observed.owner, observed.epoch), (NodeId(2), grant.epoch));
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
  topo.set_shard_override_at_ver(
    SHARD,
    OwnerOverride {
      owner: NodeId(2),
      epoch: grant.epoch,
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    topo.ver(),
  )?;
  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )?;
  let addr = ep.local_addr()?;
  let server = KvRpcServer::new(ep, remote_store);
  let task = spawn_local(async move {
    let _ = server.serve().await;
  });
  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )?;
  let client: KvRpcClient<PlatDriver, _> = KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 1, topo)?,
    local_store.clone(),
    Duration::from_secs(2),
    2,
  );
  client.add_peer(NodeId(2), RpcClient::new(Box::pin(ep.connect(addr)).await?));

  let old = clock.now()?;
  for (key, val) in KEY.into_iter().zip([1, 2, 3]) {
    Box::pin(client.put(key.to_vec(), vec![val], now.get())).await?;
  }
  let engine = remote.engine_live(SHARD)?;
  Box::pin(engine.flush()).await?;
  for reverse in [false, true] {
    let row = Box::pin(client.scan(b"a", b"b", reverse, 3, now.get())).await?;
    assert_eq!(row.len(), 3);
    for (i, pair) in row.iter().enumerate() {
      assert_eq!(pair.key, KEY[if reverse { 2 - i } else { i }]);
    }
  }
  let before = client.remote_rpc_cnt();
  assert_eq!(
    Box::pin(client.txn_prepare(
      KEY[0],
      prepare(701, clock.now()?, WriteCond::IfAbsent),
      now.get()
    ))
    .await,
    Err(KvRpcErr::AlreadyExists)
  );
  assert_eq!(
    Box::pin(client.txn_prepare(KEY[0], prepare(702, old, WriteCond::None), now.get())).await,
    Err(KvRpcErr::Conflict)
  );
  assert!(client.remote_rpc_cnt() >= before + 2);
  let versions = Box::pin(engine.scan(
    &encode_user_prefix(KEY[0]),
    &encode_user_end(KEY[0]),
    false,
    8,
  ))
  .await?;
  assert_eq!(versions.len(), 1);
  let start = clock.now()?;
  Box::pin(client.txn_prepare(KEY[0], prepare(703, start, WriteCond::IfPresent), now.get()))
    .await?;
  let commit = clock.now()?;
  Box::pin(client.txn_commit(
    KEY[0],
    KvTxnCommitReq {
      shard_id: SHARD.0,
      epoch: Some(grant.epoch.0),
      txn_id: 703,
      start_ms: start.physical_ms,
      start_log: start.logical,
      commit_ms: commit.physical_ms,
      commit_log: commit.logical,
    },
    now.get(),
  ))
  .await?;
  assert_eq!(
    Box::pin(client.get(KEY[0], now.get())).await?,
    Some(vec![4])
  );
  // The new owner must combine the flushed prefix set with the unflushed 2PC commit in WAL.
  now.set(2_000_000);
  let next = Box::pin(lease1.acquire(SHARD))
    .await
    .map_err(|err| format!("takeover after TTL: {err:?}"))?;
  assert_eq!(next.owner, NodeId(1));
  assert!(next.epoch > grant.epoch);
  for (key, val) in KEY.into_iter().zip([4, 2, 3]) {
    assert_eq!(
      Box::pin(local_store.get(SHARD, Some(next.epoch), key)).await?,
      Some(vec![val])
    );
  }
  task.abort();
  fs::remove_dir_all(dir)?;
  Ok(())
}
