//! A rejected participant timestamp must not strand a successful 2PC prepare.

use core::cell::Cell;
use std::{collections::BTreeMap, fs, path::PathBuf, rc::Rc, time::Duration};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{ClusterTxnCoord, KvRpcClient, KvRpcErr, ShardKvStore, TxnCommitCtx};
use anydb_kv_shard::ShardLeaseClient;
use anydb_kv_txn::{
  TxnDecision, decode_mvcc_val, decode_txn_record, encode_intent_key, encode_mvcc_key,
  encode_txn_key,
};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseSpi, NodeRoleMask};
use anydb_spi_kv::{ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, NetClass, NodeId, PlaneMask, ShardId};
use hio::PlatDriver;
use hlc_clock::{HlcClock, HlcErr, HlcTs};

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

use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use net::loopback;
use roster::install_test_roster;
use shard::make_shard_mgr;

const OWNER: NodeId = NodeId(1);
const OWNER_MS: u64 = 10_000;
const DRIFT_MS: u64 = 500;
const READER_MS: u64 = OWNER_MS + DRIFT_MS;
const WRITER_MS: u64 = 9_900;
const VALUE: &[u8] = b"retry";

struct TempDir(PathBuf);

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn clock(ms: u64) -> Rc<HlcClock<SharedWallClock>> {
  Rc::new(HlcClock::new(SharedWallClock(Rc::new(Cell::new(ms))), DRIFT_MS).unwrap())
}

#[hio::test]
async fn st1_05_clock_drift_after_prepare_aborts_both_shards_before_returning() {
  let dir = TempDir(next_test_dir("st1-05-drift"));
  let now = Rc::new(Cell::new(OWNER_MS));
  let mgr = make_shard_mgr(&dir.0, OWNER.0, MemObjStore::new(), Rc::clone(&now)).await;
  let cluster = MemConsensusCluster::new(&[OWNER, NodeId(2), NodeId(3)]);
  let mut lease = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      inner: cluster.driver(OWNER).unwrap(),
      cluster,
    },
  );
  let mut topo = TopoView::default();
  topo
    .join_member(
      OWNER,
      1,
      single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
      NodeRoleMask::DATA,
      DeadlineMs(1),
    )
    .unwrap();
  topo
    .activate_member(OWNER, 1, NodeRoleMask::DATA, DeadlineMs(2))
    .unwrap();
  for shard in [ShardId(0), ShardId(1)] {
    let grant = lease.acquire(shard).await.unwrap();
    install_test_roster(&mgr, shard, grant.epoch, &[1]).await;
    topo
      .set_shard_override_at_ver(
        shard,
        OwnerOverride {
          owner: OWNER,
          epoch: grant.epoch,
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        topo.ver(),
      )
      .unwrap();
  }
  let owner = clock(OWNER_MS);
  let store = ShardKvStore::with_clock(Rc::clone(&mgr), Rc::clone(&owner), Rc::clone(&now));
  let client = Rc::new(KvRpcClient::<PlatDriver, _>::new(
    ClusterRouter::new(OWNER, 2, topo).unwrap(),
    store,
    Duration::from_secs(2),
    2,
  ));
  let fence = |key: &[u8]| {
    let route = client.route_key(key, OWNER_MS).unwrap();
    ShardFence::new(route.shard, route.owner, route.shard_epoch.unwrap())
  };
  let primary = b"p".as_slice();
  let secondary = (0..512)
    .map(|i| format!("q{i}").into_bytes())
    .find(|key| fence(key).shard != fence(primary).shard)
    .expect("two distinct shards");
  let key_li = [primary, secondary.as_slice()];
  let coord = |hlc| ClusterTxnCoord::new(Rc::clone(&client), hlc, Rc::clone(&now));
  let fast = clock(READER_MS);
  let reader = coord(Rc::clone(&fast));
  let snapshot = fast.now().unwrap();
  assert_eq!(snapshot, HlcTs::new(READER_MS, 0));
  assert_eq!(reader.get_at(primary, snapshot).await.unwrap(), None);
  assert_eq!(owner.last().physical_ms, READER_MS);

  let write = |txn_id, start_ts, value: &[u8]| TxnCommitCtx {
    txn_id,
    start_ts,
    lock_ts_map: BTreeMap::new(),
    fence_li: key_li.map(fence).to_vec(),
    item_li: key_li
      .iter()
      .map(|key| WriteItem {
        key: key.to_vec(),
        op: WriteOp::Put(value.to_vec()),
        cond: WriteCond::IfAbsent,
      })
      .collect(),
    txn_source: 0,
    deadline: None,
  };
  let slow = clock(WRITER_MS);
  let writer = coord(Rc::clone(&slow));
  let txn_id = writer.alloc_txn_id();
  let start = slow.now().unwrap();
  let err = writer
    .commit_items(write(txn_id, start, b"discard"))
    .await
    .unwrap_err();
  let drift = HlcErr::ClockDriftExceeded {
    remote_ms: READER_MS,
    local_ms: WRITER_MS,
    max_drift_ms: DRIFT_MS,
  };
  assert_eq!(err, KvRpcErr::Internal(drift.to_string().into()));
  assert_eq!(writer.cross_shard_2pc_cnt(), 1);

  // Inspect the LSM directly: a coordinator read could resolve an expired
  // intent. An abort without a prior prepare would have an empty key list.
  let txn_key = encode_txn_key(start, txn_id);
  let mut state = Vec::new();
  for key in key_li {
    let engine = mgr.engine_live(fence(key).shard).unwrap();
    let raw = engine
      .get(&txn_key)
      .await
      .unwrap()
      .expect("missing transaction record");
    let record = decode_txn_record(&raw).unwrap();
    assert_eq!(record.primary_key, primary);
    assert_eq!(record.is_primary, key == primary);
    assert_eq!(record.key_li, [key.to_vec()]);
    let locked = engine.get(&encode_intent_key(key)).await.unwrap().is_some();
    state.push((record.decision, locked));
  }
  assert_eq!(state, [(TxnDecision::Aborted, false); 2]);

  // No TTL advance, unlock request or intervening RPC read.
  let normal = clock(OWNER_MS);
  let retry = coord(Rc::clone(&normal));
  let committed = retry
    .commit_items(write(retry.alloc_txn_id(), normal.now().unwrap(), VALUE))
    .await
    .unwrap();
  assert!(committed.commit_ts > snapshot);
  for key in key_li {
    let engine = mgr.engine_live(fence(key).shard).unwrap();
    let raw = engine
      .get(&encode_mvcc_key(key, committed.commit_ts))
      .await
      .unwrap()
      .expect("missing retry value");
    assert_eq!(decode_mvcc_val(&raw), Some(Some(VALUE)));
  }
}
