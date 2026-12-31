//! A served snapshot must remain closed to later commits from slower clocks.

use core::{
  cell::Cell,
  pin::pin,
  task::{Context, Waker},
};
use std::{collections::BTreeMap, fs, path::PathBuf, rc::Rc, time::Duration};

use anydb_cache_hybrid::HybridCache;
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KvRpcClient, KvRpcErr, KvTxnCommitReq, KvTxnPrepareItem, KvTxnPrepareReq,
  ShardKvStore, TxnCommitCtx,
};
use anydb_kv_shard::{ShardLeaseClient, ShardMgr};
use anydb_kv_txn::{TxnStatus, participant_status};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseGrant, LeaseSpi, NodeRoleMask};
use anydb_spi_kv::{KeyRange, KeyVersion, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{PlatDriver, time::timeout};
use hlc_clock::{HlcClock, HlcTs};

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
const SHARD: ShardId = ShardId(0);
const KEY: &[u8] = b"local-fast";
const VALUE: &[u8] = b"written";
const WALL: u64 = 10_000;
const BUDGET: Duration = Duration::from_secs(2);

type Store = ShardKvStore<MemObjStore, PlatDriver, SharedWallClock>;
type Coord = ClusterTxnCoord<PlatDriver, Store, SharedWallClock>;
type Lease = ShardLeaseClient<MemObjStore, PlatDriver, HybridCache<PlatDriver>, AutoPumpDriver>;

fn clock(ms: u64) -> Rc<HlcClock<SharedWallClock>> {
  Rc::new(HlcClock::new(SharedWallClock(Rc::new(Cell::new(ms))), 500).unwrap())
}

struct Cluster {
  dir: PathBuf,
  obj: MemObjStore,
  witness: MemConsensusCluster,
  now: Rc<Cell<u64>>,
}

impl Cluster {
  fn new() -> Self {
    Self {
      dir: next_test_dir("st1-05"),
      obj: MemObjStore::new(),
      witness: MemConsensusCluster::new(&[OWNER, NodeId(2), NodeId(3)]),
      now: Rc::new(Cell::new(WALL)),
    }
  }

  async fn node(&self, id: NodeId, count: u32) -> Node {
    let mgr = make_shard_mgr(&self.dir, id.0, self.obj.clone(), Rc::clone(&self.now)).await;
    let mut lease = ShardLeaseClient::new(
      Rc::clone(&mgr),
      AutoPumpDriver {
        inner: self.witness.driver(id).unwrap(),
        cluster: self.witness.clone(),
      },
    );
    let mut topo = TopoView::default();
    topo
      .join_member(
        id,
        1,
        single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(1),
      )
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(2))
      .unwrap();
    let mut grant_li = Vec::new();
    for sid in 0..u64::from(count) {
      let shard = ShardId(sid);
      let grant = lease.acquire(shard).await.unwrap();
      install_test_roster(&mgr, shard, grant.epoch, &[id.0]).await;
      topo
        .set_shard_override_at_ver(
          shard,
          OwnerOverride {
            owner: id,
            epoch: grant.epoch,
            expire_ms: None,
            reason: OverrideReason::Failover,
          },
          topo.ver(),
        )
        .unwrap();
      grant_li.push(grant);
    }
    // Never share the participant clock with the reader or the writer.
    let store = ShardKvStore::with_clock(Rc::clone(&mgr), clock(WALL), Rc::clone(&self.now));
    let client = Rc::new(KvRpcClient::new(
      ClusterRouter::new(id, count, topo).unwrap(),
      store,
      BUDGET,
      2,
    ));
    Node {
      mgr,
      lease,
      grant_li,
      client,
      now: Rc::clone(&self.now),
    }
  }
}

impl Drop for Cluster {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.dir);
  }
}

struct Node {
  mgr: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  lease: Lease,
  grant_li: Vec<LeaseGrant>,
  client: Rc<KvRpcClient<PlatDriver, Store>>,
  now: Rc<Cell<u64>>,
}

impl Node {
  fn coord(&self, hlc: &Rc<HlcClock<SharedWallClock>>) -> Coord {
    ClusterTxnCoord::new(
      Rc::clone(&self.client),
      Rc::clone(hlc),
      Rc::clone(&self.now),
    )
  }

  fn write(&self, coord: &Coord, start_ts: HlcTs, key_li: &[&[u8]]) -> TxnCommitCtx {
    let mut fence_li = Vec::new();
    let mut item_li = Vec::new();
    for key in key_li {
      let t = self.client.route_key(key, self.now.get()).unwrap();
      fence_li.push(ShardFence::new(t.shard, t.owner, t.shard_epoch.unwrap()));
      item_li.push(WriteItem {
        key: key.to_vec(),
        op: WriteOp::Put(VALUE.to_vec()),
        cond: WriteCond::None,
      });
    }
    TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts,
      lock_ts_map: BTreeMap::new(),
      fence_li,
      item_li,
      txn_source: 0,
      deadline: None,
    }
  }

  fn key_pair(&self) -> [Vec<u8>; 2] {
    let first = b"p".to_vec();
    let route = |key: &[u8]| self.client.route_key(key, self.now.get()).unwrap().shard;
    let second = (0..512)
      .map(|i| format!("q{i}").into_bytes())
      .find(|key| route(key) != route(&first))
      .expect("two distinct shards");
    [first, second]
  }
}

#[hio::test]
async fn st1_05_fast_empty_read_stays_empty_after_slow_local_commit() {
  let cluster = Cluster::new();
  let node = cluster.node(OWNER, 1).await;
  assert_eq!(node.grant_li[0].epoch, Epoch(1));
  let fast = clock(10_100);
  let slow = clock(WALL);
  let reader = node.coord(&fast);
  let writer = node.coord(&slow);
  let snapshot = fast.now().unwrap();
  assert_eq!(snapshot, HlcTs::new(10_100, 0));
  assert_eq!(reader.get_at(KEY, snapshot).await.unwrap(), None);

  let write = writer
    .commit_items(node.write(&writer, slow.now().unwrap(), &[KEY]))
    .await
    .unwrap();
  assert_eq!(writer.single_bucket_fast_cnt(), 1);
  assert_eq!(node.client.remote_rpc_cnt(), 0);
  for _ in 0..10_000 {
    assert_eq!(
      reader.get_at(KEY, snapshot).await.unwrap(),
      None,
      "late commit {:?} changed snapshot {snapshot:?}",
      write.commit_ts
    );
  }
  assert!(write.commit_ts > snapshot);
  let causal = slow.now().unwrap();
  assert!(causal > write.commit_ts);
  assert_eq!(
    writer.get_at(KEY, causal).await.unwrap().as_deref(),
    Some(VALUE)
  );
  assert_eq!(node.client.remote_rpc_cnt(), 0);
}

#[hio::test]
async fn st1_05_cold_successor_inherits_the_served_boundary() {
  let cluster = Cluster::new();
  let mut old = cluster.node(OWNER, 1).await;
  let fast = clock(10_100);
  let reader = old.coord(&fast);
  let snapshot = fast.now().unwrap();
  assert_eq!(reader.get_at(KEY, snapshot).await.unwrap(), None);
  let late = old.write(&reader, snapshot, &[KEY]);
  old.lease.revoke(old.grant_li[0]).await.unwrap();

  // The replacement gets new clocks, a new manager and an empty regional cache.
  let new = cluster.node(NodeId(2), 1).await;
  assert!(new.grant_li[0].epoch > old.grant_li[0].epoch);
  assert!(matches!(
    reader.commit_items(late).await,
    Err(KvRpcErr::NotHeld(SHARD) | KvRpcErr::StaleEpoch { .. })
  ));
  let slow = clock(WALL);
  let writer = new.coord(&slow);
  let write = writer
    .commit_items(new.write(&writer, slow.now().unwrap(), &[KEY]))
    .await
    .unwrap();
  assert_eq!(writer.get_at(KEY, snapshot).await.unwrap(), None);
  assert!(write.commit_ts > snapshot);
  assert_eq!(
    writer
      .get_at(KEY, write.commit_ts)
      .await
      .unwrap()
      .as_deref(),
    Some(VALUE)
  );
}

#[hio::test]
async fn st1_05_two_shard_commit_observes_the_later_scan_and_one_timestamp() {
  for (reader_ms, writer_ms) in [(10_100, WALL), (WALL, 10_100)] {
    let cluster = Cluster::new();
    let node = cluster.node(OWNER, 2).await;
    let [primary, secondary] = node.key_pair();
    let fast = clock(reader_ms);
    let slow = clock(writer_ms);
    let reader = node.coord(&fast);
    let writer = node.coord(&slow);
    let snapshot = fast.now().unwrap();
    let range = KeyRange::forward(b"", b"", 8);
    let before = reader.scan_page(&range, snapshot, None).await.unwrap();
    assert!(before.0.is_empty() && !before.1);
    let secondary_snapshot = fast.now().unwrap();
    assert_eq!(
      reader.get_at(&secondary, secondary_snapshot).await.unwrap(),
      None
    );
    let ctx = node.write(&writer, slow.now().unwrap(), &[&primary, &secondary]);
    let result = writer.commit_items(ctx).await.unwrap();
    assert_eq!(writer.cross_shard_2pc_cnt(), 1);
    assert_eq!(
      reader.scan_page(&range, snapshot, None).await.unwrap(),
      before
    );
    assert!(result.commit_ts > secondary_snapshot);
    for key in [primary, secondary] {
      assert_eq!(reader.get_at(&key, secondary_snapshot).await.unwrap(), None);
      let row = reader
        .get_versioned_at(&key, result.commit_ts, None)
        .await
        .unwrap()
        .unwrap();
      assert_eq!(row.version, KeyVersion::from_hlc(result.commit_ts));
      assert_eq!(row.val, VALUE);
    }
  }
}

#[hio::test]
async fn st1_05_unsettled_fast_commit_cannot_cross_a_served_read() {
  let cluster = Cluster::new();
  let node = cluster.node(OWNER, 1).await;
  let slow = clock(WALL);
  let fast = clock(10_100);
  let writer = node.coord(&slow);
  let reader = node.coord(&fast);
  let engine = node.mgr.engine_live(SHARD).unwrap();
  let gate = node
    .client
    .local_store()
    .key_gates()
    .acquire_key_gate_li(SHARD.0, &[KEY.to_vec()])
    .await;
  let ctx = node.write(&writer, slow.now().unwrap(), &[KEY]);
  let mut write = pin!(writer.commit_items(ctx));
  assert!(
    write
      .as_mut()
      .poll(&mut Context::from_waker(Waker::noop()))
      .is_pending()
  );
  let snapshot = fast.now().unwrap();
  assert!(engine.min_in_flight_commit_ts().is_some());
  let observed = timeout(Duration::from_millis(20), reader.get_at(KEY, snapshot)).await;
  drop(gate);
  let committed = timeout(BUDGET, write).await.unwrap().unwrap();
  assert_eq!(engine.min_in_flight_commit_ts(), None);
  let after = reader.get_at(KEY, snapshot).await.unwrap();
  match observed {
    Ok(Ok(before)) => assert_eq!(before, after, "late commit {:?}", committed.commit_ts),
    Ok(Err(err)) => assert!(matches!(err, KvRpcErr::KeyLocked | KvRpcErr::Timeout)),
    Err(_) => {}
  }
  assert_eq!(
    reader
      .get_at(KEY, committed.commit_ts)
      .await
      .unwrap()
      .as_deref(),
    Some(VALUE)
  );
}

#[hio::test]
async fn st1_05_cancelling_before_wal_releases_the_write_registration() {
  let cluster = Cluster::new();
  let node = cluster.node(OWNER, 1).await;
  let slow = clock(WALL);
  let writer = node.coord(&slow);
  let engine = node.mgr.engine_live(SHARD).unwrap();
  let gate = node
    .client
    .local_store()
    .key_gates()
    .acquire_key_gate_li(SHARD.0, &[KEY.to_vec()])
    .await;
  {
    let ctx = node.write(&writer, slow.now().unwrap(), &[KEY]);
    let mut write = pin!(writer.commit_items(ctx));
    assert!(
      write
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
    );
    assert!(engine.min_in_flight_commit_ts().is_some());
  }
  assert_eq!(engine.min_in_flight_commit_ts(), None);
  drop(gate);
  let snapshot = clock(10_100).now().unwrap();
  assert_eq!(
    timeout(BUDGET, writer.get_at(KEY, snapshot))
      .await
      .unwrap()
      .unwrap(),
    None
  );
}

#[hio::test]
async fn st1_05_secondary_first_unknown_primary_and_retry_preserve_decision() {
  let cluster = Cluster::new();
  let node = cluster.node(OWNER, 2).await;
  let [primary, secondary] = node.key_pair();
  let coord = node.coord(&clock(WALL));
  let txn_id = coord.alloc_txn_id();
  let start = HlcTs::new(WALL, 0);
  let prepare = |key: &[u8]| KvTxnPrepareReq {
    shard_id: 0,
    epoch: None,
    txn_id,
    start_ms: start.physical_ms,
    start_log: start.logical,
    primary_key: primary.clone(),
    is_primary: key == primary.as_slice(),
    lock_ttl_ms: 5_000,
    item_li: vec![KvTxnPrepareItem::from_parts(
      key.to_vec(),
      WriteOp::Put(VALUE.to_vec()),
      WriteCond::None,
      0,
      start,
    )],
  };

  let secondary_req = prepare(&secondary);
  node
    .client
    .txn_prepare(&secondary, secondary_req.clone(), WALL)
    .await
    .unwrap();
  let primary_route = node.client.route_key(&primary, WALL).unwrap();
  let engine = node.mgr.engine_live(primary_route.shard).unwrap();
  assert_eq!(
    participant_status(&engine, txn_id, start).await.unwrap(),
    TxnStatus::Unknown
  );
  let snapshot = HlcTs::new(10_100, 0);
  assert_eq!(
    coord.get_at(&secondary, snapshot).await,
    Err(KvRpcErr::KeyLocked)
  );
  assert_eq!(coord.get_at(&primary, snapshot).await.unwrap(), None);
  let mut observed = start;
  for (key, req) in [(&primary, prepare(&primary)), (&secondary, secondary_req)] {
    let ack = node.client.txn_prepare(key, req, WALL).await.unwrap();
    observed = observed.max(HlcTs::new(ack.observed_ms, ack.observed_log));
  }
  let chosen = clock(WALL).observe(observed).unwrap();
  let decision = KvTxnCommitReq {
    shard_id: 0,
    epoch: None,
    txn_id,
    start_ms: start.physical_ms,
    start_log: start.logical,
    commit_ms: chosen.physical_ms,
    commit_log: chosen.logical,
  };
  // Drop the primary response. Recovery must resolve the secondary through
  // that decision, and a duplicate commit must report the exact same version.
  node
    .client
    .txn_commit(&primary, decision.clone(), WALL)
    .await
    .unwrap();
  assert_eq!(coord.get_at(&primary, snapshot).await.unwrap(), None);
  assert!(chosen > snapshot);
  assert_eq!(
    coord.get_at(&secondary, chosen).await.unwrap().as_deref(),
    Some(VALUE)
  );
  for key in [primary, secondary] {
    let ack = node
      .client
      .txn_commit(&key, decision.clone(), WALL)
      .await
      .unwrap();
    assert_eq!(HlcTs::new(ack.commit_ms, ack.commit_log), chosen);
    let row = coord
      .get_versioned_at(&key, chosen, None)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(row.version, KeyVersion::from_hlc(chosen));
  }
}

#[hio::test]
async fn st1_05_waiting_writer_does_not_block_disjoint_reads() {
  let cluster = Cluster::new();
  let node = cluster.node(OWNER, 1).await;
  let slow = clock(WALL);
  let fast = clock(10_100);
  let writer = node.coord(&slow);
  let reader = node.coord(&fast);
  let gate = node
    .client
    .local_store()
    .key_gates()
    .acquire_key_gate_li(SHARD.0, &[KEY.to_vec()])
    .await;
  let ctx = node.write(&writer, slow.now().unwrap(), &[KEY]);
  let mut write = pin!(writer.commit_items(ctx));
  assert!(
    write
      .as_mut()
      .poll(&mut Context::from_waker(Waker::noop()))
      .is_pending()
  );
  let snapshot = fast.now().unwrap();
  let point = timeout(BUDGET, reader.get_at(b"other", snapshot)).await;
  let range = KeyRange::forward(b"other".to_vec(), b"p".to_vec(), 2);
  let scan = timeout(BUDGET, reader.scan_page(&range, snapshot, None)).await;
  drop(gate);
  let committed = timeout(BUDGET, write).await.unwrap().unwrap();
  assert_eq!(point.unwrap().unwrap(), None);
  assert_eq!(
    scan.unwrap().unwrap(),
    reader.scan_page(&range, snapshot, None).await.unwrap()
  );
  assert_eq!(
    reader
      .get_at(KEY, committed.commit_ts)
      .await
      .unwrap()
      .as_deref(),
    Some(VALUE)
  );
}

#[hio::test]
async fn st1_05_has_more_survives_secondary_resolution() {
  for reverse in [false, true] {
    check_has_more(reverse, TailCase::Insert).await;
  }
}

#[hio::test]
async fn st1_05_has_more_checks_a_delete_of_the_only_extra_row() {
  for reverse in [false, true] {
    check_has_more(reverse, TailCase::Delete).await;
  }
}

#[hio::test]
async fn st1_05_has_more_ignores_an_unrelated_lock_before_the_extra_row() {
  for reverse in [false, true] {
    check_has_more(reverse, TailCase::Gap).await;
  }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TailCase {
  Insert,
  Delete,
  Gap,
}

async fn check_has_more(reverse: bool, case: TailCase) {
  let cluster = Cluster::new();
  let node = cluster.node(OWNER, 2).await;
  let hlc = clock(WALL);
  let coord = node.coord(&hlc);

  // Keep all in-range keys together and the primary on a different shard outside [a, d).
  let tail = b"b".to_vec();
  let route = |key: &[u8]| node.client.route_key(key, WALL).unwrap().shard;
  let shard = route(&tail);
  let same_shard = |prefix| {
    (0..512)
      .map(|i| format!("{prefix}{i}").into_bytes())
      .find(|k| route(k) == shard)
      .unwrap()
  };
  let head = same_shard(if reverse { 'c' } else { 'a' });
  let primary = (0..512)
    .map(|i| format!("z{i}").into_bytes())
    .find(|k| route(k) != shard)
    .unwrap();
  coord
    .commit_items(node.write(&coord, hlc.now().unwrap(), &[&head]))
    .await
    .unwrap();
  if case != TailCase::Insert {
    let extra = if case == TailCase::Delete {
      tail.clone()
    } else {
      same_shard(if reverse { 'a' } else { 'c' })
    };
    coord
      .commit_items(node.write(&coord, hlc.now().unwrap(), &[&extra]))
      .await
      .unwrap();
  }
  let txn_id = coord.alloc_txn_id();
  let start = hlc.now().unwrap();
  let mut observed = start;
  for key in [&primary, &tail] {
    let req = KvTxnPrepareReq {
      shard_id: 0,
      epoch: None,
      txn_id,
      start_ms: start.physical_ms,
      start_log: start.logical,
      primary_key: primary.clone(),
      is_primary: key == &primary,
      lock_ttl_ms: 5_000,
      item_li: vec![KvTxnPrepareItem::from_parts(
        key.to_vec(),
        if key == &tail && case == TailCase::Delete {
          WriteOp::Delete
        } else {
          WriteOp::Put(VALUE.to_vec())
        },
        WriteCond::None,
        0,
        start,
      )],
    };
    let ack = node.client.txn_prepare(key, req, WALL).await.unwrap();
    observed = observed.max(HlcTs::new(ack.observed_ms, ack.observed_log));
  }
  let snapshot = hlc.observe(observed).unwrap();
  let decision = KvTxnCommitReq {
    shard_id: 0,
    epoch: None,
    txn_id,
    start_ms: start.physical_ms,
    start_log: start.logical,
    commit_ms: snapshot.physical_ms,
    commit_log: snapshot.logical,
  };
  // In the gap case the undecided insert cannot affect either the first row or has_more.
  if case != TailCase::Gap {
    node
      .client
      .txn_commit(&primary, decision.clone(), WALL)
      .await
      .unwrap();
  }
  let engine = node.mgr.engine_live(shard).unwrap();
  assert!(matches!(
    participant_status(&engine, txn_id, start).await.unwrap(),
    TxnStatus::Pending { .. }
  ));

  let mut range = KeyRange::forward(b"a", b"d", 1);
  range.reverse = reverse;
  let before = coord.scan_page(&range, snapshot, None).await.unwrap();
  if case == TailCase::Gap {
    node
      .client
      .txn_commit(&primary, decision, WALL)
      .await
      .unwrap();
  }
  // A point read resolves the secondary if the first page did not already resolve it.
  assert_eq!(
    coord.get_at(&tail, snapshot).await.unwrap().as_deref(),
    if case == TailCase::Delete {
      None
    } else {
      Some(VALUE)
    }
  );
  let after = coord.scan_page(&range, snapshot, None).await.unwrap();
  assert_eq!(after.0.len(), 1);
  assert_eq!(after.0[0].key, head);
  if case == TailCase::Delete {
    assert!(!after.1);
  } else {
    assert!(after.1);
  }
  assert_eq!(before, after);
}
