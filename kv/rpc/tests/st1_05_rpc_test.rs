//! ST1_05 read reservation, snapshot isolation, handover, and pagination over QUIC RPC nodes.

use core::cell::Cell;
use std::{collections::BTreeMap, fs, net::SocketAddr, path::PathBuf, rc::Rc, time::Duration};

use anydb_cache_hybrid::HybridCache;
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoDelta, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KvRpcClient, KvRpcErr, KvRpcServer, KvTxnAbortReq, KvTxnCommitReq,
  KvTxnPrepareItem, KvTxnPrepareReq, ShardKvStore, TxnCommitCtx,
};
use anydb_kv_shard::{READ_RESERVE_MS, ShardLeaseClient, ShardMgr};
use anydb_kv_txn::scan_intents_in_range;
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseSpi, NodeRoleMask};
use anydb_spi_kv::{KeyRange, KvPair, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{JoinHandle, PlatDriver, current_net_core, debug_cold_pin, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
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

const BUDGET: Duration = Duration::from_secs(3);
const NOW_MS: u64 = 10_000;

type Store = ShardKvStore<MemObjStore, PlatDriver, SharedWallClock>;
type Coord = ClusterTxnCoord<PlatDriver, Store, SharedWallClock>;
type Client = Rc<KvRpcClient<PlatDriver, Store>>;
type Lease = ShardLeaseClient<MemObjStore, PlatDriver, HybridCache<PlatDriver>, AutoPumpDriver>;
type Endpoint = PlainEndpoint<PlatDriver>;

fn at(ms: u64) -> HlcTs {
  HlcTs::new(ms, 0)
}

fn clock_at(ms: u64) -> Rc<HlcClock<SharedWallClock>> {
  Rc::new(HlcClock::new(SharedWallClock(Rc::new(Cell::new(ms))), 500).unwrap())
}

fn bind_ep(route_id: u8) -> Endpoint {
  let cfg = PlainCfg::new(DcidRoute::new(0, route_id))
    .with_mode(PlainMode::Crc32c)
    .with_max_streams_bidi(100_000);
  PlainEndpoint::bind(current_net_core(), loopback(), cfg).unwrap()
}

fn member_topo() -> TopoView {
  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2), NodeId(3)] {
    let ep_set = single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap();
    topo
      .join_member(id, 1, ep_set, NodeRoleMask::DATA, DeadlineMs(id.0))
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
      .unwrap();
  }
  topo
}

fn set_owner(topo: &mut TopoView, shard: ShardId, owner: NodeId, epoch: Epoch) -> TopoDelta {
  let ver = topo.ver();
  let cfg = OwnerOverride {
    owner,
    epoch,
    expire_ms: None,
    reason: OverrideReason::Failover,
  };
  topo.set_shard_override_at_ver(shard, cfg, ver).unwrap()
}

struct Env {
  dir: PathBuf,
  obj: MemObjStore,
  witness: MemConsensusCluster,
}

fn put_op(val: &[u8]) -> WriteOp {
  WriteOp::Put(val.to_vec())
}

async fn put_kv(client: &Client, key: &[u8], val: &[u8]) {
  client
    .put(key.to_vec(), val.to_vec(), NOW_MS)
    .await
    .unwrap();
}

impl Env {
  fn new(tag: &str) -> Self {
    Self {
      dir: next_test_dir(tag),
      obj: MemObjStore::new(),
      witness: MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]),
    }
  }

  async fn spawn(&self, id: NodeId, clock_ms: u64) -> Node {
    debug_cold_pin(move || async move {
      let now = Rc::new(Cell::new(clock_ms));
      let mgr = make_shard_mgr(&self.dir, id.0, self.obj.clone(), Rc::clone(&now)).await;
      let drv = AutoPumpDriver {
        inner: self.witness.driver(id).unwrap(),
        cluster: self.witness.clone(),
      };
      let lease = ShardLeaseClient::new(Rc::clone(&mgr), drv);
      let store = ShardKvStore::with_clock(Rc::clone(&mgr), clock_at(clock_ms), Rc::clone(&now));
      let ep = bind_ep(id.0 as u8);
      let addr = ep.local_addr().unwrap();
      let srv = KvRpcServer::new(ep, store.clone());
      let task = spawn_local(debug_cold_pin(|| async move {
        let _ = srv.serve().await;
      }));
      Node {
        mgr,
        lease,
        store,
        addr,
        task: Some(task),
        now,
      }
    })
    .await
  }
}

impl Drop for Env {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.dir);
  }
}

struct Node {
  mgr: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  lease: Lease,
  store: Store,
  addr: SocketAddr,
  task: Option<JoinHandle<()>>,
  now: Rc<Cell<u64>>,
}

impl Node {
  fn coord(&self, client: &Client, hlc: &Rc<HlcClock<SharedWallClock>>) -> Coord {
    ClusterTxnCoord::new(Rc::clone(client), Rc::clone(hlc), Rc::clone(&self.now))
  }
}

impl Drop for Node {
  fn drop(&mut self) {
    if let Some(task) = self.task.take() {
      task.abort();
    }
  }
}

async fn two_node_cluster(
  tag: &str,
  n1_ms: u64,
  n2_ms: u64,
) -> (Env, Node, Node, TopoView, LeaseGrantPair, Client, Endpoint) {
  debug_cold_pin(move || async move {
    let env = Env::new(tag);
    let mut n1 = env.spawn(NodeId(1), n1_ms).await;
    let mut n2 = env.spawn(NodeId(2), n2_ms).await;
    let g1 = n1.lease.acquire(ShardId(0)).await.unwrap();
    let g2 = n2.lease.acquire(ShardId(1)).await.unwrap();
    install_test_roster(&n1.mgr, ShardId(0), g1.epoch, &[1]).await;
    install_test_roster(&n2.mgr, ShardId(1), g2.epoch, &[1]).await;
    let mut topo = member_topo();
    set_owner(&mut topo, ShardId(0), NodeId(1), g1.epoch);
    set_owner(&mut topo, ShardId(1), NodeId(2), g2.epoch);
    let router = ClusterRouter::new(NodeId(1), 2, topo.clone()).unwrap();
    let client = Rc::new(KvRpcClient::new(router, n1.store.clone(), BUDGET, 3));
    let ep = bind_ep(99);
    let conn = ep.connect(n2.addr).await.unwrap();
    client.add_peer(NodeId(2), RpcClient::new(conn));
    (env, n1, n2, topo, (g1.epoch, g2), client, ep)
  })
  .await
}

type LeaseGrantPair = (Epoch, anydb_spi_cluster::LeaseGrant);

fn shard_of(client: &Client, key: &[u8]) -> ShardId {
  client.route_key(key, NOW_MS).unwrap().shard
}

fn find_key(client: &Client, shard: ShardId, prefix: &str) -> Vec<u8> {
  (0..4096_u32)
    .map(|i| format!("{prefix}{i:04}").into_bytes())
    .find(|k| shard_of(client, k) == shard)
    .expect("key for shard")
}

fn split_keys(client: &Client, prefix: &str, per_shard: usize) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
  let (mut s0, mut s1) = (Vec::with_capacity(per_shard), Vec::with_capacity(per_shard));
  for i in 0..2048_u32 {
    let k = format!("{prefix}{i:04}").into_bytes();
    match shard_of(client, &k).0 {
      0 if s0.len() < per_shard => s0.push(k),
      1 if s1.len() < per_shard => s1.push(k),
      _ => {}
    }
    if s0.len() == per_shard && s1.len() == per_shard {
      break;
    }
  }
  assert_eq!((s0.len(), s1.len()), (per_shard, per_shard));
  (s0, s1)
}

fn put_ctx(
  client: &Client,
  coord: &Coord,
  hlc: &HlcClock<SharedWallClock>,
  item_pair_li: &[(&[u8], &[u8])],
) -> TxnCommitCtx {
  let mut fence_map: BTreeMap<ShardId, ShardFence> = BTreeMap::new();
  let mut item_li = Vec::with_capacity(item_pair_li.len());
  for (key, val) in item_pair_li {
    let target = client.route_key(key, NOW_MS).unwrap();
    let fence = ShardFence::new(target.shard, target.owner, target.shard_epoch.unwrap());
    fence_map.insert(target.shard, fence);
    item_li.push(WriteItem {
      key: key.to_vec(),
      op: put_op(val),
      cond: WriteCond::None,
    });
  }
  TxnCommitCtx {
    txn_id: coord.alloc_txn_id(),
    start_ts: hlc.now().unwrap(),
    lock_ts_map: BTreeMap::new(),
    fence_li: fence_map.into_values().collect(),
    item_li,
    txn_source: 0,
    deadline: None,
  }
}

async fn prepare_one(
  client: &Client,
  key: &[u8],
  primary: &[u8],
  op: WriteOp,
  txn_id: u64,
  start_ms: u64,
) -> HlcTs {
  let start = at(start_ms);
  let item = KvTxnPrepareItem::from_parts(key.to_vec(), op, WriteCond::None, 0, start);
  let req = KvTxnPrepareReq {
    shard_id: 0,
    epoch: None,
    txn_id,
    start_ms,
    start_log: 0,
    primary_key: primary.to_vec(),
    is_primary: key == primary,
    lock_ttl_ms: 5_000,
    item_li: vec![item],
  };
  let ack = client.txn_prepare(key, req, NOW_MS).await.unwrap();
  HlcTs::new(ack.observed_ms, ack.observed_log)
}

async fn commit_one(client: &Client, key: &[u8], txn_id: u64, start_ms: u64, commit_ms: u64) {
  let req = KvTxnCommitReq {
    shard_id: 0,
    epoch: None,
    txn_id,
    start_ms,
    start_log: 0,
    commit_ms,
    commit_log: 0,
  };
  client.txn_commit(key, req, NOW_MS).await.unwrap();
}

async fn abort_one(client: &Client, primary: &[u8], txn_id: u64, start_ms: u64) {
  let req = KvTxnAbortReq {
    shard_id: 0,
    epoch: None,
    txn_id,
    start_ms,
    start_log: 0,
    primary_key: primary.to_vec(),
  };
  client.txn_abort(primary, req, NOW_MS).await.unwrap();
}

fn opt_op(val: Option<&[u8]>) -> WriteOp {
  val.map_or(WriteOp::Delete, put_op)
}

async fn prepare_2pc(
  client: &Client,
  coord: &Coord,
  p: (&[u8], Option<&[u8]>),
  s: (&[u8], Option<&[u8]>),
  start_ms: u64,
  commit_ms: Option<u64>,
) -> u64 {
  let txn_id = coord.alloc_txn_id();
  prepare_one(client, p.0, p.0, opt_op(p.1), txn_id, start_ms).await;
  prepare_one(client, s.0, p.0, opt_op(s.1), txn_id, start_ms).await;
  if let Some(c_ms) = commit_ms {
    commit_one(client, p.0, txn_id, start_ms, c_ms).await;
  }
  txn_id
}

async fn collect_cursor(
  coord: &Coord,
  range: KeyRange,
  snapshot: HlcTs,
) -> Vec<(Vec<KvPair>, bool)> {
  let mut reader = coord.open_reader(snapshot, 30_000).unwrap();
  let mut page_li = Vec::new();
  let mut cursor = reader.scan_cursor(range, None).unwrap();
  let mut more = true;
  while more {
    let (item_li, next_more) = cursor.next_page().await.unwrap();
    page_li.push((item_li, next_more));
    more = next_more;
  }
  drop(cursor);
  reader.release().await.unwrap();
  page_li
}
async fn collect_pages(
  coord: &Coord,
  mut range: KeyRange,
  snapshot: HlcTs,
) -> Vec<(Vec<KvPair>, bool)> {
  let mut page_li = Vec::new();
  loop {
    let (item_li, more) = coord.scan_page(&range, snapshot, None).await.unwrap();
    page_li.push((item_li.clone(), more));
    if !more {
      break;
    }
    let last = item_li.last().expect("has_more implies non-empty page");
    if range.reverse {
      range.end.clone_from(&last.key);
    } else {
      range.start.clone_from(&last.key);
      range.start.push(0);
    }
  }
  page_li
}
fn check_pages(page_li: &[(Vec<KvPair>, bool)], expected: &[KvPair]) {
  assert!(!page_li.is_empty());
  let mut flat = Vec::new();
  for (idx, (item_li, more)) in page_li.iter().enumerate() {
    assert_eq!(*more, idx + 1 < page_li.len());
    if *more {
      assert!(!item_li.is_empty());
    }
    flat.extend(item_li.iter().cloned());
  }
  for pair in flat.windows(2) {
    assert_ne!(pair[0].key, pair[1].key);
  }
  assert_eq!(flat, expected);
}
#[hio::test]
async fn st1_05_rpc_cross_node_default_get_and_scan_after_read_reservation() {
  debug_cold_pin(|| async move {
    let (_env, n1, _n2, _topo, _g, client, _ep) =
      two_node_cluster("st1-05-cross", NOW_MS, NOW_MS).await;
    let fast = clock_at(10_100);
    let slow = clock_at(NOW_MS);
    let reader = n1.coord(&client, &fast);
    let writer = n1.coord(&client, &slow);
    let snapshot = fast.now().unwrap();
    assert_eq!(snapshot, at(10_100));
    let k0 = find_key(&client, ShardId(0), "c0:");
    let k1 = find_key(&client, ShardId(1), "c1:");
    let range = KeyRange::forward(b"c", b"d", 16);

    // Pin the snapshot over QUIC on the remote shard before any slow-clock commit.
    assert_eq!(reader.get_at(&k1, snapshot).await.unwrap(), None);
    let before = reader.scan_page(&range, snapshot, None).await.unwrap();
    assert!(before.0.is_empty());
    assert!(client.remote_rpc_cnt() > 0);

    // Remote single-shard commit_items from the slow clock advances beyond snapshot.
    let r1 = writer
      .commit_items(put_ctx(&client, &writer, &slow, &[(&k1, b"rsingle")]))
      .await
      .unwrap();
    assert!(r1.commit_ts > snapshot);
    assert_eq!(writer.single_bucket_fast_cnt(), 0);
    assert_eq!(writer.cross_shard_2pc_cnt(), 1);
    assert_eq!(reader.get_at(&k1, snapshot).await.unwrap(), None);
    assert_eq!(
      reader.scan_page(&range, snapshot, None).await.unwrap(),
      before
    );
    assert_eq!(
      client.get(&k1, NOW_MS).await.unwrap().as_deref(),
      Some(&b"rsingle"[..])
    );

    // Cross-shard 2PC commit_items from the slow clock advances across both shards.
    let r2 = writer
      .commit_items(put_ctx(
        &client,
        &writer,
        &slow,
        &[(&k0, b"x2pc"), (&k1, b"x2pc")],
      ))
      .await
      .unwrap();
    assert!(r2.commit_ts > snapshot);
    assert_eq!(writer.cross_shard_2pc_cnt(), 2);
    assert_eq!(reader.get_at(&k0, snapshot).await.unwrap(), None);
    assert_eq!(reader.get_at(&k1, snapshot).await.unwrap(), None);
    assert_eq!(
      reader.scan_page(&range, snapshot, None).await.unwrap(),
      before
    );
    for key in [&k0, &k1] {
      assert_eq!(
        client.get(key, NOW_MS).await.unwrap().as_deref(),
        Some(&b"x2pc"[..])
      );
    }
    let scan1 = client.scan(&k1, b"c2", false, 16, NOW_MS).await.unwrap();
    assert!(scan1.len() == 1 && scan1[0].key == k1 && scan1[0].val == b"x2pc");

    // Default client.put commits on the server clock above the served snapshot.
    put_kv(&client, &k1, b"default_put").await;
    assert_eq!(reader.get_at(&k1, snapshot).await.unwrap(), None);
    assert_eq!(
      reader.get_at(&k1, r2.commit_ts).await.unwrap().as_deref(),
      Some(&b"x2pc"[..])
    );
    assert_eq!(
      reader.scan_page(&range, snapshot, None).await.unwrap(),
      before
    );
    assert_eq!(
      client.get(&k1, NOW_MS).await.unwrap().as_deref(),
      Some(&b"default_put"[..])
    );
    let scan2 = client.scan(&k1, b"c2", false, 16, NOW_MS).await.unwrap();
    assert_eq!(scan2[0].val, b"default_put");
    assert!(client.remote_rpc_cnt() > 0);
  })
  .await
}

#[hio::test]
async fn st1_05_rpc_handover_inherits_read_upper_bound_over_quic() {
  debug_cold_pin(|| async move {
    let snap_ms = 10_503 - READ_RESERVE_MS;
    let (env, n1, mut n2, mut topo, (_, grant1), client, ep) =
      two_node_cluster("st1-05-handover", NOW_MS, snap_ms).await;
    let key = find_key(&client, ShardId(1), "h1:");
    let fast = clock_at(snap_ms);
    let reader = n1.coord(&client, &fast);
    let snapshot = fast.now().unwrap();
    assert_eq!(snapshot, at(snap_ms));
    assert_eq!(reader.get_at(&key, snapshot).await.unwrap(), None);
    assert!(client.remote_rpc_cnt() > 0);

    n2.lease.revoke(grant1).await.unwrap();
    let mut n3 = env.spawn(NodeId(3), 10_050).await;
    let grant2 = n3.lease.acquire(ShardId(1)).await.unwrap();
    install_test_roster(&n3.mgr, ShardId(1), grant2.epoch, &[1]).await;
    let ceiling = at(snap_ms + READ_RESERVE_MS);
    assert!(grant2.epoch > grant1.epoch);
    assert_eq!(
      n3.mgr.served_through(ShardId(1), grant2.epoch).unwrap(),
      ceiling
    );

    // Stale owner/epoch fence is rejected before routing updates.
    let stale_ctx = TxnCommitCtx {
      txn_id: reader.alloc_txn_id(),
      start_ts: HlcTs::new(snap_ms, 1),
      lock_ts_map: BTreeMap::new(),
      fence_li: vec![ShardFence::new(ShardId(1), NodeId(2), grant1.epoch)],
      item_li: vec![WriteItem {
        key: key.clone(),
        op: put_op(b"stale"),
        cond: WriteCond::None,
      }],
      txn_source: 0,
      deadline: None,
    };
    let stale_err = reader.commit_items(stale_ctx).await.unwrap_err();
    assert!(matches!(
      stale_err,
      KvRpcErr::NotHeld(_) | KvRpcErr::StaleEpoch { .. } | KvRpcErr::NotOwner { .. }
    ));

    let delta = set_owner(&mut topo, ShardId(1), NodeId(3), grant2.epoch);
    client.apply_delta(&delta).unwrap();
    let conn3 = ep.connect(n3.addr).await.unwrap();
    client.add_peer(NodeId(3), RpcClient::new(conn3));

    // A too-slow coordinator fails closed with clock drift and leaves no intents.
    let slow = clock_at(NOW_MS);
    let too_slow = n1.coord(&client, &slow);
    let err = too_slow
      .commit_items(put_ctx(&client, &too_slow, &slow, &[(&key, b"too_slow")]))
      .await
      .unwrap_err();
    let drift = HlcErr::ClockDriftExceeded {
      remote_ms: snap_ms + READ_RESERVE_MS,
      local_ms: 10_000,
      max_drift_ms: 500,
    };
    assert_eq!(err, KvRpcErr::Internal(drift.to_string().into()));
    let engine3 = n3.mgr.engine_live(ShardId(1)).unwrap();
    let no_intents = scan_intents_in_range(&engine3, b"", b"").await.unwrap();
    assert!(no_intents.is_empty());

    // A stale-timestamp txn_prepare advances its observed bound to at least the inherited ceiling.
    let stale_txn = reader.alloc_txn_id();
    let observed = prepare_one(&client, &key, &key, put_op(b"stale"), stale_txn, 10_000).await;
    assert!(observed >= ceiling);
    abort_one(&client, &key, stale_txn, 10_000).await;
    let no_intents = scan_intents_in_range(&engine3, b"", b"").await.unwrap();
    assert!(no_intents.is_empty());

    // A within-drift writer commits above the inherited ceiling while the old snapshot stays closed.
    let wclock = clock_at(10_050);
    let writer = n1.coord(&client, &wclock);
    let res = writer
      .commit_items(put_ctx(&client, &writer, &wclock, &[(&key, b"visible")]))
      .await
      .unwrap();
    assert!(res.commit_ts > ceiling && ceiling > snapshot);
    assert_eq!(reader.get_at(&key, snapshot).await.unwrap(), None);
    assert_eq!(
      client.get(&key, 10_050).await.unwrap().as_deref(),
      Some(&b"visible"[..])
    );
    assert_eq!(
      writer.get_at(&key, res.commit_ts).await.unwrap().as_deref(),
      Some(&b"visible"[..])
    );
    assert!(client.remote_rpc_cnt() > 0);
  })
  .await
}

#[hio::test]
async fn st1_05_rpc_snapshot_pagination_matrix_forward_and_backward() {
  debug_cold_pin(|| async move {
    let (_env, n1, _n2, _topo, _g, client, _ep) =
      two_node_cluster("st1-05-matrix", NOW_MS, NOW_MS).await;
    let coord = n1.coord(&client, &clock_at(NOW_MS));
    let snapshot = at(10_100);

    // Build ordered keys split evenly across both shards.
    let (s0_li, s1_li) = split_keys(&client, "m", 9);

    let mut expected: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    for key in [&s0_li[0], &s0_li[1], &s0_li[2], &s1_li[0], &s1_li[1]] {
      put_kv(&client, key, b"base").await;
      expected.insert(key.to_vec(), b"base".to_vec());
    }

    // Committed-primary/pending-secondary at <= snapshot: insert, overwrite, and delete.
    prepare_2pc(
      &client,
      &coord,
      (&s0_li[3], Some(b"p_ins")),
      (&s1_li[2], Some(b"sub_ins")),
      10_020,
      Some(10_060),
    )
    .await;
    prepare_2pc(
      &client,
      &coord,
      (&s0_li[4], Some(b"p_ow")),
      (&s1_li[0], Some(b"sub_ow")),
      10_030,
      Some(10_070),
    )
    .await;
    prepare_2pc(
      &client,
      &coord,
      (&s0_li[5], Some(b"p_del")),
      (&s1_li[1], None),
      10_040,
      Some(10_080),
    )
    .await;
    expected.extend([
      (s0_li[3].clone(), b"p_ins".to_vec()),
      (s1_li[2].clone(), b"sub_ins".to_vec()),
      (s0_li[4].clone(), b"p_ow".to_vec()),
      (s1_li[0].clone(), b"sub_ow".to_vec()),
      (s0_li[5].clone(), b"p_del".to_vec()),
    ]);
    expected.remove(&s1_li[1]);

    // Aborted-primary/pending-secondary at <= snapshot.
    let t_abort = prepare_2pc(
      &client,
      &coord,
      (&s0_li[6], Some(b"p_abort")),
      (&s1_li[3], Some(b"sub_abort")),
      10_045,
      None,
    )
    .await;
    abort_one(&client, &s0_li[6], t_abort, 10_045).await;

    // Future committed and future pending 2PC writes strictly above the snapshot.
    let t_fcomm = prepare_2pc(
      &client,
      &coord,
      (&s1_li[6], Some(b"fut_comm_p")),
      (&s0_li[7], Some(b"fut_comm_s")),
      10_130,
      Some(10_140),
    )
    .await;
    let t_fpend = prepare_2pc(
      &client,
      &coord,
      (&s1_li[4], Some(b"fut_pend_p")),
      (&s0_li[8], Some(b"fut_pend_s")),
      10_120,
      None,
    )
    .await;

    let reader = n1.coord(&client, &clock_at(10_100));
    let sorted: Vec<KvPair> = expected
      .into_iter()
      .map(|(key, val)| KvPair { key, val })
      .collect();
    assert_eq!(sorted.len(), 8);

    // Phase A: scan every direction and limit through both cursor and stateless pagination.
    let mut captured = Vec::new();
    for reverse in [false, true] {
      for limit in [1_usize, 2, 3, 4] {
        let range = KeyRange {
          start: Vec::new(),
          end: Vec::new(),
          reverse,
          limit,
        };
        let cursor_pages = collect_cursor(&reader, range.clone(), snapshot).await;
        assert_eq!(cursor_pages, collect_pages(&reader, range, snapshot).await);
        let mut expected_li = sorted.clone();
        if reverse {
          expected_li.reverse();
        }
        check_pages(&cursor_pages, &expected_li);
        captured.push((reverse, limit, cursor_pages));
      }
    }

    // Resolve every pending secondary at the snapshot and perform the future commits.
    assert_eq!(
      reader.get_at(&s1_li[0], snapshot).await.unwrap().as_deref(),
      Some(&b"sub_ow"[..])
    );
    assert_eq!(
      reader.get_at(&s1_li[2], snapshot).await.unwrap().as_deref(),
      Some(&b"sub_ins"[..])
    );
    assert_eq!(reader.get_at(&s1_li[1], snapshot).await.unwrap(), None);
    assert_eq!(reader.get_at(&s1_li[3], snapshot).await.unwrap(), None);
    commit_one(&client, &s0_li[7], t_fcomm, 10_130, 10_140).await;
    commit_one(&client, &s1_li[4], t_fpend, 10_120, 10_150).await;
    commit_one(&client, &s0_li[8], t_fpend, 10_120, 10_150).await;
    let z_key = find_key(&client, ShardId(1), "z");
    put_kv(&client, &z_key, b"future_put").await;
    assert!(client.remote_rpc_cnt() > 0);

    // Phase B: identical pages and has_more flags after resolution and future commits.
    for (reverse, limit, before_pages) in captured {
      let range = KeyRange {
        start: Vec::new(),
        end: Vec::new(),
        reverse,
        limit,
      };
      assert_eq!(
        collect_cursor(&reader, range.clone(), snapshot).await,
        before_pages
      );
      assert_eq!(collect_pages(&reader, range, snapshot).await, before_pages);
    }
  })
  .await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TailCase {
  Insert,
  Delete,
  Gap,
}

#[hio::test]
async fn st1_05_rpc_tail_has_more_is_stable_over_quic() {
  debug_cold_pin(|| async move {
    let snapshot = at(10_100);
    for reverse in [false, true] {
      for case in [TailCase::Insert, TailCase::Delete, TailCase::Gap] {
        let tag = format!("st1-05-tail-{}{}", u8::from(reverse), case as u8);
        let (_env, n1, _n2, _topo, _g, client, _ep) = two_node_cluster(&tag, NOW_MS, NOW_MS).await;
        let coord = n1.coord(&client, &clock_at(NOW_MS));
        let tail = b"b".to_vec();
        let shard = shard_of(&client, &tail);
        let other = if shard.0 == 0 { ShardId(1) } else { ShardId(0) };
        let same_shard = |ch: char| {
          (0..2048_u32)
            .map(|i| format!("{ch}{i}").into_bytes())
            .find(|k| shard_of(&client, k) == shard)
            .unwrap()
        };
        let head = same_shard(if reverse { 'c' } else { 'a' });
        let primary = (0..2048_u32)
          .map(|i| format!("z{i}").into_bytes())
          .find(|k| shard_of(&client, k) == other)
          .unwrap();
        put_kv(&client, &head, b"base").await;
        if case != TailCase::Insert {
          let extra = if case == TailCase::Delete {
            tail.clone()
          } else {
            same_shard(if reverse { 'a' } else { 'c' })
          };
          put_kv(&client, &extra, b"base").await;
        }
        let sec_val = (case != TailCase::Delete).then_some(b"tailval".as_slice());
        let txn_id = prepare_2pc(
          &client,
          &coord,
          (&primary, Some(b"prim")),
          (&tail, sec_val),
          10_020,
          (case != TailCase::Gap).then_some(10_050),
        )
        .await;
        let mut range = KeyRange::forward(b"a", b"d", 1);
        range.reverse = reverse;
        let before = coord.scan_page(&range, snapshot, None).await.unwrap();
        if case == TailCase::Gap {
          commit_one(&client, &primary, txn_id, 10_020, 10_050).await;
        }
        let tail_val = coord.get_at(&tail, snapshot).await.unwrap();
        let expected = (case != TailCase::Delete).then_some(&b"tailval"[..]);
        assert_eq!(tail_val.as_deref(), expected);
        let after = coord.scan_page(&range, snapshot, None).await.unwrap();
        assert_eq!(after.0.len(), 1);
        assert_eq!(after.0[0].key, head);
        assert_eq!(after.1, case != TailCase::Delete);
        assert_eq!(before, after);
        assert!(client.remote_rpc_cnt() > 0);
      }
    }
  })
  .await
}
