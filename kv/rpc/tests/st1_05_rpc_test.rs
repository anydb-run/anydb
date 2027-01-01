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
    let ep = single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap();
    topo
      .join_member(id, 1, ep, NodeRoleMask::DATA, DeadlineMs(id.0))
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

#[cfg_attr(debug_assertions, inline(never))]
async fn put_kv(client: &Client, key: &[u8], val: &[u8]) {
  debug_cold_pin(|| client.put(key.to_vec(), val.to_vec(), NOW_MS))
    .await
    .unwrap();
}

#[cfg_attr(debug_assertions, inline(never))]
async fn assert_coord_val(coord: &Coord, key: &[u8], ts: HlcTs, expected: Option<&[u8]>) {
  let got = debug_cold_pin(|| coord.get_at(key, ts)).await.unwrap();
  assert_eq!(got.as_deref(), expected);
}

#[cfg_attr(debug_assertions, inline(never))]
async fn assert_client_val(client: &Client, key: &[u8], now_ms: u64, expected: Option<&[u8]>) {
  let got = debug_cold_pin(|| client.get(key, now_ms)).await.unwrap();
  assert_eq!(got.as_deref(), expected);
}

#[cfg_attr(debug_assertions, inline(never))]
async fn coord_commit(coord: &Coord, ctx: TxnCommitCtx) -> Result<HlcTs, KvRpcErr> {
  debug_cold_pin(|| coord.commit_items(ctx))
    .await
    .map(|r| r.commit_ts)
}

#[cfg_attr(debug_assertions, inline(never))]
async fn acquire_and_roster(
  node: &mut Node,
  shard: ShardId,
  members: &[u64],
) -> anydb_spi_cluster::LeaseGrant {
  let grant = debug_cold_pin(|| node.lease.acquire(shard)).await.unwrap();
  debug_cold_pin(|| install_test_roster(&node.mgr, shard, grant.epoch, members)).await;
  grant
}

#[cfg_attr(debug_assertions, inline(never))]
async fn assert_no_intents(node: &Node) {
  let eng = node.mgr.engine_live(ShardId(1)).unwrap();
  let intents = debug_cold_pin(|| scan_intents_in_range(&eng, b"", b""))
    .await
    .unwrap();
  assert!(intents.is_empty());
}

#[cfg_attr(debug_assertions, inline(never))]
async fn coord_scan(coord: &Coord, range: &KeyRange, ts: HlcTs) -> (Vec<KvPair>, bool) {
  debug_cold_pin(|| coord.scan_page(range, ts, None))
    .await
    .unwrap()
}

#[cfg_attr(debug_assertions, inline(never))]
async fn assert_client_scan(client: &Client, start: &[u8], expected: &[u8]) {
  let items = debug_cold_pin(|| client.scan(start, b"c2", false, 16, NOW_MS))
    .await
    .unwrap();
  assert!(items.len() == 1 && items[0].key == start && items[0].val == expected);
}

impl Env {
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
    let env = Env {
      dir: next_test_dir(tag),
      obj: MemObjStore::new(),
      witness: MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]),
    };
    let mut n1 = env.spawn(NodeId(1), n1_ms).await;
    let mut n2 = env.spawn(NodeId(2), n2_ms).await;
    let g1 = acquire_and_roster(&mut n1, ShardId(0), &[1]).await;
    let g2 = acquire_and_roster(&mut n2, ShardId(1), &[1]).await;
    let mut topo = member_topo();
    set_owner(&mut topo, ShardId(0), NodeId(1), g1.epoch);
    set_owner(&mut topo, ShardId(1), NodeId(2), g2.epoch);
    let router = ClusterRouter::new(NodeId(1), 2, topo.clone()).unwrap();
    let client = Rc::new(KvRpcClient::new(router, n1.store.clone(), BUDGET, 3));
    let ep = bind_ep(99);
    let conn = debug_cold_pin(|| ep.connect(n2.addr)).await.unwrap();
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

#[cfg_attr(debug_assertions, inline(never))]
async fn prepare_one(
  client: &Client,
  key: &[u8],
  primary: &[u8],
  op: WriteOp,
  txn_id: u64,
  start_ms: u64,
) -> HlcTs {
  let item = KvTxnPrepareItem::from_parts(key.to_vec(), op, WriteCond::None, 0, at(start_ms));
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
  let ack = debug_cold_pin(|| client.txn_prepare(key, req, NOW_MS))
    .await
    .unwrap();
  HlcTs::new(ack.observed_ms, ack.observed_log)
}

#[cfg_attr(debug_assertions, inline(never))]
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
  debug_cold_pin(|| client.txn_commit(key, req, NOW_MS))
    .await
    .unwrap();
}

#[cfg_attr(debug_assertions, inline(never))]
async fn abort_one(client: &Client, primary: &[u8], txn_id: u64, start_ms: u64) {
  let req = KvTxnAbortReq {
    shard_id: 0,
    epoch: None,
    txn_id,
    start_ms,
    start_log: 0,
    primary_key: primary.to_vec(),
  };
  debug_cold_pin(|| client.txn_abort(primary, req, NOW_MS))
    .await
    .unwrap();
}

fn opt_op(val: Option<&[u8]>) -> WriteOp {
  val.map_or(WriteOp::Delete, put_op)
}

#[cfg_attr(debug_assertions, inline(never))]
async fn prepare_2pc(
  client: &Client,
  coord: &Coord,
  p: (&[u8], Option<&[u8]>),
  s: (&[u8], Option<&[u8]>),
  ts: (u64, Option<u64>),
) -> u64 {
  let txn_id = coord.alloc_txn_id();
  prepare_one(client, p.0, p.0, opt_op(p.1), txn_id, ts.0).await;
  prepare_one(client, s.0, p.0, opt_op(s.1), txn_id, ts.0).await;
  if let Some(c_ms) = ts.1 {
    commit_one(client, p.0, txn_id, ts.0, c_ms).await;
  }
  txn_id
}

#[cfg_attr(debug_assertions, inline(never))]
async fn collect_cursor(
  coord: &Coord,
  range: KeyRange,
  snapshot: HlcTs,
) -> Vec<(Vec<KvPair>, bool)> {
  let mut reader = coord.open_reader(snapshot, 30_000).unwrap();
  let mut page_li = Vec::new();
  let mut cursor = reader.scan_cursor(range, None).unwrap();
  loop {
    let (item_li, more) = debug_cold_pin(|| cursor.next_page()).await.unwrap();
    page_li.push((item_li, more));
    if !more {
      break;
    }
  }
  drop(cursor);
  debug_cold_pin(|| reader.release()).await.unwrap();
  page_li
}
#[cfg_attr(debug_assertions, inline(never))]
async fn collect_pages(
  coord: &Coord,
  mut range: KeyRange,
  snapshot: HlcTs,
) -> Vec<(Vec<KvPair>, bool)> {
  let mut page_li = Vec::new();
  loop {
    let (item_li, more) = coord_scan(coord, &range, snapshot).await;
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
#[cfg_attr(debug_assertions, inline(never))]
async fn assert_both_scans(
  reader: &Coord,
  reverse: bool,
  limit: usize,
  snapshot: HlcTs,
) -> Vec<(Vec<KvPair>, bool)> {
  let mut range = KeyRange::forward(b"", b"", limit);
  range.reverse = reverse;
  let pages = collect_cursor(reader, range.clone(), snapshot).await;
  assert_eq!(pages, collect_pages(reader, range, snapshot).await);
  pages
}

fn check_pages(page_li: &[(Vec<KvPair>, bool)], expected: &[KvPair]) {
  assert!(!page_li.is_empty());
  let mut flat = Vec::new();
  for (idx, (item_li, more)) in page_li.iter().enumerate() {
    assert_eq!(*more, idx + 1 < page_li.len());
    assert!(!*more || !item_li.is_empty());
    flat.extend(item_li.iter().cloned());
  }
  assert!(flat.windows(2).all(|w| w[0].key != w[1].key));
  assert_eq!(flat, expected);
}
#[cfg_attr(debug_assertions, inline(never))]
async fn cross_node_p1(
  client: &Client,
  reader: &Coord,
  writer: &Coord,
  keys: [&[u8]; 2],
  snapshot: HlcTs,
) -> ((Vec<KvPair>, bool), HlcTs) {
  let [k0, k1] = keys;
  let slow = clock_at(NOW_MS);
  let range = KeyRange::forward(b"c", b"d", 16);

  // Pin the snapshot over QUIC on the remote shard before any slow-clock commit.
  assert_coord_val(reader, k1, snapshot, None).await;
  let before = coord_scan(reader, &range, snapshot).await;
  assert!(before.0.is_empty() && client.remote_rpc_cnt() > 0);

  // Remote single-shard commit_items from the slow clock advances beyond snapshot.
  let r1_ts = coord_commit(writer, put_ctx(client, writer, &slow, &[(k1, b"rsingle")]))
    .await
    .unwrap();
  assert!(r1_ts > snapshot);
  assert_eq!(writer.single_bucket_fast_cnt(), 0);
  assert_eq!(writer.cross_shard_2pc_cnt(), 1);
  assert_coord_val(reader, k1, snapshot, None).await;
  assert_eq!(coord_scan(reader, &range, snapshot).await, before);
  assert_client_val(client, k1, NOW_MS, Some(b"rsingle")).await;

  // Cross-shard 2PC commit_items from the slow clock advances across both shards.
  let ctx2 = put_ctx(client, writer, &slow, &[(k0, b"x2pc"), (k1, b"x2pc")]);
  let r2_ts = coord_commit(writer, ctx2).await.unwrap();
  assert!(r2_ts > snapshot);
  assert_eq!(writer.cross_shard_2pc_cnt(), 2);
  assert_coord_val(reader, k0, snapshot, None).await;
  assert_coord_val(reader, k1, snapshot, None).await;
  assert_eq!(coord_scan(reader, &range, snapshot).await, before);
  assert_client_val(client, k0, NOW_MS, Some(b"x2pc")).await;
  assert_client_val(client, k1, NOW_MS, Some(b"x2pc")).await;
  assert_client_scan(client, k1, b"x2pc").await;
  (before, r2_ts)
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

    let (before, r2_ts) =
      debug_cold_pin(|| cross_node_p1(&client, &reader, &writer, [&k0, &k1], snapshot)).await;

    put_kv(&client, &k1, b"default_put").await;
    assert_coord_val(&reader, &k1, snapshot, None).await;
    assert_coord_val(&reader, &k1, r2_ts, Some(b"x2pc")).await;
    assert_eq!(coord_scan(&reader, &range, snapshot).await, before);
    assert_client_val(&client, &k1, NOW_MS, Some(b"default_put")).await;
    assert_client_scan(&client, &k1, b"default_put").await;
    assert!(client.remote_rpc_cnt() > 0);
  })
  .await
}

struct HandoverCtx(Env, Node, Node, Client, Coord, Vec<u8>, HlcTs, HlcTs);

#[cfg_attr(debug_assertions, inline(never))]
async fn handover_takeover_and_stale(snap_ms: u64) -> HandoverCtx {
  let (env, n1, mut n2, mut topo, (_, grant1), client, ep) =
    two_node_cluster("st1-05-handover", NOW_MS, snap_ms).await;
  let key = find_key(&client, ShardId(1), "h1:");
  let fast = clock_at(snap_ms);
  let reader = n1.coord(&client, &fast);
  let snapshot = fast.now().unwrap();
  assert_eq!(snapshot, at(snap_ms));
  assert_coord_val(&reader, &key, snapshot, None).await;
  assert!(client.remote_rpc_cnt() > 0);

  debug_cold_pin(|| n2.lease.revoke(grant1)).await.unwrap();
  let mut n3 = env.spawn(NodeId(3), 10_050).await;
  let grant2 = acquire_and_roster(&mut n3, ShardId(1), &[1]).await;
  let ceiling = at(snap_ms + READ_RESERVE_MS);
  assert!(grant2.epoch > grant1.epoch);
  let got = n3.mgr.served_through(ShardId(1), grant2.epoch).unwrap();
  assert_eq!(got, ceiling);

  // Stale owner/epoch fence is rejected before routing updates.
  let mut stale_ctx = put_ctx(&client, &reader, &fast, &[(&key, b"stale")]);
  stale_ctx.start_ts = HlcTs::new(snap_ms, 1);
  stale_ctx.fence_li = vec![ShardFence::new(ShardId(1), NodeId(2), grant1.epoch)];
  assert!(matches!(
    coord_commit(&reader, stale_ctx).await.unwrap_err(),
    KvRpcErr::NotHeld(_) | KvRpcErr::StaleEpoch { .. } | KvRpcErr::NotOwner { .. }
  ));

  let delta = set_owner(&mut topo, ShardId(1), NodeId(3), grant2.epoch);
  client.apply_delta(&delta).unwrap();
  let conn3 = debug_cold_pin(|| ep.connect(n3.addr)).await.unwrap();
  client.add_peer(NodeId(3), RpcClient::new(conn3));
  HandoverCtx(env, n1, n3, client, reader, key, snapshot, ceiling)
}

#[cfg_attr(debug_assertions, inline(never))]
async fn handover_verify_bounds(ctx: &HandoverCtx, snap_ms: u64) {
  let HandoverCtx(_, n1, n3, client, reader, key, snapshot, ceiling) = ctx;
  // A too-slow coordinator fails closed with clock drift and leaves no intents.
  let slow = clock_at(NOW_MS);
  let too_slow = n1.coord(client, &slow);
  let slow_ctx = put_ctx(client, &too_slow, &slow, &[(key, b"too_slow")]);
  let err = coord_commit(&too_slow, slow_ctx).await.unwrap_err();
  let drift = HlcErr::ClockDriftExceeded {
    remote_ms: snap_ms + READ_RESERVE_MS,
    local_ms: 10_000,
    max_drift_ms: 500,
  };
  assert_eq!(err, KvRpcErr::Internal(drift.to_string().into()));
  assert_no_intents(n3).await;

  // A stale-timestamp txn_prepare advances its observed bound to at least the inherited ceiling.
  let stale_txn = reader.alloc_txn_id();
  let observed = prepare_one(client, key, key, put_op(b"stale"), stale_txn, 10_000).await;
  assert!(observed >= *ceiling);
  abort_one(client, key, stale_txn, 10_000).await;
  assert_no_intents(n3).await;

  // A within-drift writer commits above the inherited ceiling while the old snapshot stays closed.
  let wclock = clock_at(10_050);
  let writer = n1.coord(client, &wclock);
  let vis_ctx = put_ctx(client, &writer, &wclock, &[(key, b"visible")]);
  let commit_ts = coord_commit(&writer, vis_ctx).await.unwrap();
  assert!(commit_ts > *ceiling && *ceiling > *snapshot);
  assert_coord_val(reader, key, *snapshot, None).await;
  assert_client_val(client, key, 10_050, Some(b"visible")).await;
  assert_coord_val(&writer, key, commit_ts, Some(b"visible")).await;
  assert!(client.remote_rpc_cnt() > 0);
}

#[hio::test]
async fn st1_05_rpc_handover_inherits_read_upper_bound_over_quic() {
  debug_cold_pin(|| async move {
    let snap_ms = 10_503 - READ_RESERVE_MS;
    let ctx = debug_cold_pin(|| handover_takeover_and_stale(snap_ms)).await;
    debug_cold_pin(|| handover_verify_bounds(&ctx, snap_ms)).await;
  })
  .await
}

struct MatrixSeed(Vec<KvPair>, Vec<Vec<u8>>, Vec<Vec<u8>>, [u64; 2]);

#[cfg_attr(debug_assertions, inline(never))]
async fn matrix_seed_txns(client: &Client, coord: &Coord) -> MatrixSeed {
  // Build ordered keys split evenly across both shards.
  let (s0, s1) = split_keys(client, "m", 9);

  let mut expected: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
  for key in [&s0[0], &s0[1], &s0[2], &s1[0], &s1[1]] {
    put_kv(client, key, b"base").await;
    expected.insert(key.to_vec(), b"base".to_vec());
  }

  // Committed-primary/pending-secondary at <= snapshot: insert, overwrite, and delete.
  let cases: [(&[u8], &[u8], &[u8], Option<&[u8]>, u64, u64); 3] = [
    (&s0[3], b"p_ins", &s1[2], Some(b"sub_ins"), 10_020, 10_060),
    (&s0[4], b"p_ow", &s1[0], Some(b"sub_ow"), 10_030, 10_070),
    (&s0[5], b"p_del", &s1[1], None, 10_040, 10_080),
  ];
  for (p, pv, s, sv, t0, t1) in cases {
    prepare_2pc(client, coord, (p, Some(pv)), (s, sv), (t0, Some(t1))).await;
    expected.insert(p.to_vec(), pv.to_vec());
    match sv {
      Some(v) => expected.insert(s.to_vec(), v.to_vec()),
      None => expected.remove(s),
    };
  }

  // Aborted-primary/pending-secondary and future 2PC writes.
  let mut ids = [0_u64; 3];
  let (fc, fp) = ((&s1[6], b"fut_comm_p"), (&s1[4], b"fut_pend_p"));
  let extra: [(&[u8], &[u8], &[u8], &[u8], u64, Option<u64>); 3] = [
    (&s0[6], b"p_abort", &s1[3], b"sub_abort", 10_045, None),
    (fc.0, fc.1, &s0[7], b"fut_comm_s", 10_130, Some(10_140)),
    (fp.0, fp.1, &s0[8], b"fut_pend_s", 10_120, None),
  ];
  for (slot, (p, pv, s, sv, t0, t1)) in ids.iter_mut().zip(extra) {
    *slot = prepare_2pc(client, coord, (p, Some(pv)), (s, Some(sv)), (t0, t1)).await;
  }
  abort_one(client, &s0[6], ids[0], 10_045).await;

  let sorted: Vec<KvPair> = expected
    .into_iter()
    .map(|(key, val)| KvPair { key, val })
    .collect();
  assert_eq!(sorted.len(), 8);
  MatrixSeed(sorted, s0, s1, [ids[1], ids[2]])
}

#[cfg_attr(debug_assertions, inline(never))]
async fn matrix_scan_and_resolve(
  client: &Client,
  reader: &Coord,
  snapshot: HlcTs,
  seed: MatrixSeed,
) {
  let MatrixSeed(sorted, s0, s1, [t_fcomm, t_fpend]) = seed;
  // Phase A: scan every direction and limit through both cursor and stateless pagination.
  let mut captured = Vec::new();
  for reverse in [false, true] {
    for limit in [1_usize, 2, 3, 4] {
      let cursor_pages = assert_both_scans(reader, reverse, limit, snapshot).await;
      let mut expected_li = sorted.clone();
      if reverse {
        expected_li.reverse();
      }
      check_pages(&cursor_pages, &expected_li);
      captured.push((reverse, limit, cursor_pages));
    }
  }

  // Resolve every pending secondary at the snapshot and perform the future commits.
  for (k, exp) in [
    (&s1[0], Some(b"sub_ow".as_slice())),
    (&s1[2], Some(b"sub_ins".as_slice())),
    (&s1[1], None),
    (&s1[3], None),
  ] {
    assert_coord_val(reader, k, snapshot, exp).await;
  }
  for (k, txn, t0, t1) in [
    (&s0[7], t_fcomm, 10_130, 10_140),
    (&s1[4], t_fpend, 10_120, 10_150),
    (&s0[8], t_fpend, 10_120, 10_150),
  ] {
    commit_one(client, k, txn, t0, t1).await;
  }
  put_kv(client, &find_key(client, ShardId(1), "z"), b"future_put").await;
  assert!(client.remote_rpc_cnt() > 0);

  // Phase B: identical pages and has_more flags after resolution and future commits.
  for (reverse, limit, before_pages) in captured {
    let got = assert_both_scans(reader, reverse, limit, snapshot).await;
    assert_eq!(got, before_pages);
  }
}

#[hio::test]
async fn st1_05_rpc_snapshot_pagination_matrix_forward_and_backward() {
  debug_cold_pin(|| async move {
    let (_env, n1, _n2, _topo, _g, client, _ep) =
      two_node_cluster("st1-05-matrix", NOW_MS, NOW_MS).await;
    let coord = n1.coord(&client, &clock_at(NOW_MS));
    let snapshot = at(10_100);
    let seed = debug_cold_pin(|| matrix_seed_txns(&client, &coord)).await;
    let reader = n1.coord(&client, &clock_at(10_100));
    debug_cold_pin(|| matrix_scan_and_resolve(&client, &reader, snapshot, seed)).await;
  })
  .await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TailCase {
  Insert,
  Delete,
  Gap,
}

#[cfg_attr(debug_assertions, inline(never))]
async fn run_tail_case(reverse: bool, case: TailCase) {
  let snapshot = at(10_100);
  let tag = format!("st1-05-tail-{}{}", u8::from(reverse), case as u8);
  let (_env, n1, _n2, _topo, _g, client, _ep) = two_node_cluster(&tag, NOW_MS, NOW_MS).await;
  let coord = n1.coord(&client, &clock_at(NOW_MS));
  let tail = b"b".to_vec();
  let shard = shard_of(&client, &tail);
  let other = if shard.0 == 0 { ShardId(1) } else { ShardId(0) };
  let head = find_key(&client, shard, if reverse { "c" } else { "a" });
  let primary = find_key(&client, other, "z");
  put_kv(&client, &head, b"base").await;
  if case != TailCase::Insert {
    let extra = if case == TailCase::Delete {
      tail.clone()
    } else {
      find_key(&client, shard, if reverse { "a" } else { "c" })
    };
    put_kv(&client, &extra, b"base").await;
  }
  let sec_val = (case != TailCase::Delete).then_some(b"tailval".as_slice());
  let commit_ts = (case != TailCase::Gap).then_some(10_050);
  let p_pair = (primary.as_slice(), Some(b"prim".as_slice()));
  let txn_id = prepare_2pc(
    &client,
    &coord,
    p_pair,
    (&tail, sec_val),
    (10_020, commit_ts),
  )
  .await;
  let mut range = KeyRange::forward(b"a", b"d", 1);
  range.reverse = reverse;
  let before = coord_scan(&coord, &range, snapshot).await;
  if case == TailCase::Gap {
    commit_one(&client, &primary, txn_id, 10_020, 10_050).await;
  }
  assert_coord_val(&coord, &tail, snapshot, sec_val).await;
  let after = coord_scan(&coord, &range, snapshot).await;
  assert!(after.0.len() == 1 && after.0[0].key == head);
  assert_eq!(after.1, case != TailCase::Delete);
  assert_eq!(before, after);
  assert!(client.remote_rpc_cnt() > 0);
}

#[hio::test]
async fn st1_05_rpc_tail_has_more_is_stable_over_quic() {
  debug_cold_pin(|| async move {
    for reverse in [false, true] {
      for case in [TailCase::Insert, TailCase::Delete, TailCase::Gap] {
        debug_cold_pin(|| run_tail_case(reverse, case)).await;
      }
    }
  })
  .await
}
