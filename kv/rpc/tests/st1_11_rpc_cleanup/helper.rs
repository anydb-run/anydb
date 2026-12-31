//! Shared harness for ST1_11 deferred confirmation and cleanup RPC tests.

use core::cell::Cell;
use std::{collections::BTreeMap, fs, net::SocketAddr, path::PathBuf, rc::Rc, time::Duration};

use anydb_cache_hybrid::HybridCache;
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KV_WIRE_VERSION, KvRpcClient, KvRpcErr, KvRpcServer, KvTxnCleanupReq,
  KvTxnCommitReq, KvTxnPrepareItem, KvTxnPrepareReq, ShardKvStore, TxnCommitCtx,
};
use anydb_kv_shard::{ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseSpi, NodeRoleMask};
use anydb_spi_kv::{ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::{HlcClock, HlcTs};

use super::{
  cluster::{AutoPumpDriver, SharedWallClock},
  dir::next_test_dir,
  net::loopback,
  roster::install_test_roster,
  shard::make_shard_mgr,
};

pub(super) const BUDGET: Duration = Duration::from_secs(3);
pub(super) const NOW_MS: u64 = 10_000;

pub(super) type Store = ShardKvStore<MemObjStore, PlatDriver, SharedWallClock>;
pub(super) type Coord = ClusterTxnCoord<PlatDriver, Store, SharedWallClock>;
pub(super) type Client = Rc<KvRpcClient<PlatDriver, Store>>;
pub(super) type Lease =
  ShardLeaseClient<MemObjStore, PlatDriver, HybridCache<PlatDriver>, AutoPumpDriver>;
pub(super) type Endpoint = PlainEndpoint<PlatDriver>;
pub(super) type LeaseGrantPair = (Epoch, anydb_spi_cluster::LeaseGrant);

pub(super) fn clock_at(ms: u64) -> Rc<HlcClock<SharedWallClock>> {
  Rc::new(HlcClock::new(SharedWallClock(Rc::new(Cell::new(ms))), 500).unwrap())
}

pub(super) fn bind_ep(route_id: u8) -> Endpoint {
  let cfg = PlainCfg::new(DcidRoute::new(0, route_id))
    .with_mode(PlainMode::Crc32c)
    .with_max_streams_bidi(100_000);
  PlainEndpoint::bind(current_net_core(), loopback(), cfg).unwrap()
}

pub(super) fn member_topo() -> TopoView {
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

pub(super) fn set_owner(topo: &mut TopoView, shard: ShardId, owner: NodeId, epoch: Epoch) {
  let ver = topo.ver();
  let cfg = OwnerOverride {
    owner,
    epoch,
    expire_ms: None,
    reason: OverrideReason::Failover,
  };
  topo.set_shard_override_at_ver(shard, cfg, ver).unwrap();
}

pub(super) struct Env {
  dir: PathBuf,
  obj: MemObjStore,
  witness: MemConsensusCluster,
}

impl Env {
  pub(super) fn new(tag: &str) -> Self {
    Self {
      dir: next_test_dir(tag),
      obj: MemObjStore::new(),
      witness: MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]),
    }
  }

  pub(super) async fn spawn(&self, id: NodeId, clock_ms: u64) -> Node {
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
    let task = spawn_local(async move {
      let _ = srv.serve().await;
    });
    Node {
      mgr,
      lease,
      store,
      addr,
      task: Some(task),
      now,
    }
  }
}

impl Drop for Env {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.dir);
  }
}

pub(super) struct Node {
  pub(super) mgr: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  pub(super) lease: Lease,
  pub(super) store: Store,
  pub(super) addr: SocketAddr,
  task: Option<JoinHandle<()>>,
  now: Rc<Cell<u64>>,
}

impl Node {
  pub(super) fn coord(&self, client: &Client, hlc: &Rc<HlcClock<SharedWallClock>>) -> Coord {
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

pub(super) async fn two_node_cluster(
  tag: &str,
) -> (Env, Node, Node, TopoView, LeaseGrantPair, Client, Endpoint) {
  let env = Env::new(tag);
  let mut n1 = env.spawn(NodeId(1), NOW_MS).await;
  let mut n2 = env.spawn(NodeId(2), NOW_MS).await;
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
}

fn put_op(val: &[u8]) -> WriteOp {
  WriteOp::Put(val.to_vec())
}

fn shard_of(client: &Client, key: &[u8]) -> ShardId {
  client.route_key(key, NOW_MS).unwrap().shard
}

pub(super) fn find_key(client: &Client, shard: ShardId, prefix: &str) -> Vec<u8> {
  (0..4096_u32)
    .map(|i| format!("{prefix}{i:04}").into_bytes())
    .find(|k| shard_of(client, k) == shard)
    .expect("key for shard")
}

pub(super) fn put_ctx(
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

/// Inputs for a single-shard prepare of one key.
pub(super) struct PrepareKeyArgs<'a> {
  pub(super) key: &'a [u8],
  pub(super) primary: &'a [u8],
  pub(super) is_primary: bool,
  pub(super) val: &'a [u8],
  pub(super) txn_id: u64,
  pub(super) start_ts: HlcTs,
  pub(super) lock_ttl_ms: u64,
}

pub(super) async fn prepare_key(client: &Client, args: PrepareKeyArgs<'_>) {
  let item = KvTxnPrepareItem::from_parts(
    args.key.to_vec(),
    put_op(args.val),
    WriteCond::None,
    0,
    args.start_ts,
  );
  let req = KvTxnPrepareReq {
    shard_id: 0,
    epoch: None,
    txn_id: args.txn_id,
    start_ms: args.start_ts.physical_ms,
    start_log: args.start_ts.logical,
    primary_key: args.primary.to_vec(),
    is_primary: args.is_primary,
    lock_ttl_ms: args.lock_ttl_ms,
    item_li: vec![item],
  };
  client.txn_prepare(args.key, req, NOW_MS).await.unwrap();
}

pub(super) async fn commit_key(
  client: &Client,
  key: &[u8],
  txn_id: u64,
  start_ts: HlcTs,
  commit_ts: HlcTs,
) -> Result<(), KvRpcErr> {
  client
    .txn_commit(
      key,
      KvTxnCommitReq {
        shard_id: 0,
        epoch: None,
        txn_id,
        start_ms: start_ts.physical_ms,
        start_log: start_ts.logical,
        commit_ms: commit_ts.physical_ms,
        commit_log: commit_ts.logical,
      },
      NOW_MS,
    )
    .await
    .map(|_| ())
}

pub(super) fn cleanup_req(safe_ts: HlcTs) -> KvTxnCleanupReq {
  KvTxnCleanupReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: 0,
    epoch: None,
    safe_ms: safe_ts.physical_ms,
    safe_log: safe_ts.logical,
    absorbed_seq: None,
    batch_limit: 0,
  }
}
