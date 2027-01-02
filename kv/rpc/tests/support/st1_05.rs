//! Cluster harness helpers for `st1_05_rpc_test`.

use core::cell::Cell;
use std::{fs, net::SocketAddr, path::PathBuf, rc::Rc, time::Duration};

use anydb_cache_hybrid::HybridCache;
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoDelta, TopoView, single_endpoint_set};
use anydb_kv_rpc::{ClusterTxnCoord, KvRpcClient, KvRpcServer, ShardKvStore};
use anydb_kv_shard::{ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseGrant, LeaseSpi, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{JoinHandle, PlatDriver, current_net_core, debug_cold_pin, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::{HlcClock, HlcTs};

use crate::{
  cluster::{AutoPumpDriver, SharedWallClock},
  dir::next_test_dir,
  net::loopback,
  roster::install_test_roster,
  shard::make_shard_mgr,
};

pub(crate) const BUDGET: Duration = Duration::from_secs(3);
pub(crate) const NOW_MS: u64 = 10_000;

pub(crate) type Store = ShardKvStore<MemObjStore, PlatDriver, SharedWallClock>;
pub(crate) type Coord = ClusterTxnCoord<PlatDriver, Store, SharedWallClock>;
pub(crate) type Client = Rc<KvRpcClient<PlatDriver, Store>>;
pub(crate) type Lease =
  ShardLeaseClient<MemObjStore, PlatDriver, HybridCache<PlatDriver>, AutoPumpDriver>;
pub(crate) type Endpoint = PlainEndpoint<PlatDriver>;
pub(crate) type LeaseGrantPair = (Epoch, LeaseGrant);

pub(crate) fn at(ms: u64) -> HlcTs {
  HlcTs::new(ms, 0)
}

pub(crate) fn clock_at(ms: u64) -> Rc<HlcClock<SharedWallClock>> {
  Rc::new(HlcClock::new(SharedWallClock(Rc::new(Cell::new(ms))), 500).unwrap())
}

pub(crate) fn bind_ep(route_id: u8) -> Endpoint {
  let cfg = PlainCfg::new(DcidRoute::new(0, route_id))
    .with_mode(PlainMode::Crc32c)
    .with_max_streams_bidi(100_000);
  PlainEndpoint::bind(current_net_core(), loopback(), cfg).unwrap()
}

pub(crate) fn member_topo() -> TopoView {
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

pub(crate) fn set_owner(
  topo: &mut TopoView,
  shard: ShardId,
  owner: NodeId,
  epoch: Epoch,
) -> TopoDelta {
  let ver = topo.ver();
  let cfg = OwnerOverride {
    owner,
    epoch,
    expire_ms: None,
    reason: OverrideReason::Failover,
  };
  topo.set_shard_override_at_ver(shard, cfg, ver).unwrap()
}

pub(crate) struct Env {
  dir: PathBuf,
  obj: MemObjStore,
  witness: MemConsensusCluster,
}

impl Env {
  pub(crate) async fn spawn(&self, id: NodeId, clock_ms: u64) -> Node {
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

pub(crate) struct Node {
  pub(crate) mgr: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  pub(crate) lease: Lease,
  pub(crate) addr: SocketAddr,
  task: Option<JoinHandle<()>>,
  now: Rc<Cell<u64>>,
}

impl Node {
  pub(crate) fn coord(&self, client: &Client, hlc: &Rc<HlcClock<SharedWallClock>>) -> Coord {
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

#[cfg_attr(debug_assertions, inline(never))]
pub(crate) async fn acquire_and_roster(
  node: &mut Node,
  shard: ShardId,
  members: &[u64],
) -> LeaseGrant {
  let grant = debug_cold_pin(|| node.lease.acquire(shard)).await.unwrap();
  debug_cold_pin(|| install_test_roster(&node.mgr, shard, grant.epoch, members)).await;
  grant
}

pub(crate) async fn two_node_cluster(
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
    let store1 = ShardKvStore::with_clock(Rc::clone(&n1.mgr), clock_at(n1_ms), Rc::clone(&n1.now));
    let client = Rc::new(KvRpcClient::new(router, store1, BUDGET, 3));
    let ep = bind_ep(99);
    let conn = debug_cold_pin(|| ep.connect(n2.addr)).await.unwrap();
    client.add_peer(NodeId(2), RpcClient::new(conn));
    (env, n1, n2, topo, (g1.epoch, g2), client, ep)
  })
  .await
}
