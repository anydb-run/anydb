use core::cell::{Cell, RefCell};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{KvRpcClient, KvRpcServer, ShardKvStore};
use anydb_kv_shard::{HotCfg, ShardLeaseClient, ShardMgr};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  CommittedEntry, ConsensusDriver, ConsensusEvent, DriverErr, DriverResult, LeaseGrant, LeaseSpi,
  NodeRoleMask, ProposalTicket, Slot, ValueKey,
};
use anydb_spi_kv::{KvStore, ShardFence};
use anydb_spi_type::{DeadlineMs, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::server::kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore};
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_cache::RegionCfg;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hio_trait::{Clock, IoDriver, IoResult};
use hlc_clock::{HlcClock, SysWallClock};

pub(super) const SHARD_CNT: u32 = 8;

thread_local! {
  static SRV_TMP_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_dir(tag: &str) -> PathBuf {
  let seq = SRV_TMP_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-srv-if17-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

pub(super) fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[derive(Default)]
struct SharedConsensusLog {
  entries: Vec<CommittedEntry>,
}

struct SharedConsensusDriver {
  node: NodeId,
  log: Rc<RefCell<SharedConsensusLog>>,
  cursor: usize,
  seq: u64,
  fenced: bool,
}

impl SharedConsensusDriver {
  fn new(node: NodeId, log: Rc<RefCell<SharedConsensusLog>>) -> Self {
    Self {
      node,
      log,
      cursor: 0,
      seq: 0,
      fenced: false,
    }
  }
}

impl ConsensusDriver for SharedConsensusDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    if self.fenced {
      return Err(DriverErr::Fenced);
    }
    self.seq += 1;
    let key = ValueKey {
      origin: self.node,
      incarnation: 1,
      seq: self.seq,
    };
    let mut log = self.log.borrow_mut();
    let slot = Slot(log.entries.len() as u64);
    log.entries.push(CommittedEntry {
      slot,
      key,
      payload: payload.to_vec(),
    });
    Ok(ProposalTicket { key, slot })
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    let log = self.log.borrow();
    let mut out = Vec::new();
    while self.cursor < log.entries.len() {
      out.push(ConsensusEvent::Commit(log.entries[self.cursor].clone()));
      self.cursor += 1;
    }
    out
  }

  fn committed_slot(&self) -> Option<Slot> {
    let len = self.log.borrow().entries.len();
    if len == 0 {
      None
    } else {
      Some(Slot((len - 1) as u64))
    }
  }

  async fn compact_through(&mut self, _through: Slot, _state_byte: &[u8]) -> DriverResult<()> {
    Ok(())
  }

  fn fence(&mut self) {
    self.fenced = true;
  }

  fn is_fenced(&self) -> bool {
    self.fenced
  }
}

type TestLeaseClient = ShardLeaseClient<
  MemObjStore,
  PlatDriver,
  HybridCache<MemObjStore, PlatDriver>,
  SharedConsensusDriver,
>;

pub(super) struct ServerNode {
  pub(super) id: NodeId,
  pub(super) mgr: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  pub(super) store: ShardKvStore<MemObjStore, PlatDriver, SysWallClock>,
  lease_client: RefCell<Option<TestLeaseClient>>,
  pub(super) addr: SocketAddr,
  _srv_task: JoinHandle<()>,
}

impl ServerNode {
  pub(super) async fn acquire_shard(&self, shard: ShardId) -> LeaseGrant {
    let mut client = self.lease_client.borrow_mut().take().expect("lease client");
    let grant = client.acquire(shard).await.unwrap();
    *self.lease_client.borrow_mut() = Some(client);
    grant
  }

  pub(super) async fn revoke_shard(&self, grant: LeaseGrant) {
    let mut client = self.lease_client.borrow_mut().take().expect("lease client");
    client.revoke(grant).await.unwrap();
    *self.lease_client.borrow_mut() = Some(client);
  }
}

pub(super) struct RemoteCluster {
  dir: PathBuf,
  pub(super) topo: RefCell<TopoView>,
  pub(super) grants: RefCell<Vec<LeaseGrant>>,
  pub(super) nodes: Vec<ServerNode>,
  pub(super) cli_ep: PlainEndpoint<PlatDriver>,
}

impl Drop for RemoteCluster {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.dir);
  }
}

impl RemoteCluster {
  pub(super) async fn start(tag: &str) -> Self {
    let dir = next_dir(tag);
    let obj = MemObjStore::new();
    let now_cell = Rc::new(Cell::new(10_000_u64));
    let hlc = Rc::new(HlcClock::new(SysWallClock, 500).unwrap());
    let log = Rc::new(RefCell::new(SharedConsensusLog::default()));
    let driver = hio::try_current_driver().expect("active hio driver");

    let mut topo = TopoView::default();
    let ep = single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap();
    for id in [NodeId(2), NodeId(3)] {
      topo
        .join_member(id, 1, ep.clone(), NodeRoleMask::DATA, DeadlineMs(id.0))
        .unwrap();
      topo
        .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
        .unwrap();
    }

    let mut nodes = Vec::with_capacity(2);
    for (idx, id) in [NodeId(2), NodeId(3)].into_iter().enumerate() {
      let cache_dir = dir.join(format!("cache-n{}", id.0));
      let disk = open_region_cache(driver.clone(), RegionCfg::new(&cache_dir, 2, 16 * 1024))
        .await
        .unwrap();
      let cache = HybridCache::new(512 * 1024, disk, obj.clone());
      let mgr = Rc::new(
        ShardMgr::new(id, 60_000, obj.clone(), cache, HotCfg::default())
          .unwrap()
          .with_clock_ms(Rc::clone(&now_cell)),
      );
      let lease_client = ShardLeaseClient::new(
        Rc::clone(&mgr),
        SharedConsensusDriver::new(id, Rc::clone(&log)),
      );
      let store = ShardKvStore::with_clock(Rc::clone(&mgr), Rc::clone(&hlc), Rc::clone(&now_cell));
      let ep = PlainEndpoint::bind(
        current_net_core(),
        loopback(),
        PlainCfg::new(DcidRoute::new(0, (idx + 2) as u8))
          .with_mode(PlainMode::Crc32c)
          .with_max_streams_bidi(10_000),
      )
      .unwrap();
      let addr = ep.local_addr().unwrap();
      let srv = KvRpcServer::new(ep, store.clone());
      let srv_task = spawn_local(async move {
        let _ = srv.serve().await;
      });
      nodes.push(ServerNode {
        id,
        mgr,
        store,
        lease_client: RefCell::new(Some(lease_client)),
        addr,
        _srv_task: srv_task,
      });
    }

    let mut grants = Vec::with_capacity(SHARD_CNT as usize);
    for sid in 0..u64::from(SHARD_CNT) {
      let owner_idx = (sid % 2) as usize;
      let grant = nodes[owner_idx].acquire_shard(ShardId(sid)).await;
      grants.push(grant);
      let v = topo.ver();
      topo
        .set_shard_override_at_ver(
          ShardId(sid),
          OwnerOverride {
            owner: grant.owner,
            epoch: grant.epoch,
            expire_ms: None,
            reason: OverrideReason::Failover,
          },
          v,
        )
        .unwrap();
    }

    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 9))
        .with_mode(PlainMode::Crc32c)
        .with_max_streams_bidi(10_000),
    )
    .unwrap();

    Self {
      dir,
      topo: RefCell::new(topo),
      grants: RefCell::new(grants),
      nodes,
      cli_ep,
    }
  }

  pub(super) async fn new_remote_backend(
    &self,
    client_node: NodeId,
    timeout: Duration,
  ) -> NodeKvBackend {
    let router = ClusterRouter::new(client_node, SHARD_CNT, self.topo.borrow().clone()).unwrap();
    let client = Rc::new(KvRpcClient::new(router, NodeLocalKv::default(), timeout, 3));
    for n in &self.nodes {
      let conn = self.cli_ep.connect(n.addr).await.unwrap();
      client.add_peer(n.id, RpcClient::new(conn));
    }
    let remote = RemoteKvStore::new(client).unwrap();
    NodeKvBackend::remote(remote)
  }
}

pub(super) fn all_fences(backend: &NodeKvBackend) -> Vec<ShardFence> {
  let mut out = Vec::new();
  for i in 0..256_u32 {
    let k = format!("probe:{i}").into_bytes();
    let f = backend.shard_fence(&k).unwrap();
    if !out
      .iter()
      .any(|existing: &ShardFence| existing.shard == f.shard)
    {
      out.push(f);
    }
    if out.len() == SHARD_CNT as usize {
      break;
    }
  }
  out
}

pub(super) struct SimClockPlatDriver {
  plat: Rc<PlatDriver>,
  now_ns: Cell<u64>,
}

impl SimClockPlatDriver {
  pub(super) fn new(plat: Rc<PlatDriver>, start_ms: u64) -> Self {
    Self {
      plat,
      now_ns: Cell::new(start_ms.saturating_mul(1_000_000)),
    }
  }
}

impl Clock for SimClockPlatDriver {
  fn now_ns(&self) -> u64 {
    self.now_ns.get()
  }
}

impl IoDriver for SimClockPlatDriver {
  type Wake = <PlatDriver as IoDriver>::Wake;

  fn local_wake(&self) -> Self::Wake {
    self.plat.local_wake()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.plat.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    if let Some(dur) = timeout {
      let step_ns = u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX).max(1);
      self.now_ns.set(self.now_ns.get().saturating_add(step_ns));
      self.plat.submit_wait(Some(Duration::ZERO))
    } else {
      self.plat.submit_wait(timeout)
    }
  }

  fn reclaim_idle(&self) {
    self.plat.reclaim_idle();
  }
}
