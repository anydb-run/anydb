use core::{
  cell::{Cell, RefCell},
  future::Future,
  mem::size_of,
  pin::{Pin, pin},
  task::{Context, Poll},
};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_cluster_consensus::{
  CrashableMemLog, DurableLog, SpiConsensusDriver, WitnessDriver, WitnessNetCfg, WitnessNode,
};
use anydb_kv_shard::{HotCfg, ShardErr, ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::conformance::{LeaseTestCtrl, verify_lease_spi};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{DriverErr, LeaseSpi};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio::{PlatDriver, current_net_core, spawn_local, time::sleep};
use hio_cache::RegionCfg;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use memento_hash::NodeId as RingNodeId;
use quepaxa_io::{ConsensusCfg, PersistRecord, Proposal, Slot, Snapshot, ValueKey};

thread_local! {
  static TMP_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_dir(tag: &str) -> PathBuf {
  let seq = TMP_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-shard-spi-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[derive(Clone, Copy)]
enum FaultAction {
  FailOnce,
  HangForever,
}

#[derive(Clone)]
struct FaultObjStore {
  inner: MemObjStore,
  fence_fault: Rc<RefCell<Option<FaultAction>>>,
  put_fault: Rc<RefCell<Option<FaultAction>>>,
}

impl FaultObjStore {
  fn new(inner: MemObjStore) -> Self {
    Self {
      inner,
      fence_fault: Rc::new(RefCell::new(None)),
      put_fault: Rc::new(RefCell::new(None)),
    }
  }

  fn arm_fence_fail_once(&self) {
    *self.fence_fault.borrow_mut() = Some(FaultAction::FailOnce);
  }

  fn arm_fence_hang(&self) {
    *self.fence_fault.borrow_mut() = Some(FaultAction::HangForever);
  }

  fn arm_put_fail_once(&self) {
    *self.put_fault.borrow_mut() = Some(FaultAction::FailOnce);
  }

  fn arm_put_hang(&self) {
    *self.put_fault.borrow_mut() = Some(FaultAction::HangForever);
  }

  fn clear_faults(&self) {
    *self.fence_fault.borrow_mut() = None;
    *self.put_fault.borrow_mut() = None;
  }
}

struct PendingForever;

impl Future for PendingForever {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    Poll::Pending
  }
}

impl ObjStore for FaultObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let act = *self.put_fault.borrow();
    match act {
      Some(FaultAction::FailOnce) => {
        *self.put_fault.borrow_mut() = None;
        return Err(ObjErr::Backend("injected put failure".into()));
      }
      Some(FaultAction::HangForever) => {
        PendingForever.await;
      }
      None => {}
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    let act = *self.fence_fault.borrow();
    match act {
      Some(FaultAction::FailOnce) => {
        *self.fence_fault.borrow_mut() = None;
        return Err(ObjErr::Backend("injected recovery fence failure".into()));
      }
      Some(FaultAction::HangForever) => {
        PendingForever.await;
      }
      None => {}
    }
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn net_cfg() -> WitnessNetCfg {
  WitnessNetCfg {
    tick_interval: Duration::from_millis(12),
    rpc_timeout: Duration::from_millis(200),
    connect_timeout: Duration::from_millis(200),
    reconnect_backoff: Duration::from_millis(12),
    ..WitnessNetCfg::default()
  }
}

struct SharedWitnessDriver(Rc<WitnessNode<PlatDriver, CrashableMemLog>>);

impl anydb_spi_cluster::ConsensusDriver for SharedWitnessDriver {
  async fn propose(
    &mut self,
    payload: &[u8],
  ) -> anydb_spi_cluster::DriverResult<anydb_spi_cluster::ProposalTicket> {
    let (key, slot) = self
      .0
      .propose(payload.to_vec())
      .await
      .map_err(DriverErr::from)?;
    Ok(anydb_spi_cluster::ProposalTicket {
      key: anydb_spi_cluster::ValueKey {
        origin: NodeId(key.origin.0),
        seq: key.seq,
      },
      slot: anydb_spi_cluster::Slot(slot.0),
    })
  }

  fn drain_events(&mut self) -> Vec<anydb_spi_cluster::ConsensusEvent> {
    self.0.drain_events()
  }

  fn committed_slot(&self) -> Option<anydb_spi_cluster::Slot> {
    self
      .0
      .committed_slot()
      .map(|s| anydb_spi_cluster::Slot(s.0))
  }

  async fn compact_through(
    &mut self,
    through: anydb_spi_cluster::Slot,
    state_byte: &[u8],
  ) -> anydb_spi_cluster::DriverResult<()> {
    let _ = self
      .0
      .compact_through(quepaxa_io::Slot(through.0), state_byte.to_vec())
      .await
      .map_err(DriverErr::from)?;
    Ok(())
  }

  fn fence(&mut self) {
    self.0.fence();
  }

  fn is_fenced(&self) -> bool {
    self.0.is_fenced()
  }
}

struct ClusterLeaseHarness {
  members: Vec<NodeId>,
  ring_members: Vec<RingNodeId>,
  logs: Vec<CrashableMemLog>,
  nodes: Vec<Rc<WitnessNode<PlatDriver, CrashableMemLog>>>,
  clock_ms: Rc<Cell<u64>>,
  dirs: Vec<PathBuf>,
}

impl ClusterLeaseHarness {
  async fn start(node_cnt: u64) -> Self {
    let members: Vec<NodeId> = (1..=node_cnt).map(NodeId).collect();
    let ring_members: Vec<RingNodeId> = (1..=node_cnt).map(RingNodeId).collect();
    let mut logs = Vec::with_capacity(members.len());
    let mut nodes = Vec::with_capacity(members.len());
    let cfg_net = net_cfg();
    for &id in &ring_members {
      let c_cfg = ConsensusCfg {
        self_id: id,
        member_li: ring_members.clone(),
        retransmit_tick: 2,
        heartbeat_tick: 2,
        max_payload_byte: 4096,
      };
      let log = CrashableMemLog::new();
      logs.push(log.clone());
      let driver = WitnessDriver::open(c_cfg, log, 0).await.unwrap();
      let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
      let srv_ep = PlainEndpoint::bind(
        current_net_core(),
        loopback(),
        PlainCfg::new(route)
          .with_mode(PlainMode::Crc32c)
          .with_handshake_timeout(cfg_net.connect_timeout),
      )
      .unwrap();
      let cli_ep = PlainEndpoint::bind(
        current_net_core(),
        loopback(),
        PlainCfg::new(route)
          .with_mode(PlainMode::Crc32c)
          .with_handshake_timeout(cfg_net.connect_timeout),
      )
      .unwrap();
      let wnode = WitnessNode::start(driver, srv_ep, cli_ep, cfg_net.clone()).unwrap();
      nodes.push(Rc::new(wnode));
    }
    let addrs: Vec<SocketAddr> = nodes.iter().map(|n| n.local_addr()).collect();
    for (i, n) in nodes.iter().enumerate() {
      for (j, &id) in ring_members.iter().enumerate() {
        if i != j {
          n.try_set_peer_addr(id, addrs[j]).unwrap();
        }
      }
    }
    Self {
      members,
      ring_members,
      logs,
      nodes,
      clock_ms: Rc::new(Cell::new(1_000)),
      dirs: Vec::new(),
    }
  }

  async fn restart_node(&mut self, node_idx: usize) {
    let old = self.nodes[node_idx].clone();
    old.shutdown().await;
    drop(old);
    let id = self.ring_members[node_idx];
    let cfg_net = net_cfg();
    let c_cfg = ConsensusCfg {
      self_id: id,
      member_li: self.ring_members.clone(),
      retransmit_tick: 2,
      heartbeat_tick: 2,
      max_payload_byte: 4096,
    };
    let driver = WitnessDriver::open(c_cfg, self.logs[node_idx].clone(), 0)
      .await
      .unwrap();
    let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
    let srv_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(route)
        .with_mode(PlainMode::Crc32c)
        .with_handshake_timeout(cfg_net.connect_timeout),
    )
    .unwrap();
    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(route)
        .with_mode(PlainMode::Crc32c)
        .with_handshake_timeout(cfg_net.connect_timeout),
    )
    .unwrap();
    let restarted = Rc::new(WitnessNode::start(driver, srv_ep, cli_ep, cfg_net).unwrap());
    self.nodes[node_idx] = restarted;
    let addrs: Vec<SocketAddr> = self.nodes.iter().map(|n| n.local_addr()).collect();
    for (i, n) in self.nodes.iter().enumerate() {
      for (j, &peer_id) in self.ring_members.iter().enumerate() {
        if i != j {
          n.try_set_peer_addr(peer_id, addrs[j]).unwrap();
        }
      }
    }
  }

  async fn make_client(
    &mut self,
    tag: &str,
    node_idx: usize,
    obj: FaultObjStore,
    ttl_ms: u64,
    quorum_timeout: Duration,
  ) -> ShardLeaseClient<
    FaultObjStore,
    PlatDriver,
    HybridCache<FaultObjStore, PlatDriver>,
    SharedWitnessDriver,
  > {
    let dir = next_dir(tag);
    self.dirs.push(dir.clone());
    let driver = hio::try_current_driver().expect("active hio driver");
    let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 16 * 1024))
      .await
      .unwrap();
    let cache = HybridCache::new(512 * 1024, disk, obj.clone());
    let mgr = Rc::new(
      ShardMgr::new(
        self.members[node_idx],
        ttl_ms,
        obj,
        cache,
        HotCfg::default(),
      )
      .unwrap()
      .with_clock_ms(Rc::clone(&self.clock_ms)),
    );
    ShardLeaseClient::new(mgr, SharedWitnessDriver(Rc::clone(&self.nodes[node_idx])))
      .with_event_notify(self.nodes[node_idx].event_notify())
      .with_quorum_timeout(quorum_timeout)
  }

  fn set_isolated(&self, node: NodeId, isolated: bool) {
    let target = RingNodeId(node.0);
    for n in &self.nodes {
      if n.self_id() == target {
        for &peer in &self.ring_members {
          if peer != target {
            n.set_peer_blocked(peer, isolated);
          }
        }
      } else {
        n.set_peer_blocked(target, isolated);
      }
    }
  }

  async fn shutdown(self) {
    for n in self.nodes {
      n.shutdown().await;
    }
    for d in self.dirs {
      let _ = fs::remove_dir_all(&d);
    }
  }
}

struct RealLeaseCtrl {
  members: Vec<RingNodeId>,
  nodes: Vec<Rc<WitnessNode<PlatDriver, CrashableMemLog>>>,
  clock_ms: Rc<Cell<u64>>,
  ttl_ms: u64,
}

impl LeaseTestCtrl for RealLeaseCtrl {
  fn set_isolated(&mut self, node: NodeId, isolated: bool) {
    let target = RingNodeId(node.0);
    for n in &self.nodes {
      if n.self_id() == target {
        for &peer in &self.members {
          if peer != target {
            n.set_peer_blocked(peer, isolated);
          }
        }
      } else {
        n.set_peer_blocked(target, isolated);
      }
    }
  }

  fn now_ms(&self) -> u64 {
    self.clock_ms.get()
  }

  fn advance_ms(&mut self, delta_ms: u64) {
    self
      .clock_ms
      .set(self.clock_ms.get().saturating_add(delta_ms));
  }

  fn advance_past_ttl(&mut self) {
    self.clock_ms.set(
      self
        .clock_ms
        .get()
        .saturating_add(self.ttl_ms)
        .saturating_add(100),
    );
  }
}

#[hio::test]
async fn if08_real_consensus_passes_shared_conformance_with_minority_no_quorum() {
  let obj = FaultObjStore::new(MemObjStore::new());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut client_a = h
    .make_client("conf-a", 0, obj.clone(), 500, Duration::from_millis(250))
    .await;
  let mut client_b = h
    .make_client("conf-b", 1, obj, 500, Duration::from_millis(250))
    .await;
  let mut ctrl = RealLeaseCtrl {
    members: h.ring_members.clone(),
    nodes: h.nodes.clone(),
    clock_ms: Rc::clone(&h.clock_ms),
    ttl_ms: 500,
  };

  verify_lease_spi(
    &mut client_a,
    &mut client_b,
    &mut ctrl,
    ShardId(11),
    NodeId(1),
    NodeId(2),
  )
  .await
  .unwrap();

  h.shutdown().await;
}

#[hio::test]
async fn if08_case1_isolated_old_owner_renew_returns_no_quorum_and_deadline_unchanged() {
  let obj = FaultObjStore::new(MemObjStore::new());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1 = h
    .make_client("iso-n1", 0, obj.clone(), 1_000, Duration::from_millis(200))
    .await;
  let c2 = h
    .make_client("iso-n2", 1, obj, 1_000, Duration::from_millis(400))
    .await;

  let shard = ShardId(21);
  let grant1 = c1.acquire(shard).await.unwrap();
  let orig_deadline = grant1.expire_ms;

  // Verify majority observer sees active lease at epoch 1.
  let view_before = c2.authoritative_sync_view(shard).await.unwrap().unwrap();
  let obs_before = view_before.serviceable.unwrap();
  assert_eq!(obs_before.owner, grant1.owner);
  assert_eq!(obs_before.epoch, grant1.epoch);

  // Isolate node 1; renew before expiry must return NoQuorum and leave majority deadline intact.
  h.set_isolated(NodeId(1), true);
  h.clock_ms.set(1_200);
  let renew_res = c1.renew(grant1).await;
  assert_eq!(renew_res, Err(DriverErr::NoQuorum));

  let view_after = c2.authoritative_sync_view(shard).await.unwrap().unwrap();
  assert_eq!(view_after.serviceable, Some(obs_before));

  // Advance past full TTL and confirm majority can take over at higher epoch; healed node 1 is fenced.
  h.clock_ms.set(orig_deadline.0 + 30);
  let mut c2_mut = c2;
  let grant2 = c2_mut.acquire(shard).await.unwrap();
  assert_eq!(grant2.epoch, Epoch(2));

  h.set_isolated(NodeId(1), false);
  assert_eq!(
    c1.renew(grant1).await,
    Err(DriverErr::StaleEpoch {
      expected: Epoch(2),
      actual: Epoch(1),
    })
  );

  h.shutdown().await;
}

#[hio::test]
async fn if08_case2_recovery_hang_and_failure_publish_zero_serviceable_grants() {
  let obj = FaultObjStore::new(MemObjStore::new());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1 = h
    .make_client("rec-n1", 0, obj.clone(), 1_000, Duration::from_millis(500))
    .await;
  let mut c2 = h
    .make_client("rec-n2", 1, obj.clone(), 1_000, Duration::from_millis(500))
    .await;
  let shard = ShardId(31);

  // 1. Fail recovery once: fenced_epoch advances to 1, but serviceable grant count stays 0.
  obj.arm_fence_fail_once();
  let fail_res = c1.acquire(shard).await;
  assert!(fail_res.is_err());
  assert_eq!(c1.published_serviceable_cnt(), 0);
  let view1 = c2.authoritative_sync_view(shard).await.unwrap().unwrap();
  assert_eq!(view1.fenced_epoch, Epoch(1));
  assert_eq!(view1.serviceable, None);

  // 2. Hang recovery once and cancel it: fenced_epoch advances to 2, serviceable stays None.
  obj.arm_fence_hang();
  {
    let mut fut = pin!(c1.acquire(shard));
    let _ = hio::select(fut.as_mut(), sleep(Duration::from_millis(60))).await;
  }
  obj.clear_faults();
  assert_eq!(c1.published_serviceable_cnt(), 0);
  let view2 = c2.authoritative_sync_view(shard).await.unwrap().unwrap();
  assert_eq!(view2.fenced_epoch, Epoch(2));
  assert_eq!(view2.serviceable, None);

  // 3. Recovery succeeds on node 2 -> only new epoch 3 is serviceable; older epochs rejected.
  let grant3 = c2.acquire(shard).await.unwrap();
  assert_eq!(grant3.epoch, Epoch(3));
  assert_eq!(c2.published_serviceable_cnt(), 1);
  assert_eq!(c2.verify(grant3).await.unwrap(), grant3);

  let stale_grant = anydb_spi_cluster::LeaseGrant {
    shard,
    owner: NodeId(1),
    epoch: Epoch(1),
    expire_ms: DeadlineMs(2_000),
  };
  assert_eq!(
    c1.verify(stale_grant).await,
    Err(DriverErr::StaleEpoch {
      expected: Epoch(3),
      actual: Epoch(1),
    })
  );

  h.shutdown().await;
}

#[hio::test]
async fn if08_case3_drain_fail_or_cancel_rejects_renew_without_extending_deadline() {
  let obj = FaultObjStore::new(MemObjStore::new());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1 = h
    .make_client("drn-n1", 0, obj.clone(), 1_000, Duration::from_millis(500))
    .await;
  let c2 = h
    .make_client("drn-n2", 1, obj.clone(), 1_000, Duration::from_millis(500))
    .await;
  let shard = ShardId(41);

  let grant1 = c1.acquire(shard).await.unwrap();
  let orig_deadline = grant1.expire_ms;
  let view_a_before = c2.authoritative_sync_view(shard).await.unwrap().unwrap();
  let eng = c1.shard_mgr().engine(shard, 1_050).unwrap();
  eng.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();

  // Subcase A: drain_shard fails during flush_wal/flush.
  obj.arm_put_fail_once();
  let drain_err = c1.shard_mgr().drain_shard(shard).await.unwrap_err();
  assert!(matches!(drain_err, ShardErr::Lsm(_)));

  // Renew before original deadline must be rejected with Fenced AND deadline untouched.
  h.clock_ms.set(1_200);
  assert_eq!(c1.renew(grant1).await, Err(DriverErr::Fenced));
  let view_a = c2.authoritative_sync_view(shard).await.unwrap().unwrap();
  assert_eq!(view_a.serviceable, view_a_before.serviceable);

  // Subcase B: fresh takeover at epoch 2, then cancel drain_shard mid-flush.
  h.clock_ms.set(orig_deadline.0 + 30);
  let mut c2_mut = c2;
  let grant2 = c2_mut.acquire(shard).await.unwrap();
  let deadline2 = grant2.expire_ms;
  let view_b_before = c1.authoritative_sync_view(shard).await.unwrap().unwrap();
  let eng2 = c2_mut.shard_mgr().engine(shard, deadline2.0 - 500).unwrap();
  eng2.put(b"k2".to_vec(), b"v2".to_vec()).await.unwrap();

  obj.arm_put_hang();
  {
    let mut drain_fut = pin!(c2_mut.shard_mgr().drain_shard(shard));
    let _ = hio::select(drain_fut.as_mut(), sleep(Duration::from_millis(40))).await;
  }
  obj.clear_faults();

  assert_eq!(c2_mut.renew(grant2).await, Err(DriverErr::Fenced));
  let view_b = c1.authoritative_sync_view(shard).await.unwrap().unwrap();
  assert_eq!(view_b.serviceable, view_b_before.serviceable);

  h.shutdown().await;
}

#[hio::test]
async fn if08_target_offline_suspended_failed_zero_serviceable_and_recovery_reads_old_data() {
  let obj = FaultObjStore::new(MemObjStore::new());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1 = h
    .make_client("take-n1", 0, obj.clone(), 500, Duration::from_millis(200))
    .await;
  let mut c2 = h
    .make_client("take-n2", 1, obj.clone(), 500, Duration::from_millis(200))
    .await;
  let c3 = h
    .make_client("take-n3", 2, obj.clone(), 500, Duration::from_millis(200))
    .await;
  let shard = ShardId(55);

  // Node 1 acquires shard, writes durable data, then its lease expires.
  let grant1 = c1.acquire(shard).await.unwrap();
  let _ = c2.authoritative_sync_view(shard).await.unwrap();
  let eng1 = c1.shard_mgr().engine(shard, h.clock_ms.get()).unwrap();
  eng1
    .put(b"old-k".to_vec(), b"old-v".to_vec())
    .await
    .unwrap();
  eng1.flush_wal().await.unwrap();
  h.clock_ms.set(grant1.expire_ms.0 + 20);

  // 1. Target Node 2 offline/isolated -> 0 serviceable takeover grants.
  h.set_isolated(NodeId(2), true);
  assert_eq!(c2.acquire(shard).await, Err(DriverErr::NoQuorum));
  assert_eq!(c2.published_serviceable_cnt(), 0);
  let v_c3 = c3
    .authoritative_sync_view(shard)
    .await
    .unwrap()
    .unwrap()
    .serviceable
    .unwrap();
  assert_eq!(v_c3.owner, grant1.owner);
  assert_eq!(v_c3.epoch, grant1.epoch);
  h.set_isolated(NodeId(2), false);

  // 2. Target Node 2 online, recovery suspended -> BeginHandoff fences, 0 serviceable grants.
  obj.arm_fence_hang();
  {
    let mut fut = pin!(c2.acquire(shard));
    let _ = hio::select(fut.as_mut(), sleep(Duration::from_millis(60))).await;
  }
  obj.clear_faults();
  assert_eq!(c2.published_serviceable_cnt(), 0);
  let suspended_view = c3.authoritative_sync_view(shard).await.unwrap().unwrap();
  assert_eq!(suspended_view.fenced_epoch, Epoch(2));
  assert_eq!(suspended_view.serviceable, None);

  // 3. Target Node 2 recovery failed -> 0 serviceable grants.
  obj.arm_fence_fail_once();
  assert!(c2.acquire(shard).await.is_err());
  assert_eq!(c2.published_serviceable_cnt(), 0);
  let failed_view = c3.authoritative_sync_view(shard).await.unwrap().unwrap();
  assert_eq!(failed_view.fenced_epoch, Epoch(3));
  assert_eq!(failed_view.serviceable, None);

  // 4. Target Node 2 recovers -> published once, old data readable, majority view matches.
  let grant2 = c2.acquire(shard).await.unwrap();
  assert_eq!(grant2.owner, NodeId(2));
  assert_eq!(grant2.epoch, Epoch(4));
  assert_eq!(c2.published_serviceable_cnt(), 1);
  let eng2 = c2.shard_mgr().engine(shard, h.clock_ms.get()).unwrap();
  assert_eq!(eng2.get(b"old-k").await.unwrap(), Some(b"old-v".to_vec()));
  let v_c3_after = c3
    .authoritative_sync_view(shard)
    .await
    .unwrap()
    .unwrap()
    .serviceable
    .unwrap();
  assert_eq!(v_c3_after.owner, grant2.owner);
  assert_eq!(v_c3_after.epoch, grant2.epoch);

  h.shutdown().await;
}

#[hio::test]
async fn if08_same_node_restart_and_grant_replay_rejection() {
  let obj = FaultObjStore::new(MemObjStore::new());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1 = h
    .make_client("rst-n1", 0, obj.clone(), 1_000, Duration::from_millis(500))
    .await;
  let shard = ShardId(51);

  let g1 = c1.acquire(shard).await.unwrap();
  assert_eq!(g1.owner, NodeId(1));
  assert_eq!(g1.epoch, Epoch(1));

  // Replay of superseded grant after renew is rejected.
  let g1_r = c1.renew(g1).await.unwrap();
  assert!(matches!(
    c1.renew(g1).await,
    Err(DriverErr::InvalidInput(_))
  ));
  assert!(g1_r.expire_ms > g1.expire_ms);

  // Write durable data under epoch 1.
  let eng1 = c1.shard_mgr().engine(shard, h.clock_ms.get()).unwrap();
  eng1.put(b"persist".to_vec(), b"ok".to_vec()).await.unwrap();
  eng1.flush_wal().await.unwrap();

  // Same-node restart (Node 1 restarts its WitnessNode & ShardMgr before TTL expiry).
  drop(c1);
  h.restart_node(0).await;
  let mut c1_restarted = h
    .make_client("rst-n1-new", 0, obj, 1_000, Duration::from_millis(1_500))
    .await;
  let g1_restarted = c1_restarted.acquire(shard).await.unwrap();
  assert_eq!(g1_restarted.owner, NodeId(1));
  assert_eq!(g1_restarted.epoch, Epoch(2));
  let eng_restarted = c1_restarted
    .shard_mgr()
    .engine(shard, h.clock_ms.get())
    .unwrap();
  assert_eq!(
    eng_restarted.get(b"persist").await.unwrap(),
    Some(b"ok".to_vec())
  );

  // Old grant g1 is fenced at StaleEpoch(2, 1).
  assert_eq!(
    c1_restarted.verify(g1).await,
    Err(DriverErr::StaleEpoch {
      expected: Epoch(2),
      actual: Epoch(1),
    })
  );
  let _ = size_of::<SpiConsensusDriver<PlatDriver, CrashableMemLog>>();

  h.shutdown().await;
}

async fn start_standalone_witness(
  id: RingNodeId,
  members: &[RingNodeId],
  log: CrashableMemLog,
  is_learner: bool,
) -> WitnessNode<PlatDriver, CrashableMemLog> {
  let cfg_net = net_cfg();
  let c_cfg = ConsensusCfg {
    self_id: id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  };
  let driver = if is_learner {
    WitnessDriver::open_learner(c_cfg, log, 0).await.unwrap()
  } else {
    WitnessDriver::open(c_cfg, log, 0).await.unwrap()
  };
  let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(route)
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(cfg_net.connect_timeout),
  )
  .unwrap();
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(route)
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(cfg_net.connect_timeout),
  )
  .unwrap();
  WitnessNode::start(driver, srv_ep, cli_ep, cfg_net).unwrap()
}

async fn make_mgr_only(
  tag: &str,
  node: NodeId,
  obj: FaultObjStore,
  clock_ms: Rc<Cell<u64>>,
  dirs: &mut Vec<PathBuf>,
) -> Rc<ShardMgr<FaultObjStore, PlatDriver>> {
  let dir = next_dir(tag);
  dirs.push(dir.clone());
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 16 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  Rc::new(
    ShardMgr::new(node, 1_000, obj, cache, HotCfg::default())
      .unwrap()
      .with_clock_ms(clock_ms),
  )
}

#[hio::test]
async fn if91_online_reconfig_corrupt_payload_and_corrupt_business_snapshot() {
  // 1. Online path: valid lease + valid reconfig -> lease state stays consistent;
  //    then inject corrupt lease payload -> subsequent Barrier & compact_log fail (0 successes).
  let obj = FaultObjStore::new(MemObjStore::new());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1 = h
    .make_client(
      "if91-on-n1",
      0,
      obj.clone(),
      1_000,
      Duration::from_millis(500),
    )
    .await;
  let shard = ShardId(81);
  let grant1 = c1.acquire(shard).await.unwrap();

  let n4 =
    start_standalone_witness(RingNodeId(4), &h.ring_members, CrashableMemLog::new(), true).await;
  n4.try_set_peer_addr(RingNodeId(1), h.nodes[0].local_addr())
    .unwrap();
  n4.try_set_peer_addr(RingNodeId(2), h.nodes[1].local_addr())
    .unwrap();
  n4.try_set_peer_addr(RingNodeId(3), h.nodes[2].local_addr())
    .unwrap();
  for n in &h.nodes {
    n.add_candidate(RingNodeId(4), n4.local_addr()).unwrap();
  }
  let target_slot = h.nodes[0].committed_slot().unwrap();
  let dl = Instant::now() + Duration::from_secs(5);
  while n4.committed_slot() < Some(target_slot) {
    assert!(Instant::now() < dl);
    sleep(Duration::from_millis(15)).await;
  }

  h.nodes[0]
    .begin_reconfig(
      vec![RingNodeId(1), RingNodeId(2), RingNodeId(4)],
      vec![(RingNodeId(4), n4.local_addr())],
    )
    .await
    .unwrap();
  let dl = Instant::now() + Duration::from_secs(5);
  while h.nodes[0].member_li() != [RingNodeId(1), RingNodeId(2), RingNodeId(4)]
    || n4.member_li() != [RingNodeId(1), RingNodeId(2), RingNodeId(4)]
  {
    assert!(Instant::now() < dl);
    sleep(Duration::from_millis(15)).await;
  }

  // Lease state remains consistent across valid ConfigCmd slots, and compaction advances past them.
  let view_after_reconf = c1.authoritative_sync_view(shard).await.unwrap().unwrap();
  assert_eq!(view_after_reconf.serviceable, Some(grant1));
  assert_eq!(c1.verify(grant1).await.unwrap(), grant1);
  c1.compact_log().await.unwrap();
  let valid_snap = h.nodes[0].last_snapshot().unwrap();

  // Inject corrupt lease payload online; subsequent barriers & snapshot publish must all fail.
  let (_, bad_slot) = h.nodes[0]
    .propose(b"BAD_LEASE_PAYLOAD".to_vec())
    .await
    .unwrap();
  let dl = Instant::now() + Duration::from_secs(5);
  while h.nodes[0].committed_slot() < Some(bad_slot) {
    assert!(Instant::now() < dl);
    sleep(Duration::from_millis(10)).await;
  }

  let mut barrier_ok_cnt = 0_u64;
  for _ in 0..2 {
    if c1.authoritative_sync_view(shard).await.is_ok() {
      barrier_ok_cnt += 1;
    }
  }
  assert_eq!(barrier_ok_cnt, 0);
  assert!(c1.compact_log().await.is_err());
  assert_eq!(h.nodes[0].last_snapshot(), Some(valid_snap));

  n4.shutdown().await;
  h.shutdown().await;

  // 2. Online path: CRC-valid snapshot with corrupt business payload must stop & reject.
  let mut h2 = ClusterLeaseHarness::start(3).await;
  let mut c1_b = h2
    .make_client(
      "if91-snap-n1",
      0,
      obj.clone(),
      1_000,
      Duration::from_millis(500),
    )
    .await;
  let c3_b = h2
    .make_client("if91-snap-n3", 2, obj, 1_000, Duration::from_millis(500))
    .await;
  h2.set_isolated(NodeId(3), true);
  let _ = c1_b.acquire(ShardId(82)).await.unwrap();
  let snap_slot = h2.nodes[0].committed_slot().unwrap();
  let dl_commit = Instant::now() + Duration::from_secs(2);
  while h2.nodes[1].committed_slot() < Some(snap_slot) {
    assert!(Instant::now() < dl_commit);
    sleep(Duration::from_millis(5)).await;
  }
  let bad_biz_snap = b"CRC_VALID_BAD_LEASE_SNAP".to_vec();
  h2.nodes[0]
    .compact_through(snap_slot, bad_biz_snap.clone())
    .await
    .unwrap();
  h2.nodes[1]
    .compact_through(snap_slot, bad_biz_snap)
    .await
    .unwrap();
  h2.set_isolated(NodeId(3), false);

  let dl = Instant::now() + Duration::from_secs(5);
  while h2.nodes[2].last_snapshot().is_none() {
    assert!(Instant::now() < dl);
    sleep(Duration::from_millis(15)).await;
  }
  let mut snap_barrier_ok = 0_u64;
  if c3_b.authoritative_sync_view(ShardId(82)).await.is_ok() {
    snap_barrier_ok += 1;
  }
  assert_eq!(snap_barrier_ok, 0);
  assert!(c3_b.authoritative_view(ShardId(82)).is_err());
  assert!(c3_b.compact_log().await.is_err());

  drop(c1_b);
  drop(c3_b);
  h2.shutdown().await;
}

#[hio::test]
async fn if91_restart_reconfig_corrupt_payload_and_corrupt_business_snapshot() {
  let obj = FaultObjStore::new(MemObjStore::new());
  let clock_ms = Rc::new(Cell::new(1_000));
  let mut dirs = Vec::new();
  let members = [RingNodeId(1), RingNodeId(2), RingNodeId(3)];
  let logs = [
    CrashableMemLog::new(),
    CrashableMemLog::new(),
    CrashableMemLog::new(),
  ];

  // 1. Acquire lease, run valid reconfig [1,2,3] -> [1,2,4], then restart node 1 via from_witness.
  let n1 = start_standalone_witness(RingNodeId(1), &members, logs[0].clone(), false).await;
  let n2 = start_standalone_witness(RingNodeId(2), &members, logs[1].clone(), false).await;
  let n3 = start_standalone_witness(RingNodeId(3), &members, logs[2].clone(), false).await;
  let log4 = CrashableMemLog::new();
  let n4 = start_standalone_witness(RingNodeId(4), &members, log4.clone(), true).await;

  let addrs = [n1.local_addr(), n2.local_addr(), n3.local_addr()];
  n1.try_set_peer_addr(RingNodeId(2), addrs[1]).unwrap();
  n1.try_set_peer_addr(RingNodeId(3), addrs[2]).unwrap();
  n2.try_set_peer_addr(RingNodeId(1), addrs[0]).unwrap();
  n2.try_set_peer_addr(RingNodeId(3), addrs[2]).unwrap();
  n3.try_set_peer_addr(RingNodeId(1), addrs[0]).unwrap();
  n3.try_set_peer_addr(RingNodeId(2), addrs[1]).unwrap();
  n4.try_set_peer_addr(RingNodeId(1), addrs[0]).unwrap();
  n4.try_set_peer_addr(RingNodeId(2), addrs[1]).unwrap();
  n4.try_set_peer_addr(RingNodeId(3), addrs[2]).unwrap();

  let mgr1 = make_mgr_only(
    "if91-rst-1",
    NodeId(1),
    obj.clone(),
    Rc::clone(&clock_ms),
    &mut dirs,
  )
  .await;
  let mut c1 =
    ShardLeaseClient::from_witness(mgr1, n1).with_quorum_timeout(Duration::from_millis(500));
  let shard = ShardId(91);
  let grant1 = c1.acquire(shard).await.unwrap();

  // Retrieve n1 address from n2/n4 and trigger reconfig on n2.
  n2.add_candidate(RingNodeId(4), n4.local_addr()).unwrap();
  n3.add_candidate(RingNodeId(4), n4.local_addr()).unwrap();
  let dl = Instant::now() + Duration::from_secs(5);
  while n4.committed_slot() < Some(Slot(1)) {
    assert!(Instant::now() < dl);
    sleep(Duration::from_millis(15)).await;
  }
  n2.begin_reconfig(
    vec![RingNodeId(1), RingNodeId(2), RingNodeId(4)],
    vec![(RingNodeId(4), n4.local_addr())],
  )
  .await
  .unwrap();
  let dl = Instant::now() + Duration::from_secs(5);
  while n2.member_li() != [RingNodeId(1), RingNodeId(2), RingNodeId(4)]
    || n4.member_li() != [RingNodeId(1), RingNodeId(2), RingNodeId(4)]
  {
    assert!(Instant::now() < dl);
    sleep(Duration::from_millis(15)).await;
  }
  // Wait for node 1 (inside c1) to also sync config slots before restarting node 1.
  let view_before_rst = c1.authoritative_sync_view(shard).await.unwrap().unwrap();
  assert_eq!(view_before_rst.serviceable, Some(grant1));
  drop(c1);

  // Restart node 1 from its durable log and wrap with ShardLeaseClient::from_witness.
  let n1_rst = start_standalone_witness(RingNodeId(1), &members, logs[0].reboot(), false).await;
  n1_rst
    .try_set_peer_addr(RingNodeId(2), n2.local_addr())
    .unwrap();
  n1_rst
    .try_set_peer_addr(RingNodeId(4), n4.local_addr())
    .unwrap();
  n2.try_set_peer_addr(RingNodeId(1), n1_rst.local_addr())
    .unwrap();
  n4.try_set_peer_addr(RingNodeId(1), n1_rst.local_addr())
    .unwrap();
  let mgr1_rst = make_mgr_only(
    "if91-rst-1b",
    NodeId(1),
    obj.clone(),
    Rc::clone(&clock_ms),
    &mut dirs,
  )
  .await;
  let c1_rst = ShardLeaseClient::from_witness(mgr1_rst, n1_rst)
    .with_quorum_timeout(Duration::from_millis(1_500));
  let rst_svc = c1_rst
    .authoritative_view(shard)
    .unwrap()
    .unwrap()
    .serviceable
    .unwrap();
  assert_eq!(rst_svc.owner, grant1.owner);
  assert_eq!(rst_svc.epoch, grant1.epoch);
  let rst_sync = c1_rst
    .authoritative_sync_view(shard)
    .await
    .unwrap()
    .unwrap()
    .serviceable
    .unwrap();
  assert_eq!(rst_sync.owner, grant1.owner);
  assert_eq!(rst_sync.epoch, grant1.epoch);
  drop(c1_rst);

  // 2. Restart path with corrupt lease payload followed by a valid Barrier in the log.
  let mut bad_log = logs[0].reboot();
  let mut recs = bad_log.load().await.unwrap();
  let next_s = recs
    .iter()
    .filter_map(|r| match r {
      PersistRecord::CommitFrontier { next_commit_slot } => Some(*next_commit_slot),
      _ => None,
    })
    .max()
    .unwrap_or(0);
  bad_log
    .append_batch(&[
      PersistRecord::Decided {
        slot: Slot(next_s),
        proposal: Proposal {
          priority: 1,
          key: ValueKey {
            origin: RingNodeId(1),
            seq: 901,
          },
          payload: b"CORRUPT_RESTART_PAYLOAD".to_vec(),
        },
      },
      PersistRecord::Decided {
        slot: Slot(next_s + 1),
        proposal: Proposal {
          priority: 1,
          key: ValueKey {
            origin: RingNodeId(1),
            seq: 902,
          },
          payload: vec![b'L', b'C', 5],
        },
      },
      PersistRecord::CommitFrontier {
        next_commit_slot: next_s + 2,
      },
    ])
    .await
    .unwrap();
  let n1_bad = start_standalone_witness(RingNodeId(1), &members, bad_log.reboot(), false).await;
  n1_bad
    .try_set_peer_addr(RingNodeId(2), n2.local_addr())
    .unwrap();
  n1_bad
    .try_set_peer_addr(RingNodeId(4), n4.local_addr())
    .unwrap();
  n2.try_set_peer_addr(RingNodeId(1), n1_bad.local_addr())
    .unwrap();
  n4.try_set_peer_addr(RingNodeId(1), n1_bad.local_addr())
    .unwrap();
  let mgr1_bad = make_mgr_only(
    "if91-rst-bad",
    NodeId(1),
    obj.clone(),
    Rc::clone(&clock_ms),
    &mut dirs,
  )
  .await;
  let c1_bad = ShardLeaseClient::from_witness(mgr1_bad, n1_bad)
    .with_quorum_timeout(Duration::from_millis(500));
  assert!(c1_bad.authoritative_view(shard).is_err());
  assert!(c1_bad.authoritative_sync_view(shard).await.is_err());
  assert!(c1_bad.compact_log().await.is_err());
  drop(c1_bad);

  // 3. Restart path with CRC-valid snapshot that fails business decode_snapshot.
  let mut snap_log = CrashableMemLog::new();
  let bad_snap = Snapshot::new(Slot(2), b"CRC_VALID_BAD_RESTART_SNAP".to_vec());
  let meta_recs = WitnessDriver::open(
    ConsensusCfg {
      self_id: RingNodeId(1),
      member_li: members.to_vec(),
      retransmit_tick: 2,
      heartbeat_tick: 2,
      max_payload_byte: 4096,
    },
    CrashableMemLog::new(),
    0,
  )
  .await
  .unwrap()
  .replica()
  .export_checkpoint(Some(bad_snap));
  let mut ckpt_recs = meta_recs;
  for rec in &mut ckpt_recs {
    if let PersistRecord::Meta {
      next_commit_slot,
      snap_through,
      ..
    } = rec
    {
      *next_commit_slot = 3;
      *snap_through = Some(Slot(2));
    }
  }
  snap_log.replace_checkpoint(&ckpt_recs).await.unwrap();
  snap_log
    .append_batch(&[
      PersistRecord::Decided {
        slot: Slot(3),
        proposal: Proposal {
          priority: 1,
          key: ValueKey {
            origin: RingNodeId(1),
            seq: 903,
          },
          payload: vec![b'L', b'C', 5],
        },
      },
      PersistRecord::CommitFrontier {
        next_commit_slot: 4,
      },
    ])
    .await
    .unwrap();
  let n1_bad_snap =
    start_standalone_witness(RingNodeId(1), &members, snap_log.reboot(), false).await;
  let mgr1_snap = make_mgr_only(
    "if91-rst-snap",
    NodeId(1),
    obj,
    Rc::clone(&clock_ms),
    &mut dirs,
  )
  .await;
  let c1_bad_snap = ShardLeaseClient::from_witness(mgr1_snap, n1_bad_snap)
    .with_quorum_timeout(Duration::from_millis(500));
  assert!(c1_bad_snap.authoritative_view(shard).is_err());
  assert!(c1_bad_snap.authoritative_sync_view(shard).await.is_err());
  assert!(c1_bad_snap.compact_log().await.is_err());
  drop(c1_bad_snap);
  let _ = &mut recs;

  n2.shutdown().await;
  n3.shutdown().await;
  n4.shutdown().await;
  for d in dirs {
    let _ = fs::remove_dir_all(&d);
  }
}

#[hio::test]
async fn if90_concurrent_sync_reads_view_compact_and_cancel_zero_false_timeouts() {
  let obj = FaultObjStore::new(MemObjStore::new());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1_mut = h
    .make_client("if90-conc-n1", 0, obj, 2_000, Duration::from_millis(800))
    .await;
  let shard = ShardId(190);
  let grant1 = c1_mut.acquire(shard).await.unwrap();
  let c1 = Rc::new(c1_mut);

  for round in 0..3_usize {
    let a = Rc::clone(&c1);
    let b = Rc::clone(&c1);
    let k = Rc::clone(&c1);
    let comp = Rc::clone(&c1);

    let f_a = spawn_local(async move { a.authoritative_sync_view(shard).await });
    let f_b = spawn_local(async move { b.authoritative_sync_view(shard).await });
    let f_cancel = spawn_local(async move { k.authoritative_sync_view(shard).await });
    let f_comp = spawn_local(async move { comp.compact_log().await });

    if round % 2 == 1 {
      sleep(Duration::from_millis(1)).await;
    }
    f_cancel.cancel();

    let v_mid = c1.authoritative_view(shard).unwrap().unwrap();
    assert_eq!(v_mid.serviceable, Some(grant1));

    let res_a = f_a.await.unwrap().unwrap().unwrap();
    let res_b = f_b.await.unwrap().unwrap().unwrap();
    f_comp.await.unwrap().unwrap();
    let _ = f_cancel.await;

    assert_eq!(res_a.serviceable, Some(grant1));
    assert_eq!(res_b.serviceable, Some(grant1));
    let v_after = c1.authoritative_view(shard).unwrap().unwrap();
    assert_eq!(v_after.serviceable, Some(grant1));
  }

  drop(c1);
  h.shutdown().await;
}

#[hio::test]
async fn if90_isolated_renew_timeout_reconnect_converges_late_commit_evicted_and_failover() {
  let obj = FaultObjStore::new(MemObjStore::new());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1 = h
    .make_client(
      "if90-rec-n1",
      0,
      obj.clone(),
      1_000,
      Duration::from_millis(200),
    )
    .await;
  let mut c2 = h
    .make_client("if90-rec-n2", 1, obj, 1_000, Duration::from_millis(500))
    .await;

  // 1. Late-commit scenario (no takeover):
  //    a) Reconnect + retry renew(old_grant) reconciles and converges both client and quorum.
  let shard_a = ShardId(191);
  let grant_a1 = c1.acquire(shard_a).await.unwrap();
  h.set_isolated(NodeId(1), true);
  h.clock_ms.set(1_100);
  assert_eq!(c1.renew(grant_a1).await, Err(DriverErr::NoQuorum));

  h.set_isolated(NodeId(1), false);
  let grant_a2 = c1.renew(grant_a1).await.unwrap();
  assert!(grant_a2.expire_ms > grant_a1.expire_ms);
  assert_eq!(
    c1.shard_mgr().lease(shard_a).unwrap().expire_ms,
    grant_a2.expire_ms.0
  );
  let obs_a2 = c2
    .authoritative_sync_view(shard_a)
    .await
    .unwrap()
    .unwrap()
    .serviceable
    .unwrap();
  assert_eq!(obs_a2.owner, grant_a2.owner);
  assert_eq!(obs_a2.epoch, grant_a2.epoch);

  //    b) Reconnect + authoritative_sync_view (before renew retry) already syncs ShardMgr to late commit.
  let shard_a_sync = ShardId(192);
  let grant_s1 = c1.acquire(shard_a_sync).await.unwrap();
  let slot_before_iso = h.nodes[0].committed_slot().unwrap();
  h.set_isolated(NodeId(1), true);
  h.clock_ms.set(1_250);
  assert_eq!(c1.renew(grant_s1).await, Err(DriverErr::NoQuorum));

  h.set_isolated(NodeId(1), false);
  // Allow Node 1's late commit to settle without being preempted by c2 barriers.
  let dl = Instant::now() + Duration::from_secs(2);
  while h.nodes[0].committed_slot() <= Some(slot_before_iso) {
    assert!(Instant::now() < dl, "late commit did not replicate");
    sleep(Duration::from_millis(15)).await;
  }
  let late_view = c2
    .authoritative_sync_view(shard_a_sync)
    .await
    .unwrap()
    .unwrap();
  assert!(late_view.serviceable.unwrap().expire_ms > grant_s1.expire_ms);
  let c1_view = c1
    .authoritative_sync_view(shard_a_sync)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(
    c1_view.serviceable.unwrap().owner,
    late_view.serviceable.unwrap().owner
  );
  assert_eq!(
    c1_view.serviceable.unwrap().epoch,
    late_view.serviceable.unwrap().epoch
  );
  assert!(c1_view.serviceable.unwrap().expire_ms > grant_s1.expire_ms);
  assert_eq!(
    c1.shard_mgr().lease(shard_a_sync).unwrap().expire_ms,
    c1_view.serviceable.unwrap().expire_ms.0
  );

  // 2. Evicted / preempted scenario (no takeover):
  let shard_b = ShardId(193);
  let grant_b1 = c1.acquire(shard_b).await.unwrap();
  h.set_isolated(NodeId(1), true);
  h.clock_ms.set(1_300);
  assert_eq!(c1.renew(grant_b1).await, Err(DriverErr::NoQuorum));

  // Majority commits barriers on the contended slots so Node 1's isolated Renew is preempted.
  for _ in 0..3 {
    let v = c2.authoritative_sync_view(shard_b).await.unwrap().unwrap();
    assert_eq!(v.serviceable.unwrap().owner, grant_b1.owner);
    assert_eq!(v.serviceable.unwrap().epoch, grant_b1.epoch);
  }
  h.set_isolated(NodeId(1), false);
  let synced_b = c1.authoritative_sync_view(shard_b).await.unwrap().unwrap();
  assert_eq!(synced_b.serviceable, Some(grant_b1));
  assert_eq!(
    c1.shard_mgr().lease(shard_b).unwrap().expire_ms,
    grant_b1.expire_ms.0
  );

  h.clock_ms.set(1_350);
  let grant_b2 = c1.renew(grant_b1).await.unwrap();
  assert!(grant_b2.expire_ms > grant_b1.expire_ms);
  assert_eq!(
    c1.shard_mgr().lease(shard_b).unwrap().expire_ms,
    grant_b2.expire_ms.0
  );
  let c2_b2 = c2
    .authoritative_sync_view(shard_b)
    .await
    .unwrap()
    .unwrap()
    .serviceable
    .unwrap();
  assert_eq!(c2_b2.owner, grant_b2.owner);
  assert_eq!(c2_b2.epoch, grant_b2.epoch);

  // 3. Failover scenario: old owner renew after leader/owner switch = 0 successes.
  h.set_isolated(NodeId(1), true);
  h.clock_ms.set(1_400);
  assert_eq!(c1.renew(grant_b2).await, Err(DriverErr::NoQuorum));

  h.clock_ms.set(grant_b2.expire_ms.0 + 50);
  let grant_b_n2 = c2.acquire(shard_b).await.unwrap();
  assert_eq!(grant_b_n2.owner, NodeId(2));
  assert!(grant_b_n2.epoch > grant_b2.epoch);

  h.set_isolated(NodeId(1), false);
  let mut old_renew_ok = 0_u64;
  for g in [grant_b2, grant_b1] {
    if c1.renew(g).await.is_ok() {
      old_renew_ok += 1;
    }
  }
  assert_eq!(old_renew_ok, 0);
  assert!(c1.shard_mgr().lease(shard_b).is_none());

  drop(c1);
  drop(c2);
  h.shutdown().await;
}
