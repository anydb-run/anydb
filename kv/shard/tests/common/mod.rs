use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_cluster_consensus::{CrashableMemLog, WitnessDriver, WitnessNetCfg, WitnessNode};
use anydb_kv_shard::{HotCfg, ShardLeaseClient, ShardMgr};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverErr, DriverResult, ProposalTicket, Slot, ValueKey,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::{Epoch, NodeId};
use hio::{
  PlatDriver, current_net_core,
  time::{Deadline, sleep, timeout_at, try_now_ns},
};
use hio_cache::RegionCfg;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use memento_hash::NodeId as RingNodeId;
use quepaxa_io::ConsensusCfg;

thread_local! {
  static TMP_SEQ: Cell<u64> = const { Cell::new(0) };
}

pub fn next_dir(tag: &str) -> PathBuf {
  let seq = TMP_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-shard-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

pub fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

pub struct PendingForever;

impl Future for PendingForever {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    Poll::Pending
  }
}

#[derive(Clone, Copy)]
enum FaultAction {
  FailOnce,
  HangForever,
}

#[derive(Clone)]
pub struct FaultObjStore {
  inner: MemObjStore,
  fence_fault: Rc<RefCell<Option<FaultAction>>>,
  put_fault: Rc<RefCell<Option<FaultAction>>>,
}

impl FaultObjStore {
  pub fn new(inner: MemObjStore) -> Self {
    Self {
      inner,
      fence_fault: Rc::new(RefCell::new(None)),
      put_fault: Rc::new(RefCell::new(None)),
    }
  }

  pub fn arm_fence_fail_once(&self) {
    *self.fence_fault.borrow_mut() = Some(FaultAction::FailOnce);
  }

  pub fn arm_fence_hang(&self) {
    *self.fence_fault.borrow_mut() = Some(FaultAction::HangForever);
  }

  pub fn arm_put_fail_once(&self) {
    *self.put_fault.borrow_mut() = Some(FaultAction::FailOnce);
  }

  pub fn arm_put_hang(&self) {
    *self.put_fault.borrow_mut() = Some(FaultAction::HangForever);
  }

  pub fn clear_faults(&self) {
    *self.fence_fault.borrow_mut() = None;
    *self.put_fault.borrow_mut() = None;
  }
}

impl ObjStreamStore for FaultObjStore {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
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
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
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

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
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

pub fn net_cfg() -> WitnessNetCfg {
  WitnessNetCfg {
    tick_interval: Duration::from_millis(25),
    rpc_timeout: Duration::from_millis(200),
    connect_timeout: Duration::from_millis(200),
    reconnect_backoff: Duration::from_millis(25),
    ..WitnessNetCfg::default()
  }
}

pub struct SharedWitnessDriver(pub Rc<WitnessNode<PlatDriver, CrashableMemLog>>);

impl ConsensusDriver for SharedWitnessDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    let (key, slot) = self
      .0
      .propose(payload.to_vec())
      .await
      .map_err(DriverErr::from)?;
    Ok(ProposalTicket {
      key: ValueKey {
        origin: NodeId(key.origin.0),
        incarnation: key.incarnation,
        seq: key.seq,
      },
      slot: Slot(slot.0),
    })
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    self.0.drain_events()
  }

  fn committed_slot(&self) -> Option<Slot> {
    self.0.committed_slot().map(|s| Slot(s.0))
  }

  async fn compact_through(&mut self, through: Slot, state_byte: &[u8]) -> DriverResult<()> {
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

pub async fn start_standalone_witness(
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

pub async fn start_witness(
  id: RingNodeId,
  members: &[RingNodeId],
  log: CrashableMemLog,
) -> WitnessNode<PlatDriver, CrashableMemLog> {
  start_standalone_witness(id, members, log, false).await
}

pub fn wire_witnesses(
  nodes: &[Rc<WitnessNode<PlatDriver, CrashableMemLog>>],
  members: &[RingNodeId],
) {
  let addrs: Vec<SocketAddr> = nodes.iter().map(|n| n.local_addr()).collect();
  for (i, n) in nodes.iter().enumerate() {
    for (j, &id) in members.iter().enumerate() {
      if i != j {
        n.try_set_peer_addr(id, addrs[j]).unwrap();
      }
    }
  }
}

pub fn set_isolated(
  nodes: &[Rc<WitnessNode<PlatDriver, CrashableMemLog>>],
  members: &[RingNodeId],
  target: RingNodeId,
  isolated: bool,
) {
  for n in nodes {
    if n.self_id() == target {
      for &p in members {
        if p != target {
          n.set_peer_blocked(p, isolated);
        }
      }
    } else {
      n.set_peer_blocked(target, isolated);
    }
  }
}

pub async fn make_mgr_with_driver<O: ObjStore + Clone + 'static>(
  tag: &str,
  driver: Rc<PlatDriver>,
  node: NodeId,
  ttl_ms: u64,
  obj: O,
  clock_ms: Rc<Cell<u64>>,
) -> (PathBuf, Rc<ShardMgr<O, PlatDriver>>) {
  let dir = next_dir(tag);
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 16 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  let mgr = Rc::new(
    ShardMgr::new(node, ttl_ms, obj, cache, HotCfg::default())
      .unwrap()
      .with_clock_ms(clock_ms),
  );
  (dir, mgr)
}

pub async fn make_mgr<O: ObjStore + Clone + 'static>(
  tag: &str,
  node: NodeId,
  ttl_ms: u64,
  obj: O,
  clock_ms: Rc<Cell<u64>>,
) -> (PathBuf, Rc<ShardMgr<O, PlatDriver>>) {
  let driver = hio::try_current_driver().expect("active hio driver");
  make_mgr_with_driver(tag, driver, node, ttl_ms, obj, clock_ms).await
}

pub async fn wait_until<F>(timeout: Duration, poll: Duration, mut pred: F, msg: &str)
where
  F: FnMut() -> bool,
{
  let now_ns = try_now_ns().expect("active hio executor clock");
  let dl_ns = now_ns.saturating_add(u64::try_from(timeout.as_nanos()).unwrap_or(u64::MAX));
  let Err(_) = timeout_at(Deadline::Ns(dl_ns), async {
    while !pred() {
      sleep(poll).await;
    }
  })
  .await
  else {
    return;
  };
  panic!("{msg}");
}

pub struct ClusterLeaseHarness {
  pub members: Vec<NodeId>,
  pub ring_members: Vec<RingNodeId>,
  logs: Vec<CrashableMemLog>,
  pub nodes: Vec<Rc<WitnessNode<PlatDriver, CrashableMemLog>>>,
  pub clock_ms: Rc<Cell<u64>>,
  dirs: Vec<PathBuf>,
}

impl ClusterLeaseHarness {
  pub async fn start(node_cnt: u64) -> Self {
    let members: Vec<NodeId> = (1..=node_cnt).map(NodeId).collect();
    let ring_members: Vec<RingNodeId> = (1..=node_cnt).map(RingNodeId).collect();
    let mut logs = Vec::with_capacity(members.len());
    let mut nodes = Vec::with_capacity(members.len());
    for &id in &ring_members {
      let log = CrashableMemLog::new();
      logs.push(log.clone());
      nodes.push(Rc::new(start_witness(id, &ring_members, log).await));
    }
    wire_witnesses(&nodes, &ring_members);
    Self {
      members,
      ring_members,
      logs,
      nodes,
      clock_ms: Rc::new(Cell::new(1_000)),
      dirs: Vec::new(),
    }
  }

  pub async fn restart_node(&mut self, node_idx: usize) {
    let old = self.nodes[node_idx].clone();
    old.shutdown().await;
    drop(old);
    let restarted = Rc::new(
      start_witness(
        self.ring_members[node_idx],
        &self.ring_members,
        self.logs[node_idx].clone(),
      )
      .await,
    );
    self.nodes[node_idx] = restarted;
    wire_witnesses(&self.nodes, &self.ring_members);
  }

  pub async fn make_client<O: ObjStore + Clone + 'static>(
    &mut self,
    tag: &str,
    node_idx: usize,
    obj: O,
    ttl_ms: u64,
    quorum_timeout: Duration,
  ) -> ShardLeaseClient<O, PlatDriver, HybridCache<O, PlatDriver>, SharedWitnessDriver> {
    let (dir, mgr) = make_mgr(
      tag,
      self.members[node_idx],
      ttl_ms,
      obj,
      Rc::clone(&self.clock_ms),
    )
    .await;
    self.dirs.push(dir);
    ShardLeaseClient::new(mgr, SharedWitnessDriver(Rc::clone(&self.nodes[node_idx])))
      .with_event_notify(self.nodes[node_idx].event_notify())
      .with_quorum_timeout(quorum_timeout)
  }

  pub fn set_isolated(&self, node: NodeId, isolated: bool) {
    set_isolated(
      &self.nodes,
      &self.ring_members,
      RingNodeId(node.0),
      isolated,
    );
  }

  pub async fn shutdown(self) {
    for n in self.nodes {
      n.shutdown().await;
    }
    for d in self.dirs {
      let _ = fs::remove_dir_all(&d);
    }
  }
}
