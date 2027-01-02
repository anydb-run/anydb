//! Integration tests for C06 multi-endpoint failover, member/endpoint orthogonality,
//! duplicate packet suppression, all-unreachable fail-closed behavior, and cancel recovery.

#[path = "support/mem_node.rs"]
pub mod mem_node;

use std::{
  cell::{Cell, RefCell},
  error::Error,
  net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket},
  pin::pin,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverErr, EnvelopeAck, M_ENVELOPE, SVC_WITNESS, WitnessDriver, WitnessNetCfg, WitnessNode,
};
use anydb_mock_cluster::{CrashableMemLog, envelope_to_wire};
use anydb_spi_type::{NetClass, NodeEndpoint, NodeEndpointSet, PlaneMask};
use hio::{
  Either, PlatDriver, current_net_core, select, spawn_local,
  time::{sleep, timeout},
};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainConn, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, CallOpts, RpcClient, RpcConn, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcServer,
  read_frame, write_frame,
};
use hio_sync::Notify;
use mem_node::{cluster_cfg, loopback, start_mem_node_with_driver};
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, Envelope, FIRST_STEP, Msg, Proposal, Slot, Summary};

const PROXY_MODE_ACTIVE: u8 = 0;
const PROXY_MODE_DROP_ERR: u8 = 1;
const PROXY_MODE_SILENT_TIMEOUT: u8 = 2;

type TestRes = Result<(), Box<dyn Error>>;

fn fast_net_cfg() -> WitnessNetCfg {
  WitnessNetCfg {
    tick_interval: Duration::from_millis(20),
    rpc_timeout: Duration::from_millis(90),
    connect_timeout: Duration::from_millis(90),
    reconnect_backoff: Duration::from_millis(15),
    ..WitnessNetCfg::default()
  }
}

fn dead_loopback_addr() -> Result<SocketAddr, Box<dyn Error>> {
  let sock = UdpSocket::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))?;
  Ok(sock.local_addr()?)
}

fn dead_loopback_pair() -> Result<(SocketAddr, SocketAddr), Box<dyn Error>> {
  let s1 = UdpSocket::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))?;
  let s2 = UdpSocket::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))?;
  Ok((s1.local_addr()?, s2.local_addr()?))
}

fn weighted_control_set(addrs: &[(SocketAddr, u16)]) -> Result<NodeEndpointSet, Box<dyn Error>> {
  let mut ep_li = Vec::with_capacity(addrs.len());
  for (idx, &(addr, weight)) in addrs.iter().enumerate() {
    ep_li.push(NodeEndpoint::new(
      addr,
      NetClass::Private,
      PlaneMask::CONTROL,
      idx as u8,
      weight,
    )?);
  }
  Ok(NodeEndpointSet::new(ep_li)?)
}

fn bind_plain_ep(
  route_id: u8,
  timeout_dur: Duration,
) -> Result<PlainEndpoint<PlatDriver>, Box<dyn Error>> {
  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, route_id))
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(timeout_dur),
  )?;
  Ok(ep)
}

async fn start_mem_learner(
  id: NodeId,
  members: &[NodeId],
  log: CrashableMemLog,
  cfg: WitnessNetCfg,
) -> Result<WitnessNode<PlatDriver, CrashableMemLog>, Box<dyn Error>> {
  let net_core = current_net_core();
  let driver = WitnessDriver::open_learner(cluster_cfg(id, members), log, 0).await?;
  let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
  let server_ep = PlainEndpoint::bind(
    net_core.clone(),
    loopback(),
    PlainCfg::new(route)
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(cfg.connect_timeout),
  )?;
  let client_ep = PlainEndpoint::bind(
    net_core,
    loopback(),
    PlainCfg::new(route)
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(cfg.connect_timeout),
  )?;
  Ok(WitnessNode::start(driver, server_ep, client_ep, cfg)?)
}

#[derive(Clone)]
struct WitnessProxyHandler {
  upstream_addr: SocketAddr,
  upstream_ep: Rc<PlainEndpoint<PlatDriver>>,
  upstream_conn: Rc<RefCell<Option<PlainConn<PlatDriver>>>>,
  mode: Rc<Cell<u8>>,
  hits: Rc<Cell<usize>>,
}

impl WitnessProxyHandler {
  async fn ensure_upstream(&self) -> RpcResult<PlainConn<PlatDriver>> {
    if let Some(conn) = self.upstream_conn.borrow().clone()
      && !conn.is_closed()
    {
      return Ok(conn);
    }
    let conn = timeout(
      Duration::from_millis(200),
      self.upstream_ep.connect(self.upstream_addr),
    )
    .await
    .map_err(|_| RpcErr::Timeout)?
    .map_err(|err| RpcErr::Transport(err.to_string().into()))?;
    *self.upstream_conn.borrow_mut() = Some(conn.clone());
    Ok(conn)
  }
}

impl RpcHandler<PlatDriver> for WitnessProxyHandler {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    match self.mode.get() {
      PROXY_MODE_DROP_ERR => {
        *self.upstream_conn.borrow_mut() = None;
        return Err(RpcErr::Transport("proxy channel paused".into()));
      }
      PROXY_MODE_SILENT_TIMEOUT => {
        let _ = select(ctx.cancelled(), sleep(Duration::from_millis(300))).await;
        return Err(RpcErr::Timeout);
      }
      _ => {}
    }
    self.hits.set(self.hits.get().saturating_add(1));
    let conn = self.ensure_upstream().await?;
    let mut up = RpcConn::open_bidi(&conn)?;
    write_frame(&mut up, &first, true).await?;
    let resp = match select(ctx.cancelled(), read_frame(&mut up)).await {
      Either::Left(()) => return Err(RpcErr::Canceled),
      Either::Right(Ok(Some(resp))) => resp,
      Either::Right(Ok(None)) => return Err(RpcErr::Closed),
      Either::Right(Err(err)) => return Err(err),
    };
    write_frame(&mut stream, &resp, true).await
  }
}

struct ProxyServer {
  addr: SocketAddr,
  mode: Rc<Cell<u8>>,
  hits: Rc<Cell<usize>>,
  stop: Rc<Notify>,
  task: hio::JoinHandle<()>,
}

impl ProxyServer {
  fn spawn(upstream_addr: SocketAddr, route_base: u8) -> Result<Self, Box<dyn Error>> {
    let ep = bind_plain_ep(route_base, Duration::from_millis(120))?;
    let addr = ep.local_addr()?;
    let mode = Rc::new(Cell::new(PROXY_MODE_ACTIVE));
    let hits = Rc::new(Cell::new(0));
    let stop = Rc::new(Notify::new());
    let handler = WitnessProxyHandler {
      upstream_addr,
      upstream_ep: Rc::new(bind_plain_ep(route_base + 1, Duration::from_millis(120))?),
      upstream_conn: Rc::new(RefCell::new(None)),
      mode: Rc::clone(&mode),
      hits: Rc::clone(&hits),
    };
    let srv = RpcServer::new(ep);
    let stop_wait = Rc::clone(&stop);
    let task = spawn_local(async move {
      let mut fut = pin!(srv.serve(handler));
      let _ = select(stop_wait.notified(), &mut fut).await;
    });
    Ok(Self {
      addr,
      mode,
      hits,
      stop,
      task,
    })
  }

  async fn shutdown(self) {
    self.stop.notify_one();
    let _ = self.task.await;
  }
}

async fn wait_committed(
  nodes: &[&WitnessNode<PlatDriver, CrashableMemLog>],
  target: Slot,
  limit: Duration,
) {
  let dl = Instant::now() + limit;
  loop {
    if nodes
      .iter()
      .all(|n| n.committed_slot().is_some_and(|s| s >= target))
    {
      return;
    }
    assert!(
      Instant::now() < dl,
      "timed out waiting for {target:?}; committed={:?}",
      nodes
        .iter()
        .map(|n| (n.self_id().0, n.committed_slot()))
        .collect::<Vec<_>>()
    );
    sleep(Duration::from_millis(10)).await;
  }
}

async fn wait_active_addr(
  node: &WitnessNode<PlatDriver, CrashableMemLog>,
  peer: NodeId,
  expected: Option<SocketAddr>,
  limit: Duration,
) {
  let dl = Instant::now() + limit;
  while node.peer_active_addr(peer) != expected {
    assert!(
      Instant::now() < dl,
      "timed out waiting for peer {:?} active addr {expected:?}, got {:?}",
      peer,
      node.peer_active_addr(peer)
    );
    sleep(Duration::from_millis(10)).await;
  }
}

async fn wait_proxy_hits(hits: &Cell<usize>, min_hits: usize, limit: Duration) {
  let dl = Instant::now() + limit;
  while hits.get() < min_hits {
    assert!(
      Instant::now() < dl,
      "timed out waiting for proxy hits >= {min_hits}, got {}",
      hits.get()
    );
    sleep(Duration::from_millis(10)).await;
  }
}

#[hio::test]
async fn c06_primary_unreachable_failover_and_three_switches() -> TestRes {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let cfg = fast_net_cfg();
  let core = current_net_core();
  let n1 = start_mem_node_with_driver(
    NodeId(1),
    &members,
    CrashableMemLog::new(),
    cfg.clone(),
    core.clone(),
  )
  .await;
  let n2 = start_mem_node_with_driver(
    NodeId(2),
    &members,
    CrashableMemLog::new(),
    cfg.clone(),
    core.clone(),
  )
  .await;
  let n3 = start_mem_node_with_driver(NodeId(3), &members, CrashableMemLog::new(), cfg, core).await;

  let dead_primary = dead_loopback_addr()?;
  let proxy_a = ProxyServer::spawn(n2.local_addr(), 40)?;
  let proxy_b = ProxyServer::spawn(n2.local_addr(), 42)?;

  // Wire node 1 -> node 2 with an unreachable primary address and reachable backup.
  n1.try_set_peer_endpoints(
    NodeId(2),
    weighted_control_set(&[(dead_primary, 1000), (proxy_b.addr, 500)])?,
  )?;
  n1.try_set_peer_addr(NodeId(3), n3.local_addr())?;
  n2.try_set_peer_addr(NodeId(1), n1.local_addr())?;
  n2.try_set_peer_addr(NodeId(3), n3.local_addr())?;
  n3.try_set_peer_addr(NodeId(1), n1.local_addr())?;
  n3.try_set_peer_addr(NodeId(2), n2.local_addr())?;

  assert_eq!(n1.member_li(), members.to_vec());

  let (_k0, s0) = n1.propose(b"c06-slot-0".to_vec()).await?;
  assert_eq!(s0, Slot(0));
  wait_committed(&[&n1, &n2, &n3], Slot(0), Duration::from_secs(3)).await;
  wait_active_addr(&n1, NodeId(2), Some(proxy_b.addr), Duration::from_secs(2)).await;
  assert!(n1.stats().endpoint_failovers >= 1);
  // Active address updates on QUIC connect completion before the first burst RPC
  // is accepted and counted by WitnessProxyHandler::handle on the proxy task.
  wait_proxy_hits(&proxy_b.hits, 1, Duration::from_secs(2)).await;

  // Configure two live forwarding paths [proxy_a (primary), proxy_b (backup)] and switch 3 times.
  proxy_a.mode.set(PROXY_MODE_ACTIVE);
  proxy_b.mode.set(PROXY_MODE_DROP_ERR);
  n1.try_set_peer_endpoints(
    NodeId(2),
    weighted_control_set(&[(proxy_a.addr, 1000), (proxy_b.addr, 500)])?,
  )?;

  let (_, s1) = n1.propose(b"c06-slot-1".to_vec()).await?;
  assert_eq!(s1, Slot(1));
  wait_committed(&[&n1, &n2, &n3], Slot(1), Duration::from_secs(3)).await;
  wait_active_addr(&n1, NodeId(2), Some(proxy_a.addr), Duration::from_secs(2)).await;
  let failovers_base = n1.stats().endpoint_failovers;

  // Switch 1: pause proxy_a (transport drop) while proxy_b is active.
  proxy_a.mode.set(PROXY_MODE_DROP_ERR);
  proxy_b.mode.set(PROXY_MODE_ACTIVE);
  let (_, s2) = n1.propose(b"c06-slot-2".to_vec()).await?;
  assert_eq!(s2, Slot(2));
  wait_committed(&[&n1, &n2, &n3], Slot(2), Duration::from_secs(3)).await;
  wait_active_addr(&n1, NodeId(2), Some(proxy_b.addr), Duration::from_secs(2)).await;

  // Switch 2: blackhole proxy_b (repeated RPC timeouts) while proxy_a is active.
  proxy_b.mode.set(PROXY_MODE_SILENT_TIMEOUT);
  proxy_a.mode.set(PROXY_MODE_ACTIVE);
  let (_, s3) = n1.propose(b"c06-slot-3".to_vec()).await?;
  assert_eq!(s3, Slot(3));
  wait_committed(&[&n1, &n2, &n3], Slot(3), Duration::from_secs(3)).await;
  wait_active_addr(&n1, NodeId(2), Some(proxy_a.addr), Duration::from_secs(2)).await;

  // Switch 3: pause proxy_a again while proxy_b is active.
  proxy_a.mode.set(PROXY_MODE_DROP_ERR);
  proxy_b.mode.set(PROXY_MODE_ACTIVE);
  let (_, s4) = n1.propose(b"c06-slot-4".to_vec()).await?;
  assert_eq!(s4, Slot(4));
  wait_committed(&[&n1, &n2, &n3], Slot(4), Duration::from_secs(3)).await;
  wait_active_addr(&n1, NodeId(2), Some(proxy_b.addr), Duration::from_secs(2)).await;

  assert!(n1.stats().endpoint_failovers >= failovers_base + 3);
  assert_eq!(n1.member_li(), members.to_vec());

  proxy_a.shutdown().await;
  proxy_b.shutdown().await;
  n1.shutdown().await;
  n2.shutdown().await;
  n3.shutdown().await;
  Ok(())
}

#[hio::test]
async fn c06_orthogonality_duplicate_packets_and_all_unreachable_fail_closed() -> TestRes {
  // 5-node cluster requires 3 votes for quorum. Block peers 3, 4, 5 so only 1 and 2 communicate.
  let members = [NodeId(1), NodeId(2), NodeId(3), NodeId(4), NodeId(5)];
  let cfg = fast_net_cfg();
  let core = current_net_core();
  let n1 = start_mem_node_with_driver(
    NodeId(1),
    &members,
    CrashableMemLog::new(),
    cfg.clone(),
    core.clone(),
  )
  .await;
  let n2 = start_mem_node_with_driver(
    NodeId(2),
    &members,
    CrashableMemLog::new(),
    cfg.clone(),
    core.clone(),
  )
  .await;
  let n3 = start_mem_node_with_driver(
    NodeId(3),
    &members,
    CrashableMemLog::new(),
    cfg.clone(),
    core,
  )
  .await;

  let bulk_only = NodeEndpointSet::single(NodeEndpoint::new(
    n2.local_addr(),
    NetClass::Private,
    PlaneMask::BULK,
    0,
    100,
  )?)?;
  assert!(matches!(
    n1.try_set_peer_endpoints(NodeId(2), bulk_only),
    Err(DriverErr::InvalidState(_))
  ));

  let proxy_a = ProxyServer::spawn(n2.local_addr(), 50)?;
  let proxy_b = ProxyServer::spawn(n2.local_addr(), 52)?;
  proxy_a.mode.set(PROXY_MODE_ACTIVE);
  proxy_b.mode.set(PROXY_MODE_ACTIVE);

  n1.try_set_peer_endpoints(
    NodeId(2),
    weighted_control_set(&[(proxy_a.addr, 1000), (proxy_b.addr, 500)])?,
  )?;
  n2.try_set_peer_addr(NodeId(1), n1.local_addr())?;
  n1.try_set_peer_addr(NodeId(3), n3.local_addr())?;
  n2.try_set_peer_addr(NodeId(3), n3.local_addr())?;
  n3.try_set_peer_addr(NodeId(1), n1.local_addr())?;
  n3.try_set_peer_addr(NodeId(2), n2.local_addr())?;

  for p in [NodeId(3), NodeId(4), NodeId(5)] {
    n1.set_peer_blocked(p, true);
    n2.set_peer_blocked(p, true);
  }
  for p in [NodeId(4), NodeId(5)] {
    n3.set_peer_blocked(p, true);
  }

  let (prop_key, slot0) = n1.propose(b"quorum-orthogonality".to_vec()).await?;
  assert_eq!(slot0, Slot(0));
  wait_active_addr(&n1, NodeId(2), Some(proxy_a.addr), Duration::from_secs(2)).await;

  // Failover n1 -> n2 from proxy_a to proxy_b.
  proxy_a.mode.set(PROXY_MODE_DROP_ERR);
  wait_active_addr(&n1, NodeId(2), Some(proxy_b.addr), Duration::from_secs(2)).await;

  // Replay duplicate RecordReply frames from NodeId(2) over a separate raw connection simulating
  // stale/old-channel packets. RecordReply bypasses transport dedup (CS1_13) while replica
  // vote tracking keeps votes orthogonal per sender.
  let raw_ep = bind_plain_ep(90, Duration::from_millis(200))?;
  let raw_conn = raw_ep.connect(n1.local_addr()).await?;
  let raw_cli = RpcClient::new(raw_conn.clone());
  let prop = Proposal {
    priority: 1,
    key: prop_key,
    payload: b"quorum-orthogonality".to_vec(),
  };
  let dup_reply = envelope_to_wire(&Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::RecordReply {
      slot: Slot(0),
      req_step: FIRST_STEP,
      cfg_epoch: 0,
      req_incarnation: prop_key.incarnation,
      summary: Summary {
        step: FIRST_STEP,
        first: Some(prop.clone()),
        prev_agg: None,
      },
    },
  });
  for idem in [9001_u64, 9002_u64, 9003_u64] {
    let ack: EnvelopeAck = raw_cli
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &dup_reply,
        CallOpts::default()
          .with_timeout(Duration::from_secs(1))
          .with_idem_key(idem),
      )
      .await?;
    assert!(ack.ok);
  }
  sleep(Duration::from_millis(80)).await;
  assert_eq!(n1.stats().semantic_dedup_hits, 0);
  assert_eq!(n1.member_li(), members.to_vec());
  assert_eq!(n1.committed_slot(), None);

  // Unblocking node 3 supplies the third distinct voter and commits slot 0.
  n1.set_peer_blocked(NodeId(3), false);
  n2.set_peer_blocked(NodeId(3), false);
  wait_committed(&[&n1, &n2, &n3], Slot(0), Duration::from_secs(3)).await;

  // Replay duplicate Decided after slot 0 commits: EnvelopeDedup suppresses it.
  let dup_decided = envelope_to_wire(&Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: prop,
    },
  });
  let ack_dec: EnvelopeAck = raw_cli
    .unary_with_opts(
      SVC_WITNESS,
      M_ENVELOPE,
      &dup_decided,
      CallOpts::default()
        .with_timeout(Duration::from_secs(1))
        .with_idem_key(9004),
    )
    .await?;
  assert!(ack_dec.ok && ack_dec.deduplicated);
  assert!(n1.stats().semantic_dedup_hits >= 1);

  // All candidate paths unreachable -> fail-closed: zero active peer conns and no quorum commit.
  let (dead_1, dead_2) = dead_loopback_pair()?;
  let isolated = start_mem_node_with_driver(
    NodeId(1),
    &[NodeId(1), NodeId(2), NodeId(3)],
    CrashableMemLog::new(),
    fast_net_cfg(),
    current_net_core(),
  )
  .await;
  isolated.try_set_peer_endpoints(
    NodeId(2),
    weighted_control_set(&[(dead_1, 1000), (dead_2, 500)])?,
  )?;
  isolated.set_peer_blocked(NodeId(3), true);
  isolated.propose(b"all-unreachable".to_vec()).await?;
  let dl = Instant::now() + Duration::from_secs(2);
  while isolated.stats().dial_attempts < 2 || isolated.stats().dropped_envelopes == 0 {
    assert!(Instant::now() < dl);
    sleep(Duration::from_millis(10)).await;
  }
  assert_eq!(isolated.peer_active_addr(NodeId(2)), None);
  assert_eq!(isolated.stats().active_peer_conns, 0);
  assert_eq!(isolated.committed_slot(), None);
  assert_eq!(isolated.member_li().len(), 3);

  raw_conn.close().await;
  proxy_a.shutdown().await;
  proxy_b.shutdown().await;
  isolated.shutdown().await;
  n1.shutdown().await;
  n2.shutdown().await;
  n3.shutdown().await;
  Ok(())
}

#[hio::test]
async fn c06_cancel_wait_and_recovery_plus_learner_reconfig_endpoints() -> TestRes {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let cfg = fast_net_cfg();
  let core = current_net_core();
  let log1 = CrashableMemLog::new();
  let n1 =
    start_mem_node_with_driver(NodeId(1), &members, log1.clone(), cfg.clone(), core.clone()).await;
  let n2 = start_mem_node_with_driver(
    NodeId(2),
    &members,
    CrashableMemLog::new(),
    cfg.clone(),
    core.clone(),
  )
  .await;
  let n3 = start_mem_node_with_driver(
    NodeId(3),
    &members,
    CrashableMemLog::new(),
    cfg.clone(),
    core,
  )
  .await;
  let n4 = start_mem_learner(NodeId(4), &members, CrashableMemLog::new(), cfg).await?;

  let (dead_a, dead_b) = dead_loopback_pair()?;

  // Add candidate with unreachable endpoints, verify cancel via remove_candidate cleans up immediately.
  n1.add_candidate_endpoints(
    NodeId(4),
    weighted_control_set(&[(dead_a, 1000), (dead_b, 500)])?,
  )?;
  n1.propose(b"warm-dial".to_vec()).await?;
  sleep(Duration::from_millis(40)).await;
  n1.remove_candidate(NodeId(4))?;
  assert_eq!(n1.peer_active_addr(NodeId(4)), None);
  assert_eq!(n1.stats().active_peer_count, 2);

  // Wire cluster with unreachable primary for peer 2 and peer 4, and reachable backup.
  n1.try_set_peer_endpoints(
    NodeId(2),
    weighted_control_set(&[(dead_a, 1000), (n2.local_addr(), 500)])?,
  )?;
  n1.try_set_peer_addr(NodeId(3), n3.local_addr())?;
  n2.try_set_peer_addr(NodeId(1), n1.local_addr())?;
  n2.try_set_peer_addr(NodeId(3), n3.local_addr())?;
  n3.try_set_peer_addr(NodeId(1), n1.local_addr())?;
  n3.try_set_peer_addr(NodeId(2), n2.local_addr())?;

  n4.try_set_peer_endpoints(
    NodeId(1),
    weighted_control_set(&[(dead_b, 1000), (n1.local_addr(), 500)])?,
  )?;
  n4.try_set_peer_addr(NodeId(2), n2.local_addr())?;

  wait_committed(&[&n1, &n2, &n3], Slot(0), Duration::from_secs(3)).await;

  n1.add_candidate_endpoints(
    NodeId(4),
    weighted_control_set(&[(dead_a, 1000), (n4.local_addr(), 500)])?,
  )?;
  n1.begin_reconfig_endpoints(
    vec![NodeId(1), NodeId(2), NodeId(4)],
    vec![(
      NodeId(4),
      weighted_control_set(&[(dead_a, 1000), (n4.local_addr(), 500)])?,
    )],
  )
  .await?;

  let dl = Instant::now() + Duration::from_secs(4);
  while n1.member_li() != vec![NodeId(1), NodeId(2), NodeId(4)] {
    assert!(
      Instant::now() < dl,
      "reconfig with multi-ip learner stalled"
    );
    sleep(Duration::from_millis(15)).await;
  }
  let (_, s_after) = n1.propose(b"after-reconfig".to_vec()).await?;
  wait_committed(&[&n1, &n2, &n4], s_after, Duration::from_secs(3)).await;
  wait_active_addr(
    &n1,
    NodeId(4),
    Some(n4.local_addr()),
    Duration::from_secs(2),
  )
  .await;

  // Shutdown witness 1 cleanly, then verify durable state recovery without leaked tasks/waiters.
  n1.shutdown().await;
  let st1 = n1.stats();
  assert_eq!(st1.active_peer_tasks, 0);
  assert_eq!(st1.live_shutdown_waiters, 0);

  let recovered = WitnessDriver::open(
    ConsensusCfg {
      self_id: NodeId(1),
      member_li: members.to_vec(),
      retransmit_tick: 2,
      heartbeat_tick: 2,
      max_payload_byte: 4096,
    },
    log1.reboot(),
    1,
  )
  .await?;
  assert!(recovered.committed_slot().is_some_and(|s| s >= s_after));

  n2.shutdown().await;
  n3.shutdown().await;
  n4.shutdown().await;
  Ok(())
}
