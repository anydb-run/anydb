//! P08 integration test for dual-stack witness multipath listeners, IP-family matched dialing,
//! cross-family endpoint failover, and clean shutdown task accounting.

#[path = "support/mem_node.rs"]
pub mod mem_node;

use std::{
  cell::Cell,
  error::Error,
  future::Future,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket},
  pin::Pin,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverErr, WitnessDriver, WitnessNetCfg, WitnessNode, WitnessStreamExtHandler,
};
use anydb_mock_cluster::CrashableMemLog;
use anydb_spi_type::{NetClass, NodeEndpoint, NodeEndpointSet, PlaneMask};
use hio::{PlatDriver, current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{
  DcidRoute, PlainCfg, PlainEndpoint, PlainEndpointSet, PlainMode, PlainStream,
};
use hio_rpc::{CallCtx, CallOpts, RpcClient, RpcFrame, RpcResult};
use hio_sync::Notify;
use mem_node::{cluster_cfg, net_cfg};
use memento_hash::NodeId;
use quepaxa_io::Slot;

type TestRes = Result<(), Box<dyn Error>>;

fn v4_loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn v6_loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0)
}

fn plain_cfg_for(route_id: u8, connect_timeout: Duration) -> PlainCfg {
  PlainCfg::new(DcidRoute::new(0, route_id))
    .with_mode(PlainMode::Crc32c)
    .with_handshake_timeout(connect_timeout)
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

fn dead_v4_loopback_addr() -> Result<SocketAddr, Box<dyn Error>> {
  let sock = UdpSocket::bind(v4_loopback())?;
  Ok(sock.local_addr()?)
}

fn dead_v6_loopback_addr() -> Result<SocketAddr, Box<dyn Error>> {
  let sock = UdpSocket::bind(v6_loopback())?;
  Ok(sock.local_addr()?)
}

/// Witness node bound to both IPv4 and IPv6 loopback listeners plus both client families.
struct DualNode {
  node: WitnessNode<PlatDriver, CrashableMemLog>,
  v4: SocketAddr,
  v6: SocketAddr,
}

async fn start_dual_node(
  id: NodeId,
  members: &[NodeId],
  cfg: WitnessNetCfg,
) -> Result<DualNode, Box<dyn Error>> {
  let core = current_net_core();
  let driver = WitnessDriver::open(cluster_cfg(id, members), CrashableMemLog::new(), 0).await?;
  let route_id = (id.0 & 0xFF) as u8;
  let server_set = PlainEndpointSet::bind_all(
    core.clone(),
    &[v4_loopback(), v6_loopback()],
    plain_cfg_for(route_id, cfg.connect_timeout),
  )?;
  let client_ep = PlainEndpoint::bind(
    core.clone(),
    v4_loopback(),
    plain_cfg_for(route_id, cfg.connect_timeout),
  )?;
  let alt_client_ep = PlainEndpoint::bind(
    core,
    v6_loopback(),
    plain_cfg_for(route_id, cfg.connect_timeout),
  )?;
  let node = WitnessNode::start_multipath(driver, server_set, client_ep, Some(alt_client_ep), cfg)?;
  let addrs = node.local_addr_li().to_vec();
  let v4 = addrs
    .iter()
    .copied()
    .find(SocketAddr::is_ipv4)
    .ok_or("dual-stack witness must bind an IPv4 listener")?;
  let v6 = addrs
    .iter()
    .copied()
    .find(SocketAddr::is_ipv6)
    .ok_or("dual-stack witness must bind an IPv6 listener")?;
  Ok(DualNode { node, v4, v6 })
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
  expected: SocketAddr,
  limit: Duration,
) {
  let dl = Instant::now() + limit;
  while node.peer_active_addr(peer) != Some(expected) {
    assert!(
      Instant::now() < dl,
      "timed out waiting for peer {:?} active addr {expected}, got {:?}",
      peer,
      node.peer_active_addr(peer)
    );
    sleep(Duration::from_millis(10)).await;
  }
}

async fn wait_server_idle(node: &WitnessNode<PlatDriver, CrashableMemLog>, limit: Duration) {
  let dl = Instant::now() + limit;
  while node.server_metrics().active_conn_tasks != 0 {
    assert!(
      Instant::now() < dl,
      "server connection tasks did not drain: {:?}",
      node.server_metrics()
    );
    sleep(Duration::from_millis(10)).await;
  }
}

#[hio::test]
async fn p08_dual_stack_multipath_commit_failover_and_clean_shutdown() -> TestRes {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let cfg = net_cfg();
  let n1 = start_dual_node(NodeId(1), &members, cfg.clone()).await?;
  let n2 = start_dual_node(NodeId(2), &members, cfg.clone()).await?;
  let n3 = start_dual_node(NodeId(3), &members, cfg).await?;

  let addrs = n1.node.local_addr_li();
  assert_eq!(addrs.len(), 2);
  assert_eq!(addrs.iter().filter(|a| a.is_ipv4()).count(), 1);
  assert_eq!(addrs.iter().filter(|a| a.is_ipv6()).count(), 1);
  assert_eq!(n1.node.local_addr(), n1.v4);

  // Peer 2 reaches node 1 through its IPv6 listener, peer 3 through its IPv4 listener.
  n2.node.try_set_peer_addr(NodeId(1), n1.v6)?;
  n3.node.try_set_peer_addr(NodeId(1), n1.v4)?;
  // Node 1 starts with an unreachable IPv6 primary and fails over to peer 2's IPv4 listener,
  // while dialing peer 3 over IPv6.
  let dead_v6 = dead_v6_loopback_addr()?;
  n1.node.try_set_peer_endpoints(
    NodeId(2),
    weighted_control_set(&[(dead_v6, 1000), (n2.v4, 500)])?,
  )?;
  n1.node.try_set_peer_addr(NodeId(3), n3.v6)?;
  // Followers also reach each other across families.
  n2.node.try_set_peer_addr(NodeId(3), n3.v4)?;
  n3.node.try_set_peer_addr(NodeId(2), n2.v6)?;

  assert_eq!(n1.node.member_li(), members.to_vec());

  let (_k0, s0) = n1.node.propose(b"p08-slot-0".to_vec()).await?;
  assert_eq!(s0, Slot(0));
  wait_committed(
    &[&n1.node, &n2.node, &n3.node],
    Slot(0),
    Duration::from_secs(5),
  )
  .await;
  wait_active_addr(&n1.node, NodeId(2), n2.v4, Duration::from_secs(3)).await;
  wait_active_addr(&n1.node, NodeId(3), n3.v6, Duration::from_secs(3)).await;
  wait_active_addr(&n2.node, NodeId(1), n1.v6, Duration::from_secs(3)).await;
  wait_active_addr(&n3.node, NodeId(1), n1.v4, Duration::from_secs(3)).await;
  assert!(n1.node.stats().endpoint_failovers >= 1);

  let (_k1, s1) = n1.node.propose(b"p08-slot-1".to_vec()).await?;
  assert_eq!(s1, Slot(1));
  wait_committed(
    &[&n1.node, &n2.node, &n3.node],
    Slot(1),
    Duration::from_secs(5),
  )
  .await;

  n1.node.shutdown().await;
  n2.node.shutdown().await;
  n3.node.shutdown().await;

  for node in [&n1.node, &n2.node, &n3.node] {
    wait_server_idle(node, Duration::from_secs(2)).await;
    let stats = node.stats();
    assert_eq!(stats.active_peer_tasks, 0);
    assert_eq!(stats.live_shutdown_waiters, 0);
    assert_eq!(node.server_metrics().active_conn_tasks, 0);
  }
  Ok(())
}

#[hio::test]
async fn p08_net_class_weight_order_ignores_non_control_and_switches_ipv6_nic() -> TestRes {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let cfg = net_cfg();
  let n1 = start_dual_node(NodeId(1), &members, cfg.clone()).await?;
  let n2 = start_dual_node(NodeId(2), &members, cfg.clone()).await?;
  let n3 = start_dual_node(NodeId(3), &members, cfg).await?;

  assert!(NodeEndpointSet::new(Vec::new()).is_err());

  let data_only = NodeEndpointSet::single(NodeEndpoint::new(
    n2.v4,
    NetClass::Private,
    PlaneMask::DATA | PlaneMask::BULK,
    0,
    5_000,
  )?)?;
  assert!(matches!(
    n1.node.try_set_peer_endpoints(NodeId(2), data_only.clone()),
    Err(DriverErr::InvalidState(_))
  ));
  assert!(matches!(
    n1.node.add_candidate_endpoints(NodeId(4), data_only),
    Err(DriverErr::InvalidState(_))
  ));

  let dead_v4_ctrl = dead_v4_loopback_addr()?;
  let dead_v4_data = dead_v4_loopback_addr()?;
  let dead_v6_ctrl = dead_v6_loopback_addr()?;

  // Private IPv6 (nic_group=1, weight=400) must beat Public IPv4 (weight=2000), while the
  // higher-weight DATA|BULK endpoint (weight=5000) is excluded from CONTROL selection.
  let mixed_set = NodeEndpointSet::new(vec![
    NodeEndpoint::new(dead_v4_ctrl, NetClass::Private, PlaneMask::CONTROL, 0, 1000)?,
    NodeEndpoint::new(dead_v6_ctrl, NetClass::Private, PlaneMask::CONTROL, 0, 900)?,
    NodeEndpoint::new(
      n2.v6,
      NetClass::Private,
      PlaneMask::CONTROL | PlaneMask::DATA,
      1,
      400,
    )?,
    NodeEndpoint::new(n2.v4, NetClass::Public, PlaneMask::CONTROL, 1, 2000)?,
    NodeEndpoint::new(
      dead_v4_data,
      NetClass::Private,
      PlaneMask::DATA | PlaneMask::BULK,
      0,
      5000,
    )?,
  ])?;

  n1.node.try_set_peer_endpoints(NodeId(2), mixed_set)?;
  n1.node.try_set_peer_addr(NodeId(3), n3.v6)?;
  n2.node.try_set_peer_addr(NodeId(1), n1.v6)?;
  n2.node.try_set_peer_addr(NodeId(3), n3.v4)?;
  n3.node.try_set_peer_addr(NodeId(1), n1.v4)?;
  n3.node.try_set_peer_addr(NodeId(2), n2.v4)?;

  let (_, s0) = n1.node.propose(b"p08-mixed-0".to_vec()).await?;
  assert_eq!(s0, Slot(0));
  wait_committed(
    &[&n1.node, &n2.node, &n3.node],
    Slot(0),
    Duration::from_secs(5),
  )
  .await;
  wait_active_addr(&n1.node, NodeId(2), n2.v6, Duration::from_secs(3)).await;
  assert_eq!(n1.node.peer_endpoints(NodeId(2)).map(|s| s.len()), Some(5));

  // Switch peer 2 away from the IPv6 endpoint to Private IPv4 fallback across NIC groups.
  let fallback_set = NodeEndpointSet::new(vec![
    NodeEndpoint::new(dead_v6_ctrl, NetClass::Private, PlaneMask::CONTROL, 0, 1000)?,
    NodeEndpoint::new(n2.v4, NetClass::Private, PlaneMask::CONTROL, 1, 500)?,
  ])?;
  n1.node.try_set_peer_endpoints(NodeId(2), fallback_set)?;

  let (_, s1) = n1.node.propose(b"p08-mixed-1".to_vec()).await?;
  assert_eq!(s1, Slot(1));
  wait_committed(
    &[&n1.node, &n2.node, &n3.node],
    Slot(1),
    Duration::from_secs(5),
  )
  .await;
  wait_active_addr(&n1.node, NodeId(2), n2.v4, Duration::from_secs(3)).await;
  assert_eq!(n1.node.member_li(), members.to_vec());

  n1.node.shutdown().await;
  n2.node.shutdown().await;
  n3.node.shutdown().await;

  for node in [&n1.node, &n2.node, &n3.node] {
    wait_server_idle(node, Duration::from_secs(2)).await;
    let stats = node.stats();
    assert_eq!(stats.active_peer_tasks, 0);
    assert_eq!(stats.live_shutdown_waiters, 0);
    assert_eq!(node.server_metrics().active_conn_tasks, 0);
  }
  Ok(())
}

struct SlowExtHandler {
  entered: Rc<Notify>,
  canceled_or_completed: Rc<Cell<bool>>,
}

impl WitnessStreamExtHandler<PlainStream<PlatDriver>> for SlowExtHandler {
  fn handles(&self, service_id: u32) -> bool {
    service_id == 0x5555
  }

  fn handle<'a>(
    &'a self,
    _ctx: CallCtx,
    _first: RpcFrame,
    _stream: PlainStream<PlatDriver>,
  ) -> Pin<Box<dyn Future<Output = RpcResult<()>> + 'a>> {
    Box::pin(async move {
      self.entered.notify_one();
      sleep(Duration::from_millis(600)).await;
      self.canceled_or_completed.set(true);
      Ok(())
    })
  }
}

#[hio::test]
async fn gv9_16_witness_set_shutdown_closes_endpoints_and_drains_long_conn_tasks() -> TestRes {
  let members = [NodeId(1)];
  let cfg = net_cfg();
  let dual = start_dual_node(NodeId(1), &members, cfg.clone()).await?;
  let entered = Rc::new(Notify::new());
  let completed = Rc::new(Cell::new(false));
  dual
    .node
    .set_stream_ext_handler(Some(Rc::new(SlowExtHandler {
      entered: Rc::clone(&entered),
      canceled_or_completed: Rc::clone(&completed),
    })));

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    v4_loopback(),
    plain_cfg_for(99, cfg.connect_timeout),
  )?;
  let conn = cli_ep.connect(dual.v4).await?;
  let cli = RpcClient::new(conn.clone());
  let call_task = spawn_local(async move {
    let _ = cli
      .unary_with_opts::<Vec<u8>, Vec<u8>>(
        0x5555,
        1,
        &vec![1_u8, 2, 3],
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await;
  });

  entered.notified().await;
  assert!(dual.node.server_metrics().active_conn_tasks >= 1);

  let bound_addrs = dual.node.local_addr_li().to_vec();
  dual.node.shutdown().await;

  // Immediately after shutdown returns (with no polling): all connection tasks are drained,
  // inbound endpoint dialing is closed, and dropping the node releases every UDP socket.
  assert_eq!(dual.node.server_metrics().active_conn_tasks, 0);
  assert!(!completed.get());
  let post_dial = cli_ep.connect(dual.v4).await;
  assert!(post_dial.is_err(), "dialing after shutdown must fail");

  call_task.cancel();
  let _ = call_task.await;
  conn.close().await;
  cli_ep.close_now();
  drop(dual);

  for addr in bound_addrs {
    let rebound = UdpSocket::bind(addr)?;
    assert_eq!(rebound.local_addr()?, addr);
  }
  Ok(())
}
