//! Conformance and async suspension tests verifying `SpiConsensusDriver` and `WitnessNode`.

use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  ConsensusCfg, CrashPoint, CrashableMemLog, ERR_BAD_REQUEST, EnvelopeAck, M_ENVELOPE,
  SVC_WITNESS, SpiConsensusDriver, WitnessDriver, WitnessNetCfg, WitnessNode,
};
use anydb_mock_cluster::conformance::{
  ConsensusTestCtrl, verify_consensus_cluster, verify_consensus_driver,
};
use anydb_spi_cluster::{ConsensusDriver, ConsensusEvent, DriverErr, DriverResult, Slot as SpiSlot};
use anydb_spi_type::NodeId as SpiNodeId;
use hio::{PlatDriver, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{CallOpts, RpcClient, RpcErr};
use memento_hash::NodeId;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn net_cfg() -> WitnessNetCfg {
  WitnessNetCfg {
    tick_interval: Duration::from_millis(20),
    rpc_timeout: Duration::from_millis(300),
    connect_timeout: Duration::from_millis(300),
    reconnect_backoff: Duration::from_millis(25),
    ..WitnessNetCfg::default()
  }
}

fn cluster_cfg(self_id: NodeId, members: &[NodeId]) -> ConsensusCfg {
  ConsensusCfg {
    self_id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  }
}

async fn start_mem_node(
  id: NodeId,
  members: &[NodeId],
  log: CrashableMemLog,
) -> WitnessNode<PlatDriver, CrashableMemLog> {
  let driver = WitnessDriver::open(cluster_cfg(id, members), log, 0)
    .await
    .unwrap();
  let cfg = net_cfg();
  let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
  let srv_ep = PlainEndpoint::bind(
    hio::current_net_core(),
    loopback(),
    PlainCfg::new(route)
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(cfg.connect_timeout),
  )
  .unwrap();
  let cli_ep = PlainEndpoint::bind(
    hio::current_net_core(),
    loopback(),
    PlainCfg::new(route)
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(cfg.connect_timeout),
  )
  .unwrap();
  WitnessNode::start(driver, srv_ep, cli_ep, cfg).unwrap()
}

struct RealClusterCtrl {
  members: [NodeId; 3],
  addrs: [SocketAddr; 3],
  logs: [CrashableMemLog; 3],
  nodes: [Rc<WitnessNode<PlatDriver, CrashableMemLog>>; 3],
}

impl ConsensusTestCtrl for RealClusterCtrl {
  fn isolate(&mut self, group_a: &[SpiNodeId], group_b: &[SpiNodeId]) {
    for &a in group_a {
      for &b in group_b {
        if let Some(idx_a) = self.members.iter().position(|m| m.0 == a.0) {
          self.nodes[idx_a].set_peer_blocked(NodeId(b.0), true);
        }
        if let Some(idx_b) = self.members.iter().position(|m| m.0 == b.0) {
          self.nodes[idx_b].set_peer_blocked(NodeId(a.0), true);
        }
      }
    }
  }

  fn heal(&mut self) {
    for (i, node) in self.nodes.iter().enumerate() {
      for (j, &peer) in self.members.iter().enumerate() {
        if i != j {
          node.set_peer_blocked(peer, false);
        }
      }
    }
  }

  async fn pump(&mut self) {
    sleep(Duration::from_millis(450)).await;
  }

  async fn deliver_invalid(&mut self, target: SpiNodeId) -> DriverResult<()> {
    let idx = self
      .members
      .iter()
      .position(|&m| m.0 == target.0)
      .ok_or_else(|| DriverErr::NotFound("target node".into()))?;
    let addr = self.addrs[idx];
    let ep = PlainEndpoint::bind(
      hio::current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 77)).with_mode(PlainMode::Crc32c),
    )
    .map_err(|e| DriverErr::Internal(e.to_string().into()))?;
    let conn = ep
      .connect(addr)
      .await
      .map_err(|e| DriverErr::Internal(e.to_string().into()))?;
    let client = RpcClient::new(conn.clone());
    let res: Result<EnvelopeAck, RpcErr> = client
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &vec![0xDE_u8, 0xAD, 0xBE, 0xEF],
        CallOpts::default().with_timeout(Duration::from_secs(1)),
      )
      .await;
    conn.close().await;
    match res {
      Ok(_) => Ok(()),
      Err(RpcErr::Status {
        code: ERR_BAD_REQUEST,
        msg,
      }) => Err(DriverErr::InvalidInput(msg)),
      Err(err) => Err(DriverErr::Internal(err.to_string().into())),
    }
  }

  fn arm_persist_fail(&mut self, node: SpiNodeId) {
    if let Some(idx) = self.members.iter().position(|m| m.0 == node.0) {
      self.logs[idx].arm_crash(CrashPoint::BeforeWalWrite);
    }
  }
}

struct SharedWitnessDriver(Rc<WitnessNode<PlatDriver, CrashableMemLog>>);

impl ConsensusDriver for SharedWitnessDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<anydb_spi_cluster::ProposalTicket> {
    let (key, slot) = self
      .0
      .propose(payload.to_vec())
      .await
      .map_err(DriverErr::from)?;
    Ok(anydb_spi_cluster::ProposalTicket {
      key: anydb_spi_cluster::ValueKey {
        origin: SpiNodeId(key.origin.0),
        seq: key.seq,
      },
      slot: SpiSlot(slot.0),
    })
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    self.0.drain_events()
  }

  fn committed_slot(&self) -> Option<SpiSlot> {
    self.0.committed_slot().map(|s| SpiSlot(s.0))
  }

  async fn compact_through(&mut self, through: SpiSlot, state_byte: &[u8]) -> DriverResult<()> {
    let _ = self
      .0
      .compact_through(anydb_cluster_consensus::Slot(through.0), state_byte.to_vec())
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

#[hio::test]
async fn spi_consensus_driver_passes_single_node_conformance() {
  let members = [NodeId(1)];
  let node = start_mem_node(NodeId(1), &members, CrashableMemLog::new()).await;
  let mut driver = SpiConsensusDriver::new(node);
  verify_consensus_driver(&mut driver, b"consensus-cmd")
    .await
    .unwrap();
  driver.into_inner().shutdown().await;
}

#[hio::test]
async fn async_persist_suspend_keeps_core_timer_alive_and_gates_replies() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let log1 = CrashableMemLog::new();
  let log2 = CrashableMemLog::new();
  let log3 = CrashableMemLog::new();

  let n1 = start_mem_node(NodeId(1), &members, log1.clone()).await;
  let n2 = start_mem_node(NodeId(2), &members, log2).await;
  let n3 = start_mem_node(NodeId(3), &members, log3).await;
  for a in [&n1, &n2, &n3] {
    for b in [&n1, &n2, &n3] {
      if a.self_id() != b.self_id() {
        a.set_peer_addr(b.self_id(), b.local_addr());
      }
    }
  }

  log1.pause_persist();
  let n1_rc = Rc::new(n1);
  let prop_rc = Rc::clone(&n1_rc);
  let prop_task = spawn_local(async move { prop_rc.propose(b"suspended-proposal".to_vec()).await });

  log1.wait_persist_paused().await;
  let tick_before = n1_rc.tick_now();
  sleep(Duration::from_millis(85)).await;
  assert!(n1_rc.tick_now() > tick_before);
  assert_eq!(n1_rc.stats().sent_envelopes, 0);
  assert_eq!(n2.stats().recv_envelopes, 0);
  assert_eq!(n1_rc.committed_slot(), None);

  log1.resume_persist();
  let (key, _slot) = prop_task.await.unwrap().unwrap();
  let deadline = Instant::now() + Duration::from_secs(5);
  while n1_rc.committed_slot().is_none() || n2.committed_slot().is_none() {
    assert!(
      Instant::now() < deadline,
      "timed out waiting for commit after resume"
    );
    sleep(Duration::from_millis(20)).await;
  }
  assert!(n1_rc.stats().sent_envelopes > 0);
  let ev1 = n1_rc.drain_events();
  assert!(ev1.iter().any(|ev| matches!(
    ev,
    ConsensusEvent::Commit(c) if c.slot == SpiSlot(0) && c.key.seq == key.seq
  )));

  n1_rc.shutdown().await;
  n2.shutdown().await;
  n3.shutdown().await;
}

#[hio::test]
async fn real_witness_node_cluster_passes_verify_consensus_cluster() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let logs = [
    CrashableMemLog::new(),
    CrashableMemLog::new(),
    CrashableMemLog::new(),
  ];
  let w1 = Rc::new(start_mem_node(NodeId(1), &members, logs[0].clone()).await);
  let w2 = Rc::new(start_mem_node(NodeId(2), &members, logs[1].clone()).await);
  let w3 = Rc::new(start_mem_node(NodeId(3), &members, logs[2].clone()).await);
  let addrs = [w1.local_addr(), w2.local_addr(), w3.local_addr()];
  for (i, node) in [&w1, &w2, &w3].iter().enumerate() {
    for (j, &id) in members.iter().enumerate() {
      if i != j {
        node.set_peer_addr(id, addrs[j]);
      }
    }
  }

  let mut ctrl = RealClusterCtrl {
    members,
    addrs,
    logs,
    nodes: [Rc::clone(&w1), Rc::clone(&w2), Rc::clone(&w3)],
  };
  let mut drivers = [
    SharedWitnessDriver(Rc::clone(&w1)),
    SharedWitnessDriver(Rc::clone(&w2)),
    SharedWitnessDriver(Rc::clone(&w3)),
  ];
  verify_consensus_cluster(
    &mut drivers,
    [SpiNodeId(1), SpiNodeId(2), SpiNodeId(3)],
    &mut ctrl,
  )
  .await
  .unwrap();

  w1.shutdown().await;
  w2.shutdown().await;
  w3.shutdown().await;
}
